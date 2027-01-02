"""Durable intent and reconciliation for exact, operator-approved HTTP health calls.

This ledger is independent of Tool WAL. None of its operations performs a
probe or replaces the integration's final send and response safety gates.
"""
from __future__ import annotations

import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.http_health_spec import HttpHealthFailure
from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim

# Carry over the HTTP per-fingerprint/total caps and per-fingerprint pacing
# without importing the legacy executor. Apply the TCP ledger's conversation
# pacing and single-flight pattern to the separate HTTP ledger.
_MAX_ATTEMPTS_PER_FINGERPRINT = 3
_MAX_ATTEMPTS_PER_CONVERSATION = 6
_MIN_RESERVATION_INTERVAL_SECONDS = 1
_RESERVATION_TTL_SECONDS = 5


class HttpHealthReservationDenied(HttpHealthFailure):
    """Fixed persistence denial code without request or response details."""


def _validate_summary(result: dict[str, Any]) -> None:
    # This is a shape/size fence, not a substitute for caller-side sensitive
    # processing. No bodies, request metadata, or arbitrary headers belong here.
    numbers = {"status_code": (100, 599), "body_bytes": (0, 64 * 1024), "elapsed_ms": (0, 2**31 - 1)}
    flags = {"body_complete", "redirected"}
    strings = {"observed_at": 64, "error_code": 128}
    if not isinstance(result, dict) or result.get("status") not in ("succeeded", "failed", "denied"):
        raise HttpHealthReservationDenied("invalid_probe_result")

    def valid_text(value: Any, max_bytes: int) -> bool:
        if not isinstance(value, str) or len(value) > max_bytes or "\0" in value:
            return False
        try:
            return len(value.encode("utf-8")) <= max_bytes
        except UnicodeError:
            return False

    for field, value in result.items():
        if field in numbers:
            minimum, maximum = numbers[field]
            valid = type(value) is int and minimum <= value <= maximum
        elif field in flags:
            valid = type(value) is bool
        elif field in strings:
            valid = valid_text(value, strings[field])
        elif field == "headers":
            valid = isinstance(value, dict) and all(
                name in ("content-type", "content-length") and valid_text(text, 16 * 1024)
                for name, text in value.items()
            )
        else:
            valid = field == "status" or (field == "network_view" and value == "worker")
        if not valid:
            raise HttpHealthReservationDenied("invalid_probe_result")


@dataclass(frozen=True, slots=True)
class HttpHealthCall:
    model_turn: int
    call_id: str
    call_index: int
    authorization_id: UUID
    fingerprint: str

    def _validate(self) -> None:
        if (
            type(self.model_turn) is not int or not 1 <= self.model_turn <= 2**31 - 1
            or type(self.call_index) is not int or not 0 <= self.call_index <= 2**31 - 1
            or not isinstance(self.call_id, str) or not 1 <= len(self.call_id) <= 256 or "\0" in self.call_id
        ):
            raise HttpHealthReservationDenied("invalid_call_identity")
        try:
            self.call_id.encode("utf-8")
        except UnicodeError:
            raise HttpHealthReservationDenied("invalid_call_identity") from None
        if not isinstance(self.authorization_id, UUID) or not isinstance(self.fingerprint, str) or not re.fullmatch(
            r"[0-9a-f]{64}", self.fingerprint,
        ):
            raise HttpHealthReservationDenied("authorization_required")


@dataclass(frozen=True, slots=True)
class HttpHealthReconciliation:
    state: Literal["missing", "reserved", "in_progress", "stopped", "unknown", "completed", "cancelled"]
    result: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class PostgresHttpHealthReservations:
    pool: ConnectionPool[Connection[dict[str, Any]]]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID

    @contextmanager
    def _transaction(
        self, *, allow_cancelling: bool = False, final_admission: bool = False,
    ) -> Iterator[tuple[Connection[dict[str, Any]], str]]:
        with self.pool.connection() as conn, conn.transaction():
            if final_admission:
                # Bound lock and statement waits while holding the Turn fence.
                conn.execute("SET LOCAL lock_timeout='1s'")
                conn.execute("SET LOCAL statement_timeout='2s'")
            # Same ordering as Turn cancellation/delivery; also serializes
            # the ledger across grants, Turns and worker runs.
            if conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE",
                            (self.conversation_id,)).fetchone() is None:
                raise HttpHealthReservationDenied("worker_owner_lost")
            status = lock_live_turn_claim(conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id)
            if status is None:
                raise HttpHealthReservationDenied("worker_owner_lost")
            if status != "running" and not (allow_cancelling and status == "cancelling"):
                raise HttpHealthReservationDenied("turn_not_active")
            yield conn, status

    def _existing(self, conn: Connection[dict[str, Any]], call: HttpHealthCall) -> dict[str, Any] | None:
        rows = conn.execute(
            "SELECT id,call_id,call_index,authorization_id,fingerprint,attempt_id,worker_run_id,state,result,"
            "dispatch_state FROM conversation_http_health_reservations WHERE conversation_id=%s AND turn_id=%s "
            "AND model_turn=%s AND (call_id=%s OR call_index=%s)",
            (self.conversation_id, self.turn_id, call.model_turn, call.call_id, call.call_index),
        ).fetchall()
        if not rows:
            return None
        row = rows[0]
        if len(rows) != 1 or (row["call_id"], row["call_index"], row["authorization_id"], row["fingerprint"]) != (
            call.call_id, call.call_index, call.authorization_id, call.fingerprint,
        ):
            raise HttpHealthReservationDenied("call_identity_conflict")
        return row

    def _check_grant(self, conn: Connection[dict[str, Any]], call: HttpHealthCall) -> None:
        # Serialize revocation with ledger admission, without reading
        # the HTTP spec or looking up any deployment credentials.
        grant = conn.execute(
            "SELECT revoked_at FROM conversation_http_health_authorizations "
            "WHERE conversation_id=%s AND id=%s AND fingerprint=%s FOR SHARE",
            (self.conversation_id, call.authorization_id, call.fingerprint),
        ).fetchone()
        if grant is None:
            raise HttpHealthReservationDenied("authorization_required")
        if grant["revoked_at"] is not None:
            raise HttpHealthReservationDenied("authorization_revoked")

    def _reap_stopped(self, conn: Connection[dict[str, Any]]) -> None:
        # Before begin there cannot have been an effect through this receipt.
        # After begin only recorded worker exit resolves the in-flight slot;
        # it never resolves whether a request crossed the send boundary.
        conn.execute(
            "UPDATE conversation_http_health_reservations r SET state='stopped' "
            "FROM turns t, worker_runs w, conversation_http_health_authorizations a "
            "WHERE r.conversation_id=%s AND r.state='reserved' AND t.id=r.turn_id "
            "AND w.id=r.worker_run_id AND a.id=r.authorization_id "
            "AND (r.expires_at<=clock_timestamp() OR a.revoked_at IS NOT NULL OR t.status<>'running' "
            "OR t.attempt_id IS DISTINCT FROM r.attempt_id OR t.worker_run_id IS DISTINCT FROM r.worker_run_id "
            "OR w.exited_at IS NOT NULL)", (self.conversation_id,),
        )
        conn.execute(
            "UPDATE conversation_http_health_reservations r SET state='unknown' FROM worker_runs w "
            "WHERE r.conversation_id=%s AND r.state='started' AND w.id=r.worker_run_id AND w.exited_at IS NOT NULL",
            (self.conversation_id,),
        )

    def reserve(self, call: HttpHealthCall) -> UUID:
        """Durably charge a fresh logical call, without yielding send permission."""
        call._validate()
        with self._transaction() as (conn, _):
            if self._existing(conn, call) is not None:
                raise HttpHealthReservationDenied("call_already_reserved")
            # Missing ledger/WAL history is not trusted proof of freshness.
            if conn.execute("SELECT 1 FROM turns WHERE id=%s AND recovery_count>0",
                            (self.turn_id,)).fetchone() is not None:
                raise HttpHealthReservationDenied("recovered_call_not_admissible")
            self._check_grant(conn, call)
            self._reap_stopped(conn)
            # Charge even a never-started receipt, but a delayed begin must
            # not bring the next execution intent closer than the pacing limit.
            ledger = conn.execute(
                "SELECT count(*) FILTER (WHERE state IN ('reserved','started')) AS active, count(*) AS total, "
                "count(*) FILTER (WHERE fingerprint=%s) AS target_total, "
                "max(coalesce(started_at,reserved_at)) FILTER (WHERE fingerprint=%s) AS target_latest, "
                "max(coalesce(started_at,reserved_at)) AS latest, "
                "clock_timestamp() AS ts FROM conversation_http_health_reservations WHERE conversation_id=%s",
                (call.fingerprint, call.fingerprint, self.conversation_id),
            ).fetchone()
            assert ledger is not None
            now = ledger["ts"]
            if ledger["active"]:
                raise HttpHealthReservationDenied("concurrency_limit_exhausted")
            if ledger["target_total"] >= _MAX_ATTEMPTS_PER_FINGERPRINT:
                raise HttpHealthReservationDenied("attempt_limit_exhausted")
            if ledger["total"] >= _MAX_ATTEMPTS_PER_CONVERSATION:
                raise HttpHealthReservationDenied("conversation_attempt_limit_exhausted")
            if ledger["target_latest"] is not None and (
                (now - ledger["target_latest"]).total_seconds() < _MIN_RESERVATION_INTERVAL_SECONDS
            ):
                raise HttpHealthReservationDenied("frequency_limit_exhausted")
            if ledger["latest"] is not None and (
                (now - ledger["latest"]).total_seconds() < _MIN_RESERVATION_INTERVAL_SECONDS
            ):
                raise HttpHealthReservationDenied("conversation_frequency_limit_exhausted")
            receipt = uuid4()
            conn.execute(
                "INSERT INTO conversation_http_health_reservations "
                "(id,conversation_id,turn_id,attempt_id,worker_run_id,model_turn,call_id,call_index,authorization_id,"
                "fingerprint,reserved_at,expires_at,dispatch_state) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::timestamptz+make_interval(secs=>%s),'eligible')",
                (receipt, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id,
                 call.model_turn, call.call_id, call.call_index, call.authorization_id, call.fingerprint,
                 now, now, _RESERVATION_TTL_SECONDS),
            )
        return receipt

    def _own_receipt(self, conn: Connection[dict[str, Any]], call: HttpHealthCall, receipt: UUID) -> dict[str, Any]:
        row = self._existing(conn, call)
        if row is None or (row["id"], row["attempt_id"], row["worker_run_id"]) != (
            receipt, self.attempt_id, self.worker_run_id,
        ):
            raise HttpHealthReservationDenied("reservation_not_usable")
        return row

    def begin(self, call: HttpHealthCall, receipt: UUID) -> None:
        """Record a one-way execution intent, not a transport send gate."""
        call._validate()
        with self._transaction() as (conn, _):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "reserved":
                raise HttpHealthReservationDenied("reservation_not_usable")
            self._check_grant(conn, call)
            if conn.execute(
                "UPDATE conversation_http_health_reservations SET state='started',started_at=clock_timestamp(),"
                "dispatch_state=CASE WHEN dispatch_state='eligible' THEN 'pending' ELSE dispatch_state END "
                "WHERE id=%s AND expires_at>clock_timestamp() RETURNING id", (receipt,),
            ).fetchone() is None:
                raise HttpHealthReservationDenied("reservation_expired")

    def admit_dispatch(self, call: HttpHealthCall, receipt: UUID) -> None:
        """Consume a begun receipt's durable admission once, without sending.

        Only a successful committed return counts. An error or ambiguous
        commit is not permission, and no request work runs inside this
        transaction. This does not order admission against transport start.
        """
        call._validate()
        with self._transaction(final_admission=True) as (conn, _):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "started" or row["dispatch_state"] != "pending":
                raise HttpHealthReservationDenied("reservation_not_usable")
            self._check_grant(conn, call)
            updated = conn.execute(
                "UPDATE conversation_http_health_reservations SET dispatch_state='admitted' "
                "WHERE id=%s AND state='started' AND dispatch_state='pending' "
                "AND expires_at>clock_timestamp() RETURNING id", (receipt,),
            ).fetchone()
            if updated is None:
                expired = conn.execute(
                    "SELECT 1 FROM conversation_http_health_reservations "
                    "WHERE id=%s AND expires_at<=clock_timestamp()", (receipt,),
                ).fetchone()
                raise HttpHealthReservationDenied("reservation_expired" if expired else "reservation_not_usable")

    def complete(self, call: HttpHealthCall, receipt: UUID, result: dict[str, Any]) -> None:
        """Settle a begun receipt with a processed summary, not proof of dispatch."""
        call._validate()
        _validate_summary(result)
        with self._transaction(allow_cancelling=True) as (conn, status):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "started":
                raise HttpHealthReservationDenied("reservation_not_usable")
            if status == "cancelling":
                # Retain the accepted late result for audit, not delivery.
                result = {**result, "returned_after_cancel": True, "used_for_analysis": False}
            conn.execute("UPDATE conversation_http_health_reservations SET state='completed',result=%s WHERE id=%s",
                         (Jsonb(result), receipt))

    def reconcile(self, call: HttpHealthCall) -> HttpHealthReconciliation:
        """Return ledger facts only. Missing is not proof that no effect occurred."""
        call._validate()
        with self._transaction(allow_cancelling=True) as (conn, status):
            self._reap_stopped(conn)
            row = self._existing(conn, call)
            if row is None:
                return HttpHealthReconciliation("missing")
            if row["state"] == "completed":
                if status == "cancelling":
                    return HttpHealthReconciliation("cancelled")
                return HttpHealthReconciliation("completed", row["result"])
            if row["state"] == "stopped":
                return HttpHealthReconciliation("stopped")
            if row["state"] == "unknown":
                return HttpHealthReconciliation("unknown")
            return HttpHealthReconciliation("reserved" if row["state"] == "reserved" else "in_progress")
