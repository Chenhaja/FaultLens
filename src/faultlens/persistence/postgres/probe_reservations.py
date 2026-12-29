"""Durable admission/reconciliation for exact operator-approved TCP/TLS calls.

This ledger is not Tool WAL. It never performs I/O to a probe target or returns
permission to resend an existing call. Only a fresh, committed final admission
may be used alongside the transport's independent safety/send gates.
"""
from __future__ import annotations

import ipaddress
import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Literal
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim
from faultlens.tcp_tls import (
    MAX_ATTEMPTS_PER_TARGET,
    MAX_CONCURRENT_CHECKS_PER_INVESTIGATION,
    MAX_TCP_ATTEMPTS_PER_INVESTIGATION,
    MAX_TIMEOUT_SECONDS,
    MIN_ATTEMPT_INTERVAL_SECONDS,
    MIN_TCP_ATTEMPT_INTERVAL_PER_INVESTIGATION_SECONDS,
    TcpTlsFailure,
    validate_target,
)


# Domain outcomes only, not exception text or handshake diagnostics.
_TCP_TLS_OUTCOMES = ("connected", "handshake_verified", "unknown", "TLSv1", "TLSv1.1", "TLSv1.2", "TLSv1.3")
_TCP_TLS_ERROR_CODES = (
    "authorization_required", "authorization_revoked_or_cancelled", "network_policy_denied", "connection_failed",
    "dns_failed", "dns_invalid_input", "dns_invalid_output", "dns_output_limit", "dns_timeout",
    "tls_no_progress", "tls_output_limit_exceeded", "tls_read_limit_exceeded", "tls_unexpected_eof",
    "invalid_target", "invalid_call_identity", "investigation_not_active", "concurrency_limit_exhausted",
    "frequency_limit_exhausted", "attempt_limit_exhausted", "investigation_attempt_limit_exhausted",
    "investigation_frequency_limit_exhausted",
)
_OBSERVED_AT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                          r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})")


class TcpTlsReservationDenied(TcpTlsFailure):
    """Fixed reason for a denied persistence operation, without target details."""


@dataclass(frozen=True, slots=True)
class TcpTlsCall:
    model_turn: int
    call_id: str
    call_index: int
    authorization_id: UUID
    host: str
    port: int
    tls: bool

    def canonical_host(self) -> str:
        if (
            type(self.model_turn) is not int or not 1 <= self.model_turn <= 2**31 - 1
            or type(self.call_index) is not int or not 0 <= self.call_index <= 2**31 - 1
            or not isinstance(self.call_id, str) or not 1 <= len(self.call_id) <= 256 or "\0" in self.call_id
        ):
            raise TcpTlsReservationDenied("invalid_call_identity")
        try:
            self.call_id.encode("utf-8")
        except UnicodeError:
            raise TcpTlsReservationDenied("invalid_call_identity") from None
        if type(self.tls) is not bool:
            raise TcpTlsReservationDenied("invalid_target")
        try:
            return validate_target(self.host, self.port)
        except TcpTlsFailure as exc:
            raise TcpTlsReservationDenied(exc.code) from None


def _valid_pinned_address(value: object) -> bool:
    if not isinstance(value, str) or len(value) > 45 or "%" in value:
        return False
    try:
        ipaddress.ip_address(value)
    except ValueError:
        return False
    return True


def _bounded_summary(call: TcpTlsCall, host: str, result: dict[str, Any]) -> dict[str, Any]:
    # Take a snapshot before waiting for the claim locks. Only immutable JSON
    # scalars can pass; raw data and caller-supplied audit flags cannot.
    if not isinstance(result, dict):
        raise TcpTlsReservationDenied("invalid_probe_result")
    summary: dict[str, Any] = {}
    for field, value in result.items():
        if type(field) is not str:
            raise TcpTlsReservationDenied("invalid_probe_result")
        if field == "port":
            valid = type(value) is int and value == call.port
        elif field == "tls":
            valid = value is call.tls
        elif type(value) is not str:
            valid = False
        elif field == "status":
            valid = value in ("succeeded", "failed", "denied")
        elif field == "host":
            valid = value in (host, call.host)
        elif field == "outcome":
            valid = value in _TCP_TLS_OUTCOMES
        elif field == "error_code":
            valid = value in _TCP_TLS_ERROR_CODES
        elif field == "pinned_address":
            valid = _valid_pinned_address(value)
        elif field == "observed_at":
            valid = _OBSERVED_AT.fullmatch(value) is not None
        else:
            valid = field == "network_view" and value == "worker"
        if not valid:
            raise TcpTlsReservationDenied("invalid_probe_result")
        summary[field] = value
    if "status" not in summary:
        raise TcpTlsReservationDenied("invalid_probe_result")
    return summary


@dataclass(frozen=True, slots=True)
class TcpTlsReconciliation:
    state: Literal["missing", "reserved", "in_progress", "stopped", "unknown", "completed", "cancelled"]
    result: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class PostgresTcpTlsReservations:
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
                # In particular, do not hold the Turn fence indefinitely while
                # waiting on a concurrent grant revocation.
                conn.execute("SET LOCAL lock_timeout='1s'")
                conn.execute("SET LOCAL statement_timeout='2s'")
            # Same lock order as Turn cancellation/delivery. Serializes all
            # reservations for the conversation across workers and grants.
            if conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE",
                            (self.conversation_id,)).fetchone() is None:
                raise TcpTlsReservationDenied("worker_owner_lost")
            status = lock_live_turn_claim(conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id)
            if status is None:
                raise TcpTlsReservationDenied("worker_owner_lost")
            if status != "running" and not (allow_cancelling and status == "cancelling"):
                raise TcpTlsReservationDenied("turn_not_active")
            yield conn, status

    def _existing(self, conn: Connection[dict[str, Any]], call: TcpTlsCall) -> dict[str, Any] | None:
        # Check both stable identities: the logical id and its batch position.
        rows = conn.execute(
            "SELECT id,call_id,call_index,authorization_id,requested_host,port,tls,attempt_id,worker_run_id,"
            "state,result,dispatch_state FROM conversation_tcp_tls_reservations "
            "WHERE conversation_id=%s AND turn_id=%s AND model_turn=%s AND (call_id=%s OR call_index=%s)",
            (self.conversation_id, self.turn_id, call.model_turn, call.call_id, call.call_index),
        ).fetchall()
        if not rows:
            return None
        row = rows[0]
        if len(rows) != 1 or (row["call_id"], row["call_index"], row["authorization_id"], row["requested_host"],
                              row["port"], row["tls"]) != (
            call.call_id, call.call_index, call.authorization_id, call.host, call.port, call.tls,
        ):
            raise TcpTlsReservationDenied("call_identity_conflict")
        return row

    def _check_grant(self, conn: Connection[dict[str, Any]], call: TcpTlsCall, host: str) -> None:
        grant = conn.execute(
            "SELECT revoked_at FROM conversation_tcp_tls_authorizations "
            "WHERE conversation_id=%s AND id=%s AND host=%s AND port=%s AND tls=%s FOR SHARE",
            (self.conversation_id, call.authorization_id, host, call.port, call.tls),
        ).fetchone()
        if grant is None or grant["revoked_at"] is not None:
            raise TcpTlsReservationDenied("authorization_required")

    def _reap_stopped(self, conn: Connection[dict[str, Any]]) -> None:
        # A reserved row has never crossed begin. Once started, only a
        # supervisor-proven worker exit frees an ambiguous concurrency slot.
        # Neither transition refunds target or conversation quota.
        conn.execute(
            "UPDATE conversation_tcp_tls_reservations r SET state='stopped' "
            "FROM turns t, worker_runs w, conversation_tcp_tls_authorizations a "
            "WHERE r.conversation_id=%s AND r.state='reserved' AND t.id=r.turn_id "
            "AND w.id=r.worker_run_id AND a.id=r.authorization_id "
            "AND (r.expires_at<=clock_timestamp() OR a.revoked_at IS NOT NULL OR t.status<>'running' "
            "OR t.attempt_id IS DISTINCT FROM r.attempt_id OR t.worker_run_id IS DISTINCT FROM r.worker_run_id "
            "OR w.exited_at IS NOT NULL)", (self.conversation_id,),
        )
        conn.execute(
            "UPDATE conversation_tcp_tls_reservations r SET state='unknown' FROM worker_runs w "
            "WHERE r.conversation_id=%s AND r.state='started' AND w.id=r.worker_run_id AND w.exited_at IS NOT NULL",
            (self.conversation_id,),
        )

    def reserve(self, call: TcpTlsCall) -> UUID:
        """Charge one attempt; the returned receipt is not a send authorization."""
        host = call.canonical_host()
        with self._transaction() as (conn, _):
            if self._existing(conn, call) is not None:
                raise TcpTlsReservationDenied("call_already_reserved")
            # Missing history is ambiguous for a recovered Turn, especially
            # across a deployment. This seam has no durable freshness proof.
            if conn.execute(
                "SELECT 1 FROM turns WHERE id=%s AND recovery_count>0", (self.turn_id,),
            ).fetchone() is not None:
                raise TcpTlsReservationDenied("recovered_call_not_admissible")
            self._check_grant(conn, call, host)
            self._reap_stopped(conn)
            stamp = conn.execute("SELECT clock_timestamp() AS ts").fetchone()
            assert stamp is not None
            now = stamp["ts"]
            # Never-started receipts still count, but a delayed begin resets pacing.
            ledger = conn.execute(
                "SELECT count(*) FILTER (WHERE state IN ('reserved','started')) AS active, count(*) AS total, "
                "count(*) FILTER (WHERE host=%s AND port=%s) AS target_total, "
                "max(coalesce(started_at,reserved_at)) FILTER (WHERE host=%s AND port=%s) AS target_latest, "
                "max(coalesce(started_at,reserved_at)) AS latest "
                "FROM conversation_tcp_tls_reservations WHERE conversation_id=%s",
                (host, call.port, host, call.port, self.conversation_id),
            ).fetchone()
            assert ledger is not None
            if ledger["active"] >= MAX_CONCURRENT_CHECKS_PER_INVESTIGATION:
                raise TcpTlsReservationDenied("concurrency_limit_exhausted")
            if ledger["target_latest"] and (now - ledger["target_latest"]).total_seconds() < MIN_ATTEMPT_INTERVAL_SECONDS:
                raise TcpTlsReservationDenied("frequency_limit_exhausted")
            if ledger["target_total"] >= MAX_ATTEMPTS_PER_TARGET:
                raise TcpTlsReservationDenied("attempt_limit_exhausted")
            if ledger["total"] >= MAX_TCP_ATTEMPTS_PER_INVESTIGATION:
                raise TcpTlsReservationDenied("conversation_attempt_limit_exhausted")
            if ledger["latest"] and (now - ledger["latest"]).total_seconds() < MIN_TCP_ATTEMPT_INTERVAL_PER_INVESTIGATION_SECONDS:
                raise TcpTlsReservationDenied("conversation_frequency_limit_exhausted")
            reservation = uuid4()
            conn.execute(
                "INSERT INTO conversation_tcp_tls_reservations "
                "(id,conversation_id,turn_id,attempt_id,worker_run_id,model_turn,call_id,call_index,authorization_id,"
                "requested_host,host,port,tls,reserved_at,expires_at,dispatch_state) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::timestamptz+make_interval(secs=>%s),"
                "'eligible')",
                (reservation, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id,
                 call.model_turn, call.call_id, call.call_index, call.authorization_id, call.host, host,
                 call.port, call.tls, now, now, MAX_TIMEOUT_SECONDS),
            )
        return reservation

    def _own_receipt(self, conn: Connection[dict[str, Any]], call: TcpTlsCall, receipt: UUID) -> dict[str, Any]:
        row = self._existing(conn, call)
        if row is None or (row["id"], row["attempt_id"], row["worker_run_id"]) != (
            receipt, self.attempt_id, self.worker_run_id,
        ):
            raise TcpTlsReservationDenied("reservation_not_usable")
        return row

    def begin(self, call: TcpTlsCall, receipt: UUID) -> None:
        """Record write-ahead intent exactly once; this is not dispatch authorization.

        A lost commit response is not permission to proceed. No transaction
        spans a network request; integration needs its own final send gate.
        """
        host = call.canonical_host()
        with self._transaction() as (conn, _):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "reserved":
                raise TcpTlsReservationDenied("reservation_not_usable")
            self._check_grant(conn, call, host)
            if conn.execute(
                "UPDATE conversation_tcp_tls_reservations SET state='started',started_at=clock_timestamp(),"
                "dispatch_state=CASE WHEN dispatch_state='eligible' THEN 'pending' ELSE dispatch_state END "
                "WHERE id=%s AND expires_at>clock_timestamp() RETURNING id", (receipt,),
            ).fetchone() is None:
                raise TcpTlsReservationDenied("reservation_expired")

    def admit_dispatch(self, call: TcpTlsCall, receipt: UUID) -> None:
        """Consume final durable permission without initiating transport.

        A failed or ambiguous commit is not permission. A committed return is
        only a ledger admission, not ordering against socket initiation. No
        caller work runs inside this transaction.
        """
        host = call.canonical_host()
        with self._transaction(final_admission=True) as (conn, _):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "started" or row["dispatch_state"] != "pending":
                raise TcpTlsReservationDenied("reservation_not_usable")
            self._check_grant(conn, call, host)
            updated = conn.execute(
                "UPDATE conversation_tcp_tls_reservations SET dispatch_state='admitted' "
                "WHERE id=%s AND state='started' AND dispatch_state='pending' "
                "AND expires_at>clock_timestamp() RETURNING id",
                (receipt,),
            ).fetchone()
            if updated is None:
                expired = conn.execute(
                    "SELECT 1 FROM conversation_tcp_tls_reservations "
                    "WHERE id=%s AND expires_at<=clock_timestamp()", (receipt,),
                ).fetchone()
                raise TcpTlsReservationDenied("reservation_expired" if expired else "reservation_not_usable")

    def complete(self, call: TcpTlsCall, receipt: UUID, result: dict[str, Any]) -> None:
        """Persist a bounded, caller-processed summary; settlement is not proof of dispatch."""
        summary = _bounded_summary(call, call.canonical_host(), result)
        with self._transaction(allow_cancelling=True) as (conn, status):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "started":
                raise TcpTlsReservationDenied("reservation_not_usable")
            if status == "cancelling":
                # Keep the late completion for audit, not result delivery.
                summary.update(returned_after_cancel=True, used_for_analysis=False)
            conn.execute("UPDATE conversation_tcp_tls_reservations SET state='completed',result=%s WHERE id=%s",
                         (Jsonb(summary), receipt))

    def reconcile(self, call: TcpTlsCall) -> TcpTlsReconciliation:
        """Read domain facts without yielding a receipt or any send permission.

        Missing is not proof of no send (including pre-ledger history); the
        recovery caller must not fall through to fresh reservation on missing.
        """
        call.canonical_host()
        with self._transaction(allow_cancelling=True) as (conn, status):
            self._reap_stopped(conn)
            row = self._existing(conn, call)
            if row is None:
                return TcpTlsReconciliation("missing")
            if row["state"] == "completed":
                if status == "cancelling":
                    return TcpTlsReconciliation("cancelled")
                return TcpTlsReconciliation("completed", row["result"])
            if row["state"] == "stopped":
                return TcpTlsReconciliation("stopped")
            if row["state"] == "unknown":
                return TcpTlsReconciliation("unknown")
            return TcpTlsReconciliation("reserved" if row["state"] == "reserved" else "in_progress")
