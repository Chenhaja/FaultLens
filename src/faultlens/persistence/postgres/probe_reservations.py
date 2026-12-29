"""Durable admission/reconciliation for exact operator-approved TCP/TLS calls.

This ledger is not Tool WAL. It never performs I/O to a probe target or returns
permission to resend an existing call. Only a fresh, committed begin may be
used alongside the transport's independent safety/send gates.
"""
from __future__ import annotations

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
        self, *, allow_cancelling: bool = False,
    ) -> Iterator[tuple[Connection[dict[str, Any]], str]]:
        with self.pool.connection() as conn, conn.transaction():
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
            "state,result FROM conversation_tcp_tls_reservations "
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
                "requested_host,host,port,tls,reserved_at,expires_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::timestamptz+make_interval(secs=>%s))",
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
        """Consume the receipt exactly once, checking claim, revocation and expiry.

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
                "UPDATE conversation_tcp_tls_reservations SET state='started',started_at=clock_timestamp() "
                "WHERE id=%s AND expires_at>clock_timestamp() RETURNING id", (receipt,),
            ).fetchone() is None:
                raise TcpTlsReservationDenied("reservation_expired")

    def complete(self, call: TcpTlsCall, receipt: UUID, result: dict[str, Any]) -> None:
        """Persist a caller-supplied, already policy-processed terminal outcome."""
        call.canonical_host()
        if not isinstance(result, dict) or result.get("status") not in ("succeeded", "failed", "denied"):
            raise TcpTlsReservationDenied("invalid_probe_result")
        with self._transaction(allow_cancelling=True) as (conn, status):
            row = self._own_receipt(conn, call, receipt)
            if row["state"] != "started":
                raise TcpTlsReservationDenied("reservation_not_usable")
            if status == "cancelling":
                # Keep the late completion for audit, not result delivery.
                result = {**result, "returned_after_cancel": True, "used_for_analysis": False}
            conn.execute("UPDATE conversation_tcp_tls_reservations SET state='completed',result=%s WHERE id=%s",
                         (Jsonb(result), receipt))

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
