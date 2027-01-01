"""PostgreSQL fences and durable snapshots for a claimed Turn's observations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field, replace
import json
import logging
import threading
from typing import Any, Iterator
from uuid import UUID

from psycopg import Error as PostgresError
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_recovery import observation_receipt, observation_selection_matches
from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.observation import ObservationDenied, ObservationSnapshot, SnapshotWriteFailed


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PostgresTurnObservation:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    selected_investigation_id: UUID | None

    _thread_state: threading.local = field(default_factory=threading.local, init=False, repr=False, compare=False)

    def _admitted_on_this_thread(self) -> bool:
        return bool(getattr(self._thread_state, "admitted", False))

    def _mark_admitted(self, value: bool) -> None:
        self._thread_state.admitted = value

    @contextmanager
    def active_transaction(self, *, late: bool = False) -> Iterator[Any]:
        with self.pool.connection() as conn:
            if late:
                self.check_late_admission(conn)
            else:
                self.check_admission(conn)
            yield conn

    def check_admission(self, conn: Any) -> None:
        """Hold the same claim and selection fences through local task admission."""
        conversation = conn.execute(
            "SELECT active_investigation_id FROM conversations WHERE id=%s FOR UPDATE",
            (self.conversation_id,),
        ).fetchone()
        if conversation is None:
            raise ObservationDenied("observation_not_allowed")
        # Match delivery and cancellation: conversation, Turn/worker, then Investigation.
        owner = conn.execute(
            "SELECT t.id FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
            "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
            "AND t.status='running' AND w.exited_at IS NULL AND w.reconciled_at IS NULL "
            "FOR UPDATE OF t FOR SHARE OF w",
            (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id),
        ).fetchone()
        if owner is None or not observation_selection_matches(
            conn, self.conversation_id, conversation["active_investigation_id"], self.selected_investigation_id,
        ):
            raise ObservationDenied("observation_not_allowed")

    def check_late_admission(self, conn: Any) -> None:
        """Fence a late synchronous result without reopening analysis admission."""
        conversation = conn.execute(
            "SELECT active_investigation_id FROM conversations WHERE id=%s FOR UPDATE",
            (self.conversation_id,),
        ).fetchone()
        if conversation is None:
            raise ObservationDenied("observation_not_allowed")
        row = conn.execute(
            "SELECT t.id,t.status,t.attempt_id,t.worker_run_id FROM turns t "
            "JOIN worker_runs w ON w.id=t.worker_run_id WHERE t.conversation_id=%s AND t.id=%s "
            "AND t.attempt_id=%s AND t.worker_run_id=%s AND t.status IN ('running','cancelling','cancelled') "
            "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t FOR SHARE OF w",
            (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id),
        ).fetchone()
        if row is None:
            raise ObservationDenied("observation_not_allowed")
        if self.selected_investigation_id is None:
            active = conn.execute(
                "SELECT 1 FROM investigations WHERE conversation_id=%s "
                "AND status IN ('queued','running','waiting_user','recovering','cancelling') LIMIT 1",
                (self.conversation_id,),
            ).fetchone()
            if active is not None:
                raise ObservationDenied("observation_not_allowed")
        else:
            selected = conn.execute(
                "SELECT i.id FROM investigations i JOIN investigation_turns it "
                "ON it.conversation_id=i.conversation_id AND it.investigation_id=i.id "
                "AND it.turn_id=%s WHERE i.conversation_id=%s AND i.id=%s "
                "AND i.status IN ('running','cancelling','cancelled') FOR UPDATE OF i",
                (self.turn_id, self.conversation_id, self.selected_investigation_id),
            ).fetchone()
            if selected is None:
                raise ObservationDenied("observation_not_allowed")

    def admit(self) -> None:
        """Return only after the current claim/observation transaction commits."""
        with self.active_transaction():
            self._mark_admitted(True)


    def save(self, identity: ToolWalIdentity, snapshot: ObservationSnapshot) -> None:
        if (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
            str(self.conversation_id), str(self.turn_id), str(self.worker_run_id),
        ):
            raise ObservationDenied("observation_not_allowed")
        admitted = writes_finished = False
        late = False
        try:
            try:
                with self.active_transaction() as conn:
                    admitted = True
                    self._write(conn, identity, snapshot)
                    writes_finished = True
            except ObservationDenied:
                if not self._admitted_on_this_thread():
                    raise
                # Cancellation is accepted independently of external I/O. Join
                # the admitted synchronous work and retain its safe payload as
                # audit evidence, while fencing it out of later analysis.
                late = True
                with self.active_transaction(late=True) as conn:
                    admitted = True
                    snapshot = replace(snapshot, result={
                        **snapshot.result, "returned_after_cancel": True,
                        "used_for_analysis": False,
                    })
                    self._write(conn, identity, snapshot, late=True)
                    writes_finished = True
        except PostgresError as exc:
            state = exc.sqlstate or ""
            confirmed = bool(state) and not state.startswith("08") and state != "40003"
            if not admitted or not confirmed or (writes_finished and not state.startswith(("23", "40"))):
                # On COMMIT, only a known integrity/rollback rejection proves
                # non-persistence; disconnects and unknown outcomes do not.
                raise
            logger.warning("Evidence snapshot persistence failed: %s", type(exc).__name__, extra={
                "event": "evidence_snapshot_persistence_failed", "turn_id": identity.turn_id,
            })
            raise SnapshotWriteFailed from None
        finally:
            self._mark_admitted(False)

    def _write(self, conn: Any, identity: ToolWalIdentity, snapshot: ObservationSnapshot, *, late: bool = False) -> None:
        result = snapshot.result
        receipt = None
        authority = None
        scope = snapshot.source, snapshot.target
        connection_key = {("loki", "stats"): "loki_stats_connection_id",
                          ("tempo", "search"): "tempo_search_connection_id"}.get(scope)
        if snapshot.source == "tempo" and snapshot.target.startswith("trace:"):
            connection_key = "tempo_trace_connection_id"
        if (scope == ("prometheus", "query") or connection_key is not None) and snapshot.recovery_arguments is not None:
            authority = conn.execute(
                "SELECT recovery_frontier FROM turns WHERE conversation_id=%s AND id=%s",
                (self.conversation_id, self.turn_id),
            ).fetchone()["recovery_frontier"]
            if (connection_key is None or (
                    isinstance(authority, dict) and authority.get(connection_key) == snapshot.connection_id)):
                receipt = observation_receipt(authority, self.worker_run_id, self.selected_investigation_id,
                                              identity, snapshot.recovery_arguments, result)
        check_round_trip = receipt is not None
        sql = (
            "INSERT INTO turn_evidence (id,conversation_id,turn_id,model_turn,call_id,source,target,"
            "connection_id,observed_start,observed_end,observed_at,query,step_seconds,"
            "query_duration_ms,completeness,value,warnings,sensitive_processed,recovery_receipt,acquisition_succeeded) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
        )
        stored = conn.execute(
            sql + (" RETURNING value::text AS value" if check_round_trip else ""),
            (snapshot.id, self.conversation_id, self.turn_id, identity.model_turn, identity.call_id,
             snapshot.source, snapshot.target, snapshot.connection_id, snapshot.start, snapshot.end,
             snapshot.observed_at, snapshot.query, snapshot.step_seconds,
             result["query_duration_ms"], result["completeness"], Jsonb(result["data"]),
             Jsonb(result["warnings"]), snapshot.sensitive_processed, Jsonb(receipt) if receipt else None,
             result.get("status") == "success" and not result.get("returned_after_cancel")),
        )
        if check_round_trip:
            # Read the actual stored payload, not a local approximation of
            # jsonb number normalization. The evidence stays usable normally
            # even when its round trip cannot prove an exact recovery result.
            round_trip = json.loads(stored.fetchone()["value"])
            if json.dumps(round_trip, sort_keys=True) != json.dumps(result["data"], sort_keys=True):
                conn.execute("UPDATE turn_evidence SET recovery_receipt=NULL WHERE id=%s", (snapshot.id,))
                receipt = None
        if authority is not None:
            # Bind the evidence commit to the frontier atomically. Retain
            # only bounded identifiers so a vanished receipt is detectable
            # without WAL End. Unsupported/oversized results are unproven.
            ids = authority["committed_evidence_ids"]
            updated = None
            if receipt is not None and len(ids) < len(authority["messages"][-1]["tool_calls"]):
                updated = Jsonb({**authority, "committed_evidence_ids": [*ids, str(snapshot.id)]})
            conn.execute("UPDATE turns SET recovery_frontier=%s WHERE conversation_id=%s AND id=%s",
                         (updated, self.conversation_id, self.turn_id))
