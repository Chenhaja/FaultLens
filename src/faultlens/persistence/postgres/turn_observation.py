"""PostgreSQL fences and durable snapshots for a claimed Turn's observations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field, replace
import logging
import threading
from typing import Any, Callable, Iterator
from uuid import UUID

from psycopg import Error as PostgresError
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_gate import observation_selection_matches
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

    def admit(self, on_dispatch: Callable[[Any], None] | None = None) -> None:
        """Return only after the current claim/observation transaction commits."""
        with self.active_transaction() as conn:
            if on_dispatch is not None:
                on_dispatch(conn)
            self._mark_admitted(True)


    def accept_live(self, identity: ToolWalIdentity) -> None:
        """Accept an observation under the live owner without writing a second archive."""
        try:
            if (not self._admitted_on_this_thread() or (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
                str(self.conversation_id), str(self.turn_id), str(self.worker_run_id),
            )):
                raise ObservationDenied("observation_not_allowed")
            with self.active_transaction():
                pass
        finally:
            self._mark_admitted(False)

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
        conn.execute(
            "INSERT INTO turn_evidence (id,conversation_id,turn_id,model_turn,call_id,source,target,"
            "connection_id,observed_start,observed_end,observed_at,query,step_seconds,"
            "query_duration_ms,completeness,value,warnings,sensitive_processed,acquisition_succeeded) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (snapshot.id, self.conversation_id, self.turn_id, identity.model_turn, identity.call_id,
             snapshot.source, snapshot.target, snapshot.connection_id, snapshot.start, snapshot.end,
             snapshot.observed_at, snapshot.query, snapshot.step_seconds,
             result["query_duration_ms"], result["completeness"], Jsonb(result["data"]),
             Jsonb(result["warnings"]), snapshot.sensitive_processed,
             result.get("status") == "success" and not late),
        )
