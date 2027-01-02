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

from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim, observation_selection_matches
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
    selected_investigation_id: UUID | None = None
    display_independent: bool = False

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
        """Hold the exact conversation and live Turn claim during admission."""
        conversation = self._lock_conversation(conn)
        owner = lock_live_turn_claim(conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id)
        if owner != "running" or (not self.display_independent and not observation_selection_matches(
            conn, self.conversation_id, conversation["active_investigation_id"], self.selected_investigation_id,
        )):
            raise ObservationDenied("observation_not_allowed")

    def _lock_conversation(self, conn: Any) -> Any:
        selection = "id" if self.display_independent else "active_investigation_id"
        row = conn.execute(f"SELECT {selection} FROM conversations WHERE id=%s FOR UPDATE",
                           (self.conversation_id,)).fetchone()
        if row is None:
            raise ObservationDenied("observation_not_allowed")
        return row

    def prior_evidence_scope(self, conn: Any) -> UUID | None:
        """Limit only old saved reads/proofs; a mismatch does not revoke the live claim."""
        selected = self.selected_investigation_id
        if selected is None or not self.display_independent:
            return selected  # Legacy admission already checked its selection.
        # The caller holds the exact live claim and conversation lock. A new
        # pointer cannot grant access to a different group mid-Turn.
        row = conn.execute(
            "SELECT active_investigation_id FROM conversations WHERE id=%s", (self.conversation_id,),
        ).fetchone()
        if row is not None and row["active_investigation_id"] == selected and observation_selection_matches(
            conn, self.conversation_id, selected, selected,
        ):
            return selected
        return None

    def check_late_admission(self, conn: Any) -> None:
        """Fence a late synchronous result without reopening analysis admission."""
        self._lock_conversation(conn)
        status = lock_live_turn_claim(conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id)
        if status not in {"running", "cancelling", "cancelled"}:
            raise ObservationDenied("observation_not_allowed")
        if self.display_independent:
            return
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
