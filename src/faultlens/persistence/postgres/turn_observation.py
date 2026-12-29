"""PostgreSQL fences and durable snapshots for a claimed Turn's observations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator
from uuid import UUID

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.prometheus import ObservationDenied, PrometheusSnapshot


@dataclass(frozen=True, slots=True)
class PostgresTurnObservation:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    selected_investigation_id: UUID | None

    @contextmanager
    def _active(self) -> Iterator[Any]:
        with self.pool.connection() as conn:
            conversation = conn.execute(
                "SELECT active_investigation_id FROM conversations WHERE id=%s FOR UPDATE",
                (self.conversation_id,),
            ).fetchone()
            if conversation is None:
                raise ObservationDenied("observation_not_allowed")
            # Match delivery and cancellation: conversation, Turn/worker,
            # then Investigation. Hold all fences through transaction exit.
            owner = conn.execute(
                "SELECT t.id FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
                "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
                "AND t.status='running' AND w.exited_at IS NULL AND w.reconciled_at IS NULL "
                "FOR UPDATE OF t FOR SHARE OF w",
                (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id),
            ).fetchone()
            if owner is None:
                raise ObservationDenied("observation_not_allowed")
            # The conversation pointer can retain a terminal report.
            current = conn.execute(
                "SELECT id,status,job_id,EXISTS (SELECT 1 FROM investigation_turns it "
                "WHERE it.conversation_id=i.conversation_id AND it.investigation_id=i.id "
                "AND it.turn_id=i.source_turn_id) AS canonical "
                "FROM investigations i WHERE conversation_id=%s "
                "AND status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE OF i",
                (self.conversation_id,),
            ).fetchone()
            if self.selected_investigation_id is None:
                selected_is_current = current is None
            else:
                selected_is_current = (
                    current is not None and current["id"] == conversation["active_investigation_id"]
                    == self.selected_investigation_id and current["status"] == "running"
                    and current["job_id"] is None and current["canonical"]
                )
            if not selected_is_current:
                raise ObservationDenied("observation_not_allowed")
            yield conn

    def admit(self) -> None:
        """Return only after the current claim/observation transaction commits."""
        with self._active():
            pass

    def save_prometheus(self, identity: ToolWalIdentity, snapshot: PrometheusSnapshot) -> None:
        if (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
            str(self.conversation_id), str(self.turn_id), str(self.worker_run_id),
        ):
            raise ObservationDenied("observation_not_allowed")
        request, result = snapshot.request, snapshot.result
        with self._active() as conn:
            conn.execute(
                "INSERT INTO turn_evidence (id,conversation_id,turn_id,model_turn,call_id,source,target,"
                "connection_id,observed_start,observed_end,observed_at,query,step_seconds,"
                "query_duration_ms,completeness,value,warnings,sensitive_processed) "
                "VALUES (%s,%s,%s,%s,%s,'prometheus','query',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (snapshot.id, self.conversation_id, self.turn_id, identity.model_turn, identity.call_id,
                 snapshot.connection_id, request.start, request.end,
                 request.start if request.mode == "instant" else None, request.query,
                 request.step.total_seconds() if request.step is not None else None,
                 result["query_duration_ms"], result["completeness"], Jsonb(result["data"]),
                 Jsonb(result["warnings"]), snapshot.sensitive_processed),
            )
