"""PostgreSQL fences and durable snapshots for a claimed Turn's observations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator
from uuid import UUID

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_recovery import observation_receipt, observation_selection_matches
from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.observation import ObservationDenied, ObservationSnapshot


@dataclass(frozen=True, slots=True)
class PostgresTurnObservation:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    selected_investigation_id: UUID | None

    @contextmanager
    def active_transaction(self) -> Iterator[Any]:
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
            if not observation_selection_matches(
                conn, self.conversation_id, conversation["active_investigation_id"], self.selected_investigation_id,
            ):
                raise ObservationDenied("observation_not_allowed")
            yield conn

    def admit(self) -> None:
        """Return only after the current claim/observation transaction commits."""
        with self.active_transaction():
            pass

    def save(self, identity: ToolWalIdentity, snapshot: ObservationSnapshot) -> None:
        if (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
            str(self.conversation_id), str(self.turn_id), str(self.worker_run_id),
        ):
            raise ObservationDenied("observation_not_allowed")
        result = snapshot.result
        with self.active_transaction() as conn:
            receipt = None
            authority = None
            if (snapshot.source, snapshot.target) == ("prometheus", "query") and snapshot.recovery_arguments is not None:
                authority = conn.execute(
                    "SELECT recovery_frontier FROM turns WHERE conversation_id=%s AND id=%s",
                    (self.conversation_id, self.turn_id),
                ).fetchone()["recovery_frontier"]
                receipt = observation_receipt(authority, self.worker_run_id, self.selected_investigation_id,
                                              identity, snapshot.recovery_arguments, result)
            conn.execute(
                "INSERT INTO turn_evidence (id,conversation_id,turn_id,model_turn,call_id,source,target,"
                "connection_id,observed_start,observed_end,observed_at,query,step_seconds,"
                "query_duration_ms,completeness,value,warnings,sensitive_processed,recovery_receipt,acquisition_succeeded) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (snapshot.id, self.conversation_id, self.turn_id, identity.model_turn, identity.call_id,
                 snapshot.source, snapshot.target, snapshot.connection_id, snapshot.start, snapshot.end,
                 snapshot.observed_at, snapshot.query, snapshot.step_seconds,
                 result["query_duration_ms"], result["completeness"], Jsonb(result["data"]),
                 Jsonb(result["warnings"]), snapshot.sensitive_processed, Jsonb(receipt) if receipt else None,
                 result.get("status") == "success" and not result.get("returned_after_cancel")),
            )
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
