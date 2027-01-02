"""Durable saved-evidence reads, scoped to a claimed canonical Turn."""
from __future__ import annotations

from dataclasses import dataclass
from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID

from faultlens.persistence.postgres.turn_evidence_retention import lock_turn_evidence_availability
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation


# Called under the same conversation/claim/selection locks for read and model admission.
_VISIBLE = """
    e.conversation_id=%s AND r.id IS NULL
    AND e.executed_at >= clock_timestamp()-make_interval(secs => %s)
    AND (e.turn_id=%s OR EXISTS (
        SELECT 1 FROM investigation_turns it
        JOIN turns t ON t.conversation_id=it.conversation_id AND t.id=it.turn_id
        JOIN messages m ON m.conversation_id=t.conversation_id AND m.id=t.assistant_message_id
        WHERE it.conversation_id=e.conversation_id AND it.turn_id=e.turn_id
          AND it.investigation_id=%s AND COALESCE(t.result_type,it.result_type) IN ('report','handoff')
          AND t.status IN ('handed_off','succeeded') AND m.role='assistant'
    ))
"""


def available_evidence(
    conn: Any, refs: set[tuple[UUID, str]], connections: Mapping[str, str], *,
    conversation_id: UUID, turn_id: UUID, selected_investigation_id: UUID | None, retention_seconds: int,
) -> set[tuple[UUID, str]]:
    ids = {identifier for identifier, source in refs if source in connections}
    if not ids:
        return set()
    lock_turn_evidence_availability(conn)
    rows = conn.execute(f"""
        SELECT e.id,e.source,e.connection_id
        FROM turn_evidence e LEFT JOIN turn_evidence_retired r ON r.id=e.id
        WHERE e.id=ANY(%s) AND {_VISIBLE}
    """, (list(ids), conversation_id, retention_seconds, turn_id, selected_investigation_id)).fetchall()
    return {(row['id'], row['source']) for row in rows if row['source'] in connections
            and row['connection_id'] == connections[row['source']]}


@dataclass(frozen=True, slots=True)
class PostgresTurnEvidence:
    claim: PostgresTurnObservation
    retention_seconds: int

    def read(
        self, evidence_id: UUID, source: str, connection_id: str, *,
        on_dispatch: Callable[[Any], None] | None = None,
    ) -> dict[str, Any] | None:
        with self.claim.active_transaction() as conn:
            prior_scope = self.claim.prior_evidence_scope(conn)
            lock_turn_evidence_availability(conn)
            admitted = conn.execute(f"""
                SELECT e.id FROM turn_evidence e LEFT JOIN turn_evidence_retired r ON r.id=e.id
                WHERE e.id=%s AND e.source=%s AND e.connection_id=%s AND {_VISIBLE}
                FOR SHARE OF e
            """, (evidence_id, source, connection_id, self.claim.conversation_id, self.retention_seconds,
                  self.claim.turn_id, prior_scope)).fetchone()
            if admitted is None:
                return None
            if on_dispatch is not None:
                on_dispatch(conn)
            row = conn.execute("""
                SELECT id,source,target,observed_at,observed_start,observed_end,step_seconds,
                       query_duration_ms,executed_at,query,unit,completeness,value,warnings,sensitive_processed
                FROM turn_evidence WHERE id=%s
            """, (evidence_id,)).fetchone()
            return dict(row) if row is not None else None
