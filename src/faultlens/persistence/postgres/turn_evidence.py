"""Durable saved-evidence reads, scoped to a claimed canonical Turn."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from faultlens.persistence.postgres.turn_evidence_retention import lock_turn_evidence_availability
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation


@dataclass(frozen=True, slots=True)
class PostgresTurnEvidence:
    claim: PostgresTurnObservation
    retention_seconds: int

    def read(self, evidence_id: UUID, source: str, connection_id: str) -> dict[str, Any] | None:
        with self.claim.active_transaction() as conn:
            lock_turn_evidence_availability(conn)
            row = conn.execute("""
                SELECT e.id,e.source,e.target,e.observed_at,e.observed_start,e.observed_end,e.step_seconds,
                       e.query_duration_ms,e.executed_at,e.query,e.unit,e.completeness,e.value,e.warnings,
                       e.sensitive_processed
                FROM turn_evidence e LEFT JOIN turn_evidence_retired r ON r.id=e.id
                WHERE e.id=%s AND e.conversation_id=%s AND e.source=%s AND e.connection_id=%s
                  AND r.id IS NULL AND e.executed_at >= clock_timestamp()-make_interval(secs => %s)
                  AND (e.turn_id=%s OR EXISTS (
                    SELECT 1 FROM investigation_turns it
                    JOIN turns t ON t.conversation_id=it.conversation_id AND t.id=it.turn_id
                    WHERE it.conversation_id=e.conversation_id AND it.turn_id=e.turn_id
                      AND it.investigation_id=%s AND it.result_type IN ('report','handoff')
                      AND t.status IN ('handed_off','succeeded') AND t.assistant_message_id IS NOT NULL
                ))
            """, (evidence_id, self.claim.conversation_id, source, connection_id, self.retention_seconds,
                  self.claim.turn_id, self.claim.selected_investigation_id)).fetchone()
            return dict(row) if row is not None else None
