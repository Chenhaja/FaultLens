"""Atomic mapping assertions for a currently claimed, selected conversation Turn."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Any, Callable
from uuid import UUID

from faultlens.context.observation_proof import archive_proves
from faultlens.persistence.postgres.turn_evidence_retention import lock_turn_evidence_availability
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation
from faultlens.service_mappings import insert_mapping_version, mapping_rejected
from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.observation import ObservationDenied


def _receipt(mapping_id: UUID | None, status: str | None, error_code: str | None) -> dict[str, Any]:
    if error_code is not None:
        return mapping_rejected(error_code)
    assert mapping_id is not None and status in {"candidate", "verified"}
    return {"status": "saved", "mapping_id": str(mapping_id), "mapping_status": status,
            "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}


@dataclass(frozen=True, slots=True)
class PostgresTurnServiceMapping:
    owner: PostgresTurnObservation
    evidence_retention_seconds: int
    visible_observations: Callable[[str, str, str], list[tuple[UUID, int, int]]] | None = None

    def settle(
        self, identity: ToolWalIdentity, arguments: Any, connection_id: str | None, rejection: str | None, *,
        on_dispatch: Callable[[Any], None] | None = None,
    ) -> dict[str, Any]:
        owner = self.owner
        if (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
            str(owner.conversation_id), str(owner.turn_id), str(owner.worker_run_id),
        ) or (type(identity.model_turn) is not int or identity.model_turn <= 0 or not identity.call_id
              or type(identity.call_index) is not int or identity.call_index < 0):
            raise ObservationDenied("service_mapping_not_allowed")
        key = (owner.conversation_id, owner.turn_id, identity.model_turn, identity.call_id)
        receipt_scope = None if owner.display_independent else owner.selected_investigation_id
        # Batch position is an exact receipt field, not part of the logical key.
        # Keep a fingerprint rather than a second copy of arguments or config.
        digest = sha256(json.dumps([identity.call_index, arguments, connection_id], ensure_ascii=True, sort_keys=True,
                                   allow_nan=False, separators=(",", ":")).encode()).digest()
        with owner.active_transaction() as conn:
            prior = conn.execute(
                "SELECT r.inputs_digest,r.selected_investigation_id,r.mapping_id,r.error_code,m.status "
                "FROM turn_service_mapping_receipts r LEFT JOIN service_mapping_versions m ON m.id=r.mapping_id "
                "WHERE r.conversation_id=%s AND r.turn_id=%s AND r.model_turn=%s AND r.call_id=%s", key,
            ).fetchone()
            if prior is not None:
                if (prior["inputs_digest"], prior["selected_investigation_id"]) != (
                    digest, receipt_scope,
                ):
                    raise ValueError("mapping receipt logical call mismatch")
                return _receipt(prior["mapping_id"], prior["status"], prior["error_code"])

            mapping_id = None
            if rejection is None:
                assert connection_id is not None
                mapping_id, rejection = self._append(conn, identity, arguments, connection_id, on_dispatch=on_dispatch)
            conn.execute(
                "INSERT INTO turn_service_mapping_receipts "
                "(conversation_id,turn_id,model_turn,call_id,selected_investigation_id,inputs_digest,mapping_id,error_code) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (*key, receipt_scope, digest, mapping_id, rejection),
            )
            return _receipt(mapping_id, arguments.get("status"), rejection)

    def _append(
        self, conn: Any, identity: ToolWalIdentity, arguments: dict[str, str], connection_id: str, *,
        on_dispatch: Callable[[Any], None] | None,
    ) -> tuple[UUID | None, str | None]:
        source, identifier, status = arguments["source"], arguments["query_identifier"], arguments["status"]
        evidence_id = evidence_turn_id = None
        observation_step_seq = None
        if self.visible_observations is not None:
            if "evidence_id" in arguments:
                return None, "invalid_service_mapping_arguments"
            if status == "verified":
                match = self._observed_proof(conn, identity.model_turn, source, connection_id, identifier)
                if match is None:
                    return None, "service_mapping_evidence_unavailable"
                evidence_turn_id, observation_step_seq = match
        elif "evidence_id" in arguments:
            try:
                evidence_id = UUID(arguments["evidence_id"])
            except ValueError:
                return None, "invalid_service_mapping_arguments"
            evidence_turn_id = self._proof(conn, identity.model_turn, evidence_id, source, connection_id, identifier)
            if evidence_turn_id is None:
                return None, "service_mapping_evidence_unavailable"
        elif status == "verified":
            return None, "service_mapping_evidence_unavailable"

        if on_dispatch is not None:
            on_dispatch(conn)
        mapping_id = insert_mapping_version(
            conn, service=arguments["service"], source=source, connection_id=connection_id,
            scope=None, query_identifier=identifier, status=status, evidence_id=evidence_id,
            evidence_fields=(source if evidence_turn_id else None, None, None, None),
            evidence_turn_id=evidence_turn_id, observation_step_seq=observation_step_seq,
            uncertainty=arguments["uncertainty"],
        )
        return mapping_id, None

    def _observed_proof(self, conn: Any, model_turn: int, source: str, connection: str,
                        identifier: str) -> tuple[UUID, int] | None:
        assert self.visible_observations is not None
        owner = self.owner
        for turn_id, earlier_round, step_seq in self.visible_observations(source, connection, identifier):
            if turn_id == owner.turn_id:
                if earlier_round < model_turn:
                    return turn_id, step_seq
                continue
            # Hot staging alone is not delivery; check formal status and an
            # earlier input, not Investigation selection, while holding claim.
            delivered = conn.execute("""
                SELECT prior.tool_trajectory,prior.model_turn FROM turns prior
                JOIN turns current ON current.conversation_id=prior.conversation_id AND current.id=%s
                JOIN messages older ON (older.conversation_id,older.id)=(prior.conversation_id,prior.user_message_id)
                JOIN messages newer ON (newer.conversation_id,newer.id)=(current.conversation_id,current.user_message_id)
                JOIN messages assistant ON (assistant.conversation_id,assistant.id)=(prior.conversation_id,prior.assistant_message_id)
                LEFT JOIN investigation_turns formal ON (formal.conversation_id,formal.turn_id)=(prior.conversation_id,prior.id)
                WHERE prior.conversation_id=%s AND prior.id=%s AND prior.tool_trajectory IS NOT NULL
                  AND COALESCE(prior.result_type, formal.result_type) IN ('report','handoff')
                  AND prior.status IN ('succeeded','handed_off')
                  AND assistant.role='assistant' AND prior.error_code IS NULL
                  AND %s<prior.model_turn AND older.seq<newer.seq
            """, (owner.turn_id, owner.conversation_id, turn_id, earlier_round)).fetchone()
            if delivered is not None and archive_proves(
                delivered["tool_trajectory"], turn_id=turn_id, source=source, connection=connection,
                identifier=identifier, step_seq=step_seq, before_round=delivered["model_turn"],
            ):
                return turn_id, step_seq
        return None

    def _proof(
        self, conn: Any, model_turn: int, evidence_id: UUID, source: str, connection_id: str,
        identifier: str,
    ) -> UUID | None:
        # The owner transaction already holds the conversation and live claim.
        # Recheck the old prior scope separately, before locking availability.
        owner = self.owner
        prior_scope = owner.prior_evidence_scope(conn)
        lock_turn_evidence_availability(conn)
        row = conn.execute(
            """
            SELECT e.turn_id FROM turn_evidence e
            WHERE e.id=%s AND e.conversation_id=%s AND e.source=%s AND e.connection_id=%s
              AND e.completeness='complete'
              AND COALESCE(e.acquisition_succeeded,e.value->>'status'='success')
              AND NOT EXISTS (SELECT 1 FROM turn_evidence_retired r WHERE r.id=e.id)
              AND e.executed_at >= clock_timestamp()-make_interval(secs => %s)
              AND (e.target=%s OR e.query=%s
                   OR (e.source='tempo' AND e.target='trace:' || %s)
                   OR (e.source IN ('loki','prometheus') AND e.target='label_values:' || %s))
              AND ((e.turn_id=%s AND e.model_turn<%s) OR EXISTS (
                  SELECT 1 FROM investigation_turns link
                  JOIN turns prior ON (prior.conversation_id,prior.id)=(link.conversation_id,link.turn_id)
                  JOIN turns current ON (current.conversation_id,current.id)=(link.conversation_id,%s)
                  JOIN messages older ON (older.conversation_id,older.id)=(prior.conversation_id,prior.user_message_id)
                  JOIN messages newer ON (newer.conversation_id,newer.id)=(current.conversation_id,current.user_message_id)
                  JOIN messages delivered ON (delivered.conversation_id,delivered.id)=(prior.conversation_id,prior.assistant_message_id)
                  WHERE (link.conversation_id,link.turn_id)=(e.conversation_id,e.turn_id)
                    AND link.investigation_id=%s AND COALESCE(prior.result_type,link.result_type) IN ('report','handoff')
                    AND prior.status IN ('succeeded','handed_off') AND delivered.role='assistant'
                    AND prior.error_code IS NULL AND e.model_turn<prior.model_turn AND older.seq<newer.seq
              ))
            FOR SHARE OF e
            """,
            (evidence_id, owner.conversation_id, source, connection_id, self.evidence_retention_seconds,
             identifier, identifier, identifier, identifier, owner.turn_id, model_turn, owner.turn_id,
             prior_scope),
        ).fetchone()
        return row["turn_id"] if row is not None else None
