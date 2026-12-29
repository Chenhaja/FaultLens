"""Atomic mapping assertions for a currently claimed, selected conversation Turn."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation
from faultlens.service_mappings import insert_mapping_version, mapping_rejected
from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.observation import ObservationDenied


@dataclass(frozen=True, slots=True)
class PostgresTurnServiceMapping:
    owner: PostgresTurnObservation
    evidence_retention_seconds: int

    def settle(
        self, identity: ToolWalIdentity, arguments: Any, connection_id: str | None, rejection: str | None,
    ) -> dict[str, Any]:
        owner = self.owner
        if (identity.conversation_id, identity.turn_id, identity.worker_run_id) != (
            str(owner.conversation_id), str(owner.turn_id), str(owner.worker_run_id),
        ) or type(identity.model_turn) is not int or identity.model_turn <= 0 or not identity.call_id:
            raise ObservationDenied("service_mapping_not_allowed")
        key = (owner.conversation_id, owner.turn_id, identity.model_turn, identity.call_id)
        # Keep a fingerprint rather than a second copy of model assertions or
        # arbitrary rejected arguments. Object key ordering is not identity.
        digest = sha256(json.dumps([arguments, connection_id], ensure_ascii=True, sort_keys=True,
                                   allow_nan=False, separators=(",", ":")).encode()).digest()
        with owner.active() as conn:
            prior = conn.execute(
                "SELECT inputs_digest,selected_investigation_id,result FROM turn_service_mapping_receipts "
                "WHERE conversation_id=%s AND turn_id=%s AND model_turn=%s AND call_id=%s", key,
            ).fetchone()
            if prior is not None:
                if (prior["inputs_digest"], prior["selected_investigation_id"]) != (
                    digest, owner.selected_investigation_id,
                ):
                    raise ValueError("mapping receipt logical call mismatch")
                return prior["result"]

            result = mapping_rejected(rejection) if rejection else self._append(conn, identity, arguments, connection_id)
            conn.execute(
                "INSERT INTO turn_service_mapping_receipts "
                "(conversation_id,turn_id,model_turn,call_id,selected_investigation_id,inputs_digest,result) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)", (*key, owner.selected_investigation_id, digest, Jsonb(result)),
            )
            return result

    def _append(
        self, conn: Any, identity: ToolWalIdentity, arguments: dict[str, str], connection_id: str | None,
    ) -> dict[str, Any]:
        source, identifier, status = arguments["source"], arguments["query_identifier"], arguments["status"]
        evidence_id = evidence_turn_id = None
        if "evidence_id" in arguments:
            try:
                evidence_id = UUID(arguments["evidence_id"])
            except ValueError:
                return mapping_rejected("invalid_service_mapping_arguments")
            evidence_turn_id = self._proof(conn, identity.model_turn, evidence_id, source, connection_id, identifier)
            if evidence_turn_id is None:
                return mapping_rejected("service_mapping_evidence_unavailable")
        elif status == "verified":
            return mapping_rejected("service_mapping_evidence_unavailable")

        mapping_id = insert_mapping_version(
            conn, service=arguments["service"], source=source, connection_id=connection_id,
            scope=None, query_identifier=identifier, status=status, evidence_id=evidence_id,
            evidence_fields=(source if evidence_id else None, None, None, None),
            evidence_turn_id=evidence_turn_id, uncertainty=arguments["uncertainty"],
        )
        return {"status": "saved", "mapping_id": str(mapping_id), "mapping_status": status,
                "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}

    def _proof(
        self, conn: Any, model_turn: int, evidence_id: UUID, source: str, connection_id: str | None,
        identifier: str,
    ) -> UUID | None:
        # Add the authoritative retention guard before executing this query.
        owner = self.owner
        row = conn.execute(
            """
            SELECT e.turn_id FROM turn_evidence e
            WHERE e.id=%s AND e.conversation_id=%s AND e.source=%s AND e.connection_id=%s
              AND e.acquisition_succeeded AND e.completeness='complete'
              AND (e.target=%s OR e.query=%s
                   OR (e.source='tempo' AND e.target='trace:' || %s)
                   OR (e.source='loki' AND e.target='label_values:' || %s))
              AND ((e.turn_id=%s AND e.model_turn<%s) OR EXISTS (
                  SELECT 1 FROM investigation_turns link
                  JOIN turns prior ON (prior.conversation_id,prior.id)=(link.conversation_id,link.turn_id)
                  JOIN turns current ON (current.conversation_id,current.id)=(link.conversation_id,%s)
                  JOIN messages older ON (older.conversation_id,older.id)=(prior.conversation_id,prior.user_message_id)
                  JOIN messages newer ON (newer.conversation_id,newer.id)=(current.conversation_id,current.user_message_id)
                  WHERE (link.conversation_id,link.turn_id)=(e.conversation_id,e.turn_id)
                    AND link.investigation_id=%s AND link.result_type IN ('report','handoff')
                    AND prior.status IN ('succeeded','handed_off') AND prior.assistant_message_id IS NOT NULL
                    AND prior.error_code IS NULL AND e.model_turn<prior.model_turn AND older.seq<newer.seq
              ))
            FOR SHARE OF e
            """,
            (evidence_id, owner.conversation_id, source, connection_id, identifier, identifier, identifier, identifier,
             owner.turn_id, model_turn, owner.turn_id, owner.selected_investigation_id),
        ).fetchone()
        return row["turn_id"] if row is not None else None
