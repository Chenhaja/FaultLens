"""Read bounded historical mapping metadata for configured data sources."""
from collections.abc import Mapping
from typing import Any

from psycopg_pool import ConnectionPool

from faultlens.context.observation_proof import archive_proves


def load_verified_service_mappings(
    pool: ConnectionPool[Any], connections: Mapping[str, str], *, archive_only: bool = False,
) -> list[dict[str, Any]]:
    """Use exact source/connection pairs and the existing unknown-scope view."""
    if not connections:
        return []
    with pool.connection() as conn:
        # Stream candidates: older valid rows can follow malformed provenance,
        # and a baseline never needs to hold all historical archives at once.
        with conn.cursor(name="verified_mapping_candidates") as rows:
            rows.execute(
                """
                SELECT m.service,m.connection_id,m.scope,m.source,m.query_identifier,m.status,
                       m.evidence_id,m.recorded_at,m.uncertainty,m.observation_step_seq,
                       proof.id AS proof_turn_id,proof.tool_trajectory AS proof_trajectory,
                       CASE WHEN proof.id=owner.id THEN receipt.model_turn ELSE proof.model_turn END AS proof_before_round
                FROM service_mapping_versions m
                JOIN unnest(%s::text[], %s::text[]) AS configured(source, connection_id)
                  ON m.source=configured.source AND m.connection_id=configured.connection_id
                LEFT JOIN turn_service_mapping_receipts receipt ON receipt.mapping_id=m.id AND %s
                LEFT JOIN turns owner ON owner.id=receipt.turn_id AND owner.conversation_id=receipt.conversation_id
                LEFT JOIN turns proof ON proof.id=m.evidence_turn_id AND proof.conversation_id=owner.conversation_id
                LEFT JOIN messages owner_answer ON owner_answer.id=owner.assistant_message_id
                   AND owner_answer.conversation_id=owner.conversation_id AND owner_answer.role='assistant'
                LEFT JOIN messages proof_answer ON proof_answer.id=proof.assistant_message_id
                   AND proof_answer.conversation_id=proof.conversation_id AND proof_answer.role='assistant'
                LEFT JOIN messages owner_input ON owner_input.id=owner.user_message_id AND owner_input.conversation_id=owner.conversation_id
                LEFT JOIN messages proof_input ON proof_input.id=proof.user_message_id AND proof_input.conversation_id=proof.conversation_id
                WHERE m.scope IS NULL AND m.status='verified'
                  AND (m.evidence_id IS NOT NULL OR (
                      m.observation_step_seq IS NOT NULL AND owner.tool_trajectory IS NOT NULL
                      AND owner.status IN ('succeeded','handed_off') AND owner.error_code IS NULL AND owner_answer.id IS NOT NULL
                      AND proof.tool_trajectory IS NOT NULL AND proof.status IN ('succeeded','handed_off')
                      AND proof.error_code IS NULL AND proof_answer.id IS NOT NULL
                      AND (proof.id=owner.id OR (proof.result_type IN ('report','handoff') AND proof_input.seq<owner_input.seq))
                  ))
                ORDER BY m.recorded_at DESC,m.id
                """,
                (list(connections), list(connections.values()), archive_only),
            )
            result = []
            for row in rows:
                if row["observation_step_seq"] is not None and not archive_proves(
                    row["proof_trajectory"], turn_id=row["proof_turn_id"], source=row["source"],
                    connection=row["connection_id"], identifier=row["query_identifier"],
                    step_seq=row["observation_step_seq"], before_round=row["proof_before_round"],
                ):
                    continue
                item = {key: row[key] for key in ("service", "connection_id", "scope", "source",
                                                 "query_identifier", "status", "uncertainty")}
                if not archive_only:
                    item["evidence_id"] = str(row["evidence_id"])
                result.append(dict(item, recorded_at=row["recorded_at"].isoformat()))
                if len(result) == 100:
                    break
    return result
