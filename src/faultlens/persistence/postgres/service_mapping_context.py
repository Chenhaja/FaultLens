"""Read bounded historical mapping metadata for configured data sources."""
from collections.abc import Mapping
from typing import Any

from psycopg_pool import ConnectionPool


def load_verified_service_mappings(
    pool: ConnectionPool[Any], connections: Mapping[str, str], *, archive_only: bool = False,
) -> list[dict[str, Any]]:
    """Use exact source/connection pairs and the existing unknown-scope view."""
    if not connections:
        return []
    with pool.connection() as conn:
        rows = conn.execute(
            """
            SELECT m.service,m.connection_id,m.scope,m.source,m.query_identifier,m.status,
                   m.evidence_id,m.recorded_at,m.uncertainty
            FROM service_mapping_versions m
            JOIN unnest(%s::text[], %s::text[]) AS configured(source, connection_id)
              ON m.source=configured.source AND m.connection_id=configured.connection_id
            WHERE m.scope IS NULL AND m.status='verified'
              AND (m.evidence_id IS NOT NULL OR (%s AND m.observation_step_seq IS NOT NULL))
            ORDER BY m.recorded_at DESC,m.id LIMIT 100
            """,
            (list(connections), list(connections.values()), archive_only),
        ).fetchall()
    result = [dict(row, recorded_at=row["recorded_at"].isoformat()) for row in rows]
    for row in result:
        if archive_only:
            del row["evidence_id"]
        else:
            row["evidence_id"] = str(row["evidence_id"])
    return result
