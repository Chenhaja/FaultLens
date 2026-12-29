"""Read historical topology and mappings for independent legacy investigations."""
from __future__ import annotations

from typing import Any

from psycopg_pool import ConnectionPool

from faultlens import service_mappings, topology
from faultlens.config import Settings


def load_legacy_investigation_history(
    pool: ConnectionPool[Any], settings: Settings,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return legacy observations and mappings with the original read boundaries."""
    mappings: list[dict[str, Any]] = []
    for source, connection_id in (
        ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
    ):
        if connection_id:
            # Read per source even for shared URLs; the limit precedes source filtering.
            with pool.connection() as conn:
                mappings.extend(row for row in service_mappings.list_mappings(
                    conn, connection_id=connection_id, scope=None, limit=100,
                ) if row["source"] == source)
    observations: list[dict[str, Any]] = []
    if settings.tempo_url:
        with pool.connection() as conn:
            observations = topology.query_observations(conn, connection_id=settings.tempo_url, scope=None, limit=100)
    return observations, mappings
