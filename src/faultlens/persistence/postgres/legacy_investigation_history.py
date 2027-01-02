"""Read and checkpoint history for independent legacy investigations."""
from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens import service_mappings, topology
from faultlens.config import Settings
from faultlens.model import ModelFailure


def archive_context(conn: Any, investigation_id: UUID, messages: list[dict[str, Any]]) -> None:
    """Keep immutable copies before compacted model context replaces them."""
    for message in messages:
        if message.get("role") not in {"user", "assistant"}:
            continue
        identity = str(message.get("id") or hashlib.sha256(json.dumps(message, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest())
        conn.execute(
            "INSERT INTO investigation_context_originals(investigation_id,id,message) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
            (investigation_id, identity, Jsonb(message)),
        )


def checkpoint_legacy_investigation_context(
    pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, *,
    durable_messages: list[dict[str, Any]], original_messages: list[dict[str, Any]],
) -> None:
    """Replace changed context and archive originals in the same fenced transaction."""
    if durable_messages == original_messages:
        return
    with pool.connection() as conn:
        with conn.transaction():
            row = conn.execute(
                "UPDATE investigations SET model_context=%s WHERE id=%s AND job_id=%s AND status='running' AND pending_tool_call IS NULL RETURNING id",
                (Jsonb(durable_messages), investigation_id, job_id),
            ).fetchone()
            if row is None:
                raise ModelFailure("context_checkpoint_rejected")
            archive_context(conn, investigation_id, original_messages)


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
