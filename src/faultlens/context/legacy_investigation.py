"""Prepare historical request material for independent legacy investigations."""
from __future__ import annotations

import json
from typing import Any

from faultlens.config import Settings
from faultlens.prompt import runtime_item
from faultlens.safety import SensitivePolicy


def project_historical_topology(
    *, connection_id: str | None, observations: list[dict[str, Any]],
    mappings: list[dict[str, Any]], configured_connections: set[str],
) -> dict[str, Any] | None:
    """Project Tempo-connection history with its provenance, not current evidence."""
    # Nonempty reads still emit a snapshot when no rows survive projection.
    if not (mappings or observations):
        return None
    connection_configured = connection_id in configured_connections
    relevant = [row for row in observations if connection_configured
                and row.get("connection_id") == connection_id]
    verified = [row for row in mappings if connection_configured
                and row.get("connection_id") == connection_id
                and row.get("status") == "verified" and row.get("scope") is None
                and row.get("evidence_id")]
    data = {
        "observations": [{key: row.get(key) for key in (
            "id", "connection_id", "scope", "source", "trace_id", "observed_start", "observed_end",
            "completeness", "trigger", "reason", "evidence_id", "evidence_available", "limitations", "absence", "edges",
        )} for row in relevant[:100]],
        "verified_mappings": [{key: row.get(key) for key in (
            "service", "source", "connection_id", "scope", "query_identifier", "status", "evidence_id", "recorded_at", "uncertainty",
        )} for row in verified[:100]],
    }
    return runtime_item("historical_topology", "topology_observations_and_service_mappings",
                        json.loads(json.dumps(data, ensure_ascii=False, default=str)))


def prepare_historical_topology(
    settings: Settings, policy: SensitivePolicy, *, observations: list[dict[str, Any]],
    mappings: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], int]:
    """Redact only the projected data and return its contribution to the input count."""
    configured_connections = {value for value in (settings.tempo_url, settings.prometheus_url, settings.loki_url) if value}
    snapshot = project_historical_topology(
        connection_id=settings.tempo_url, observations=observations, mappings=mappings,
        configured_connections=configured_connections,
    )
    if snapshot is None:
        return [], 0
    snapshot["data"], count = policy.process(snapshot["data"])
    return [snapshot], count
