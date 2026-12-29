"""Prepare model requests and historical context for independent legacy investigations."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import json
from typing import Any

from faultlens.config import Settings
from faultlens.context import identify_context, prepare_context, protocol_messages
from faultlens.model import build_request_payload
from faultlens.prompt import render_production_request, runtime_item
from faultlens.safety import SensitivePolicy


@dataclass(frozen=True, slots=True)
class LegacyRequestContext:
    request_messages: list[dict[str, Any]]
    durable_messages: list[dict[str, Any]]
    original_messages: list[dict[str, Any]]
    diagnostics: dict[str, Any]


async def prepare_legacy_investigation_request(
    messages: list[dict[str, Any]], *, settings: Settings,
    generate: Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any]]],
    tools: list[dict[str, Any]], anchor_message_id: str | None,
    request_data: list[dict[str, Any]],
) -> LegacyRequestContext:
    """Fit the wire request while keeping request-only data out of durable and summary inputs."""
    local_records = [item for item in messages if item.get("role") is None]
    original_history = identify_context([item for item in messages if item.get("role") is not None])
    original_messages = [*local_records, *original_history]
    runtime_data = [*request_data, *(item["runtime_data"] for item in local_records)]

    def investigation_request(candidate: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return render_production_request(candidate, investigation=True, data=runtime_data, legacy_report=True)

    prepared, summary = await prepare_context(
        original_history, settings=settings, generate=generate, tools=tools,
        anchor_message_id=anchor_message_id, render_request=investigation_request,
    )
    request_view = protocol_messages(investigation_request(prepared))
    # Reference cards are request-only; checkpoint any retained tool results in full.
    originals = {item["id"]: item for item in original_history if item.get("role") == "tool"}
    durable_messages = [*local_records, *(
        originals[item["id"]] if item.get("role") == "tool" and item.get("id") in originals else item
        for item in prepared
    )]
    diagnostics = {
        "stage": "model_request", "durable_message_count": len(durable_messages),
        "request_message_count": len(request_view),
        "estimated_input_tokens": settings.token_counter.estimate(build_request_payload(settings, request_view, tools))
        + settings.token_reserve,
        "max_input_tokens": settings.max_input_tokens,
        "token_reserve": settings.token_reserve,
        "model_context_tokens": settings.model_context_tokens,
        "tool_names": [item["function"]["name"] for item in tools],
        "compaction_completed": summary is not None or durable_messages != original_messages,
        "summary_present": summary is not None,
    }
    return LegacyRequestContext(request_view, durable_messages, original_messages, diagnostics)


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
