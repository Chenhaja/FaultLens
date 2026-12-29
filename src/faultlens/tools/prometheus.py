"""Read-only Prometheus integration for a claimed conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

from faultlens.config import Settings
from faultlens.prometheus import PrometheusAdapter, PrometheusFailure, PrometheusQuery
from faultlens.tool_pipeline import AgentToolContext, NormalizedToolResult, ToolCall, ToolWalIdentity, normalize_tool_result


class ObservationDenied(Exception):
    """The current Turn or selected Investigation no longer admits observation."""


@dataclass(frozen=True, slots=True)
class PrometheusSnapshot:
    id: UUID
    connection_id: str
    request: PrometheusQuery
    result: dict[str, Any]
    sensitive_processed: bool


@dataclass(frozen=True, slots=True)
class PrometheusObservation:
    """Only the dispatch fence and durable snapshot sink for this tool."""

    admit: Callable[[], None]
    save: Callable[[ToolWalIdentity, PrometheusSnapshot], None]


@dataclass(frozen=True, slots=True)
class PrometheusToolConfig:
    connection: Mapping[str, Any] = field(repr=False)
    options: Mapping[str, Any]

    @classmethod
    def configured(cls, settings: Settings) -> PrometheusToolConfig | None:
        if settings.prometheus_url is None:
            return None
        return cls({
            "url": settings.prometheus_url,
            "username": settings.prometheus_username,
            "password": settings.prometheus_password,
            "bearer_token": settings.prometheus_bearer_token,
        }, {
            "timeout_seconds": settings.prometheus_timeout,
            "max_response_bytes": settings.prometheus_max_response,
            "max_points": settings.prometheus_max_points,
            "allow_egress": settings.allow_egress,
            "allow_insecure_monitoring_http": settings.allow_insecure_monitoring_http,
        })

    def context(self, observation: PrometheusObservation) -> AgentToolContext:
        return AgentToolContext(
            {"prometheus": dict(self.connection)}, dict(self.options), {"observe_prometheus": observation},
        )


async def query_prometheus(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_query, call.arguments, call.identity, call.context, process)


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult({"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}, 0)


def _query(
    arguments: dict[str, Any], identity: ToolWalIdentity | None, context: AgentToolContext | None,
    process: Callable[[Any], tuple[Any, int]],
) -> NormalizedToolResult:
    if context is None or identity is None:
        return _failure("observation_not_allowed")
    connection = context.connections.get("prometheus")
    observation = context.capabilities.get("observe_prometheus")
    if not isinstance(connection, Mapping) or not isinstance(observation, PrometheusObservation):
        return _failure("observation_not_allowed")
    if context.integration_config.get("allow_egress") is not True:
        return _failure("egress_denied")

    try:
        request = PrometheusQuery.parse(arguments)
        connection_id = connection["url"]
        adapter = PrometheusAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **context.integration_config, admit=observation.admit,
        )
        raw = request.execute(adapter)
    except (PrometheusFailure, ObservationDenied) as exc:
        return _failure(exc.code if isinstance(exc, PrometheusFailure) else "observation_not_allowed")
    except (ValueError, OverflowError):
        return _failure("invalid_observation_arguments")

    # Normalize first, so persistence and WAL/model delivery see exactly the
    # same safe payload. A tool must not cite an uncommitted evidence identity.
    try:
        safe = normalize_tool_result(raw, process)
    except (ValueError, RecursionError):
        return _failure("sensitive_processing_failed")
    warnings = safe.value["warnings"]
    data = safe.value["data"]
    empty = data == [] or (isinstance(data, dict) and data.get("result") == [])
    evidence_id = uuid4()
    result = {
        "status": "success", "evidence_ids": [str(evidence_id)], "data": safe.value,
        "warnings": warnings, "query_duration_ms": safe.value.get("duration_ms"),
        "completeness": "partial" if warnings else "empty" if empty else "complete", "requeried": True,
    }
    try:
        observation.save(identity, PrometheusSnapshot(evidence_id, connection_id, request, result,
                                                       safe.redaction_count > 0))
    except ObservationDenied:
        return NormalizedToolResult({"status": "unknown", "error_code": "observation_not_allowed",
                                     "evidence_ids": [], "requeried": True}, safe.redaction_count)
    return NormalizedToolResult(result, safe.redaction_count)
