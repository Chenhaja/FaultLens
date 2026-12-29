"""Read-only Prometheus integration for a claimed conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from faultlens.config import Settings
from faultlens.prometheus import PrometheusAdapter, PrometheusFailure, PrometheusQuery, read_with_transport_retry
from faultlens.tool_pipeline import (
    AgentToolContext, NormalizedToolResult, ToolCall, ToolWalIdentity, normalize_tool_result, validate_arguments,
)
from faultlens.tool_registry import CONVERSATION_TOOLSET, ToolRegistry
from faultlens.tools.observation import ObservationAccess, ObservationDenied, ObservationSnapshot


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

    def context(self, observation: ObservationAccess, *, retry_transport: bool = True) -> AgentToolContext:
        options = dict(self.options)
        if not retry_transport:
            options["retry_transport"] = False
        return AgentToolContext(
            {"prometheus": dict(self.connection)}, options, {"observe_prometheus": observation},
        )


def prometheus_argument_rejection(registry: ToolRegistry, arguments: dict[str, Any]) -> dict[str, Any] | None:
    """Classify only deterministic, pre-dispatch conversation query errors."""
    if "prometheus_query" not in registry.names():
        return None  # Missing capability is not proof of invalid arguments.
    try:
        validate_arguments(registry, CONVERSATION_TOOLSET, "prometheus_query", arguments)
    except (ValueError, TypeError):
        return _failure_value("invalid_observation_arguments")
    try:
        PrometheusQuery.parse(arguments)
    except (ValueError, OverflowError):
        return _failure_value("invalid_observation_arguments")
    return None


async def query_prometheus(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_query, call.arguments, call.identity, call.context, process)


def _failure_value(code: str) -> dict[str, Any]:
    return {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult(_failure_value(code), 0)


def _query(
    arguments: dict[str, Any], identity: ToolWalIdentity | None, context: AgentToolContext | None,
    process: Callable[[Any], tuple[Any, int]],
) -> NormalizedToolResult:
    if context is None or identity is None:
        return _failure("observation_not_allowed")
    connection = context.connections.get("prometheus")
    observation = context.capabilities.get("observe_prometheus")
    if not isinstance(connection, Mapping) or not isinstance(observation, ObservationAccess):
        return _failure("observation_not_allowed")
    if context.integration_config.get("allow_egress") is not True:
        return _failure("egress_denied")

    try:
        request = PrometheusQuery.parse(arguments)
        connection_id = connection["url"]
        options = dict(context.integration_config)
        retry_transport = options.pop("retry_transport", True)
        adapter = PrometheusAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **options, admit=observation.admit,
        )
        raw = read_with_transport_retry(lambda: request.execute(adapter)) if retry_transport else request.execute(adapter)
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
    return observation.finish(identity, ObservationSnapshot(
        evidence_id, "prometheus", "query", connection_id, request.query, request.start, request.end,
        result, safe.redaction_count > 0,
        observed_at=request.start if request.mode == "instant" else None,
        step_seconds=request.step.total_seconds() if request.step is not None else None,
        recovery_arguments=arguments,
    ), safe.redaction_count)
