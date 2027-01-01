"""Configured read-only Loki queries for a claimed Conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from typing import Any
from uuid import uuid4

from faultlens.config import Settings
from faultlens.loki import LokiAdapter, LokiFailure
from faultlens.tool_pipeline import (
    AgentToolContext, NormalizedToolResult, ToolCall, normalize_tool_result, validate_arguments,
)
from faultlens.tool_registry import CONVERSATION_TOOLSET, ToolRegistry
from faultlens.tools.observation import ObservationAccess, ObservationDenied, ObservationSnapshot


@dataclass(frozen=True, slots=True)
class LokiToolConfig:
    connection: Mapping[str, Any] = field(repr=False)
    options: Mapping[str, Any]

    @classmethod
    def configured(cls, settings: Settings) -> LokiToolConfig | None:
        if settings.loki_url is None:
            return None
        return cls({
            "url": settings.loki_url,
            "username": settings.loki_username,
            "password": settings.loki_password,
            "bearer_token": settings.loki_bearer_token,
        }, {
            "timeout_seconds": settings.loki_timeout,
            "max_response_bytes": settings.loki_max_response,
            "max_entries": settings.loki_max_entries,
            "max_points": settings.loki_max_points,
            "allow_egress": settings.allow_egress,
            "allow_insecure_monitoring_http": settings.allow_insecure_monitoring_http,
        })

    def context(self, observation: ObservationAccess, *, retry_transport: bool = True) -> AgentToolContext:
        options = dict(self.options)
        if not retry_transport:
            options["retry_transport"] = False
        return AgentToolContext({"loki": dict(self.connection)}, options, {"observe_loki": observation})


def loki_stats_argument_rejection(registry: ToolRegistry, arguments: dict[str, Any]) -> dict[str, Any] | None:
    """Classify deterministic stats errors without dispatching or spending a reread."""
    try:
        validate_arguments(registry, CONVERSATION_TOOLSET, "loki_query_stats", arguments)
        _checked_stats_scope(arguments)
    except LokiFailure as exc:
        return dict(_failure(exc.code).value)
    except (ValueError, TypeError, OverflowError):
        return dict(_failure("invalid_observation_arguments").value)
    return None


def _checked_stats_scope(arguments: dict[str, Any]) -> tuple[str, datetime, datetime]:
    query, start, end = arguments["query"], _timestamp(arguments["start"]), _timestamp(arguments["end"])
    LokiAdapter.stats_params(query, start, end)
    return query, start, end


def _completeness(empty: bool, warnings: list[Any]) -> str:
    return "partial" if warnings else "empty" if empty else "complete"


def _empty_observation(data: Any) -> bool:
    return data == [] or (isinstance(data, dict) and "entries" in data and data["entries"] in (0, "0", None))


def restore_loki_stats(arguments: dict[str, Any], row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Rebuild only a retained index/stats result whose saved scope still matches."""
    try:
        scope = _checked_stats_scope(arguments)
    except (KeyError, ValueError, TypeError, OverflowError, OSError, LokiFailure):
        return None
    if (scope != (row["query"], row["observed_start"], row["observed_end"])
            or row["observed_at"] is not None or row["step_seconds"] is not None
            or not row["acquisition_succeeded"]):
        return None
    value = row["value"]
    if (not isinstance(value, dict) or set(value) != {"status", "data", "warnings", "infos", "duration_ms"}
            or value["status"] != "success" or not isinstance(value["data"], (dict, list))
            or any(not isinstance(value[key], list) or not all(isinstance(item, str) for item in value[key])
                   for key in ("warnings", "infos"))
            or type(value["duration_ms"]) not in (int, float)):
        return None
    warnings = value["warnings"]
    duration = value["duration_ms"]
    completeness = _completeness(_empty_observation(value["data"]), warnings)
    if (warnings, duration, completeness) != (row["warnings"], row["query_duration_ms"], row["completeness"]):
        # Redaction may change some stats fields (including the emptiness
        # signal). If exact reconstruction is ambiguous, don't reuse or reread.
        return None
    return {"status": "success", "evidence_ids": [str(row["id"])], "data": value, "warnings": warnings,
            "query_duration_ms": duration, "completeness": completeness, "requeried": True}


async def query_loki(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_query, call, process)


def _timestamp(value: str) -> datetime:
    if len(value) > 64:
        raise LokiFailure("invalid_range")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise LokiFailure("timezone_required")
    return parsed


def _bounded_logs(raw: dict[str, Any], limit: int) -> dict[str, Any]:
    """Only a streams response is log evidence; cap all streams together."""
    data = raw["data"]
    if not isinstance(data, dict) or data.get("resultType") != "streams" or not isinstance(data.get("result"), list):
        raise LokiFailure("invalid_response")
    streams = []
    remaining = limit
    for stream in data["result"]:
        if not isinstance(stream, dict) or not isinstance(stream.get("values"), list):
            raise LokiFailure("invalid_response")
        if remaining:
            values = stream["values"][:remaining]
            if values:
                streams.append({**stream, "values": values})
                remaining -= len(values)
    return {**raw, "data": {**data, "result": streams}, "entry_count": limit - remaining, "truncated": remaining == 0}


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult({"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}, 0)


def _query(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    context, identity = call.context, call.identity
    if context is None or identity is None:
        return _failure("observation_not_allowed")
    connection = context.connections.get("loki")
    observation = context.capabilities.get("observe_loki")
    if not isinstance(connection, Mapping) or not isinstance(observation, ObservationAccess):
        return _failure("observation_not_allowed")

    arguments = call.arguments
    discover = call.name == "loki_discover"
    query = None if discover else arguments["query"]
    try:
        start = _timestamp(arguments["start"]) if "start" in arguments else None
        end = _timestamp(arguments["end"]) if "end" in arguments else None
        connection_id = connection["url"]
        options = dict(context.integration_config)
        retry_transport = options.pop("retry_transport", True)
        adapter = LokiAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **options, admit=observation.admit,
        )
        if discover:
            if arguments["operation"] == "labels":
                target = "labels"
                request = partial(adapter.labels, start=start, end=end)
            else:
                label = arguments.get("label")
                if label is None:
                    raise LokiFailure("invalid_label")
                target = "label_values:" + label
                request = partial(adapter.label_values, label, start=start, end=end)
        elif query is None or start is None or end is None:
            return _failure("invalid_observation_arguments")
        elif call.name == "loki_query_stats":
            target = "stats"
            request = partial(adapter.query_stats, query, start, end)
        else:
            target = "logs"
            limit = arguments.get("limit", adapter.max_entries)
            request = partial(adapter.query_logs, query, start, end, limit=limit,
                              direction=arguments.get("direction", "backward"))

        try:
            raw = request()
        except LokiFailure as exc:
            if not retry_transport or not exc.retryable:
                raise
            # The second request must pass the same last-use Turn fence.
            raw = request()
        if target == "logs":
            raw = _bounded_logs(raw, limit)
        if discover and (not isinstance(raw["data"], list) or any(not isinstance(item, str) for item in raw["data"])):
            raise LokiFailure("invalid_response")
    except ObservationDenied:
        return _failure("observation_not_allowed")
    except LokiFailure as exc:
        return _failure(exc.code)
    except (ValueError, OverflowError):
        return _failure("invalid_observation_arguments")

    try:
        safe = normalize_tool_result(raw, process)
    except (ValueError, RecursionError):
        return _failure("sensitive_processing_failed")
    warnings = list(safe.value["warnings"])
    if raw.get("truncated"):
        warnings.append("loki_log_entry_limit_reached")
    empty = raw["entry_count"] == 0 if target == "logs" else _empty_observation(raw["data"])
    evidence_id = uuid4()
    result = {
        "status": "success", "evidence_ids": [str(evidence_id)], "data": safe.value,
        "warnings": warnings, "query_duration_ms": raw["duration_ms"],
        "completeness": _completeness(empty, warnings),
        "requeried": True,
    }
    return observation.finish(identity, ObservationSnapshot(
        evidence_id, "loki", target, connection_id, query, start, end, result, safe.redaction_count > 0,
        recovery_arguments=arguments if target == "stats" else None,
    ), safe.redaction_count)
