"""Bounded Tempo observations for a claimed conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from typing import Any
from uuid import uuid4

from faultlens.config import Settings
from faultlens.tempo import MAX_SEARCH_TRACES, TempoAdapter, TempoFailure, search_parameters, validate_trace_id
from faultlens.tool_pipeline import (
    AgentToolContext, NormalizedToolResult, ToolCall, normalize_tool_result, validate_arguments,
)
from faultlens.tool_registry import CONVERSATION_TOOLSET, ToolRegistry
from faultlens.tools.observation import ObservationAccess, ObservationDenied, ObservationSnapshot


@dataclass(frozen=True, slots=True)
class TempoToolConfig:
    connection: Mapping[str, Any] = field(repr=False)
    options: Mapping[str, Any]

    @classmethod
    def configured(cls, settings: Settings) -> TempoToolConfig | None:
        if settings.tempo_url is None:
            return None
        return cls({
            "url": settings.tempo_url,
            "username": settings.tempo_username,
            "password": settings.tempo_password,
            "bearer_token": settings.tempo_bearer_token,
        }, {
            "timeout_seconds": settings.tempo_timeout,
            "max_response_bytes": settings.tempo_max_response,
            "max_traces": settings.tempo_max_traces,
            "allow_egress": settings.allow_egress,
            "allow_insecure_monitoring_http": settings.allow_insecure_monitoring_http,
        })

    def context(self, observation: ObservationAccess, *, retry_transport: bool = True) -> AgentToolContext:
        return AgentToolContext({"tempo": dict(self.connection)},
                                {**self.options, "retry_transport": retry_transport}, {"observe_tempo": observation})


def _search_scope(arguments: dict[str, Any]) -> tuple[str, datetime, datetime]:
    return arguments["query"], _timestamp(arguments["start"]), _timestamp(arguments["end"])


def tempo_search_argument_rejection(
    registry: ToolRegistry, arguments: dict[str, Any], *, max_traces: int,
) -> dict[str, Any] | None:
    """Classify deterministic errors without creating an adapter or spending a reread."""
    try:
        validate_arguments(registry, CONVERSATION_TOOLSET, "tempo_search", arguments)
        search_parameters(*_search_scope(arguments), limit=arguments["limit"], max_traces=max_traces)
    except TempoFailure as exc:
        return _failure_value(exc.code)
    except (ValueError, TypeError, OverflowError):
        return _failure_value("invalid_observation_arguments")
    return None


def restore_tempo_search(arguments: dict[str, Any], row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Rebuild the exact wrapper of an independently retained search."""
    try:
        query, start, end = _search_scope(arguments)
        limit = arguments["limit"]
        params = search_parameters(query, start, end, limit=limit, max_traces=MAX_SEARCH_TRACES)
    except (KeyError, ValueError, TypeError, OverflowError, TempoFailure):
        return None
    if ((query, start, end) != (row["query"], row["observed_start"], row["observed_end"])
            or row["observed_at"] is not None or row["step_seconds"] is not None
            or row["acquisition_succeeded"] is not True):
        return None
    value = row["value"]
    search_range = {"start": params["start"], "end": params["end"], "rounding": "floor_start_ceil_end"}
    if (not isinstance(value, dict)
            or set(value) != {"status", "data", "source", "warnings", "completeness", "duration_ms", "search_range"}
            or value["status"] != "success" or value["source"] != row["connection_id"].rstrip("/")
            or value["search_range"] != search_range or not isinstance(value["data"], dict)
            or not isinstance(value["data"].get("traces"), list) or not isinstance(value["warnings"], list)
            or type(value["duration_ms"]) not in (int, float) or value["duration_ms"] < 0):
        return None
    warnings = value["warnings"]
    traces = value["data"]["traces"]
    if len(traces) > limit:
        return None
    partial = warnings[:1] == ["tempo_partial_response"]
    expected_warnings = ["tempo_partial_response"] if partial else []
    if start.microsecond or end.microsecond:
        expected_warnings.append("tempo_search_range_rounded_outward_to_seconds")
    if len(traces) == limit:
        expected_raw = "truncated"
        expected_warnings.append("tempo_search_limit_reached_completeness_not_guaranteed")
    else:
        expected_raw = "partial" if partial else "complete" if traces else "no_match"
    if value["completeness"] != expected_raw or warnings != expected_warnings:
        # Redacted or inconsistent range/completeness metadata cannot prove
        # precisely how the original observation was scoped and wrapped.
        return None
    completeness = _completeness(warnings, expected_raw, expected_raw == "no_match")
    duration = value["duration_ms"]
    if (warnings, completeness, duration) != (row["warnings"], row["completeness"], row["query_duration_ms"]):
        return None
    return {"status": "success", "evidence_ids": [str(row["id"])], "data": value, "warnings": warnings,
            "query_duration_ms": duration, "completeness": completeness, "requeried": True}


def tempo_trace_argument_rejection(registry: ToolRegistry, arguments: dict[str, Any]) -> dict[str, Any] | None:
    try:
        validate_arguments(registry, CONVERSATION_TOOLSET, "tempo_read_trace", arguments)
        validate_trace_id(arguments["trace_id"])
    except TempoFailure as exc:
        return _failure_value(exc.code)
    except (KeyError, ValueError, TypeError):
        return _failure_value("invalid_observation_arguments")
    return None


def restore_tempo_trace(arguments: dict[str, Any], row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Restore only a proven trace-by-ID acquisition, never infer missing content."""
    if set(arguments) != {"trace_id"}:
        return None
    trace_id = arguments["trace_id"]
    try:
        validate_trace_id(trace_id)
    except TempoFailure:
        return None
    if (row["target"] != "trace:" + trace_id or row["acquisition_succeeded"] is not True
            or any(row[key] is not None for key in ("query", "observed_start", "observed_end", "observed_at", "step_seconds"))):
        return None
    value = row["value"]
    if (not isinstance(value, dict)
            or set(value) != {"status", "data", "source", "warnings", "completeness", "duration_ms"}
            or value["status"] != "success" or value["source"] != row["connection_id"].rstrip("/")
            or not isinstance(value["data"], dict) or not isinstance(value["data"].get("batches"), list)
            or type(value["duration_ms"]) not in (int, float) or value["duration_ms"] < 0):
        return None
    warnings = value["warnings"]
    if warnings not in ([], ["tempo_partial_response"]):
        return None
    raw = "partial" if warnings else "complete"
    if value["completeness"] != raw:
        return None
    # The original wrapper computed emptiness from the pre-redaction list.
    # The persisted redacted list plus independently stored completeness must
    # still support that classification; masked or ambiguous shapes fail closed.
    completeness = _completeness(warnings, raw, not value["data"]["batches"])
    duration = value["duration_ms"]
    if (warnings, completeness, duration) != (row["warnings"], row["completeness"], row["query_duration_ms"]):
        return None
    return {"status": "success", "evidence_ids": [str(row["id"])], "data": value, "warnings": warnings,
            "query_duration_ms": duration, "completeness": completeness, "requeried": True}


def _completeness(warnings: Any, raw: str, empty: bool) -> str:
    return "partial" if warnings or raw in {"partial", "truncated"} else "empty" if empty else "complete"


async def observe_tempo(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_observe, call, process)


def _timestamp(value: str) -> datetime:
    if len(value) > 64:
        raise TempoFailure("invalid_range")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise TempoFailure("timezone_required")
    return parsed


def _failure_value(code: str) -> dict[str, Any]:
    return {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult(_failure_value(code), 0)


def _observe(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    context, identity = call.context, call.identity
    if context is None or identity is None:
        return _failure("observation_not_allowed")
    connection = context.connections.get("tempo")
    observation = context.capabilities.get("observe_tempo")
    if not isinstance(connection, Mapping) or not isinstance(observation, ObservationAccess):
        return _failure("observation_not_allowed")
    if context.integration_config.get("allow_egress") is not True:
        return _failure("egress_denied")

    arguments = call.arguments
    query = start = end = None
    empty_keys: tuple[str, ...] = ()
    try:
        connection_id = connection["url"]
        options = dict(context.integration_config)
        retry_transport = options.pop("retry_transport", True)
        adapter = TempoAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **options, admit=observation.admit,
        )
        read: Callable[[], dict[str, Any]]
        if call.name == "tempo_search":
            target = "search"
            query, start, end = _search_scope(arguments)
            limit = arguments.get("limit", min(20, adapter.max_traces))
            read = partial(adapter.search, query, start, end, limit=limit)
        elif call.name == "tempo_discover":
            if arguments["operation"] == "tags":
                target, empty_keys, read = "tags", ("tagNames",), adapter.tags
            elif arguments["operation"] == "tag_values" and "tag" in arguments:
                tag = arguments["tag"]
                target, empty_keys = "tag_values:" + tag, ("tagValues", "values")
                read = partial(adapter.tag_values, tag)
            else:
                return _failure("invalid_observation_arguments")
        elif call.name == "tempo_read_trace":
            trace_id = arguments["trace_id"]
            target, empty_keys, read = "trace:" + trace_id, ("batches",), partial(adapter.trace, trace_id)
        else:
            return _failure("observation_not_allowed")
        try:
            raw = read()
        except TempoFailure as exc:
            if not retry_transport or not exc.retryable:
                raise
            # A fresh request still has to clear the Turn's last-use fence.
            raw = read()
    except ObservationDenied:
        return _failure("observation_not_allowed")
    except TempoFailure as exc:
        return _failure(exc.code)
    except (ValueError, OverflowError):
        return _failure("invalid_observation_arguments")

    try:
        safe = normalize_tool_result(raw, process)
    except (ValueError, RecursionError):
        return _failure("sensitive_processing_failed")
    warnings = safe.value["warnings"]
    completeness = raw["completeness"]
    data = raw["data"]
    items = next((data[key] for key in empty_keys if key in data), None)
    empty = completeness == "no_match" or items == []
    evidence_id = uuid4()
    result = {
        "status": "success", "evidence_ids": [str(evidence_id)], "data": safe.value,
        "warnings": warnings, "query_duration_ms": safe.value["duration_ms"],
        "completeness": _completeness(warnings, completeness, empty),
        "requeried": True,
    }
    return observation.finish(identity, ObservationSnapshot(
        evidence_id, "tempo", target, connection_id, query, start, end, result, safe.redaction_count > 0,
        recovery_arguments=arguments if call.name in {"tempo_search", "tempo_read_trace"} else None,
    ), safe.redaction_count)
