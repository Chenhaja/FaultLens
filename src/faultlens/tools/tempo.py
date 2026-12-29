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
from faultlens.tempo import TempoAdapter, TempoFailure
from faultlens.tool_pipeline import AgentToolContext, NormalizedToolResult, ToolCall, normalize_tool_result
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

    def context(self, observation: ObservationAccess) -> AgentToolContext:
        return AgentToolContext({"tempo": dict(self.connection)}, dict(self.options), {"observe_tempo": observation})


async def observe_tempo(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_observe, call, process)


def _timestamp(value: str) -> datetime:
    if len(value) > 64:
        raise TempoFailure("invalid_range")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise TempoFailure("timezone_required")
    return parsed


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult({"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}, 0)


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
        adapter = TempoAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **context.integration_config, admit=observation.admit,
        )
        read: Callable[[], dict[str, Any]]
        if call.name == "tempo_search":
            target = "search"
            start, end = _timestamp(arguments["start"]), _timestamp(arguments["end"])
            query = arguments["query"]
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
            if not exc.retryable:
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
        "completeness": "partial" if warnings or completeness in {"partial", "truncated"} else
                        "empty" if empty else "complete",
        "requeried": True,
    }
    try:
        observation.save(identity, ObservationSnapshot(
            evidence_id, "tempo", target, connection_id, query, start, end, result, safe.redaction_count > 0,
        ))
    except ObservationDenied:
        return NormalizedToolResult({"status": "unknown", "error_code": "observation_not_allowed",
                                     "evidence_ids": [], "requeried": True}, safe.redaction_count)
    return NormalizedToolResult(result, safe.redaction_count)
