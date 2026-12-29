"""Bounded discovery on the configured Prometheus connection of a claimed Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from datetime import datetime
from functools import partial
from typing import Any
from uuid import uuid4

from faultlens.prometheus import PrometheusAdapter, PrometheusFailure, read_with_transport_retry
from faultlens.tool_pipeline import NormalizedToolResult, ToolCall, normalize_tool_result
from faultlens.tools.observation import ObservationAccess, ObservationDenied, ObservationSnapshot


async def discover_prometheus(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_discover, call, process)


def _timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    if len(value) > 64:
        raise ValueError("Invalid discovery timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("Discovery timestamps require a timezone")
    return parsed


def _failure(code: str) -> NormalizedToolResult:
    return NormalizedToolResult({"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}, 0)


def _discover(call: ToolCall, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    context, identity = call.context, call.identity
    if context is None or identity is None:
        return _failure("observation_not_allowed")
    connection = context.connections.get("prometheus")
    observation = context.capabilities.get("observe_prometheus")
    if not isinstance(connection, Mapping) or not isinstance(observation, ObservationAccess):
        return _failure("observation_not_allowed")
    if context.integration_config.get("allow_egress") is not True:
        return _failure("egress_denied")

    args = call.arguments
    try:
        start, end = _timestamp(args.get("start")), _timestamp(args.get("end"))
        if start is not None and end is not None and end < start:
            raise PrometheusFailure("invalid_range")
        connection_id = connection["url"]
        adapter = PrometheusAdapter(
            connection_id, username=connection.get("username"), password=connection.get("password"),
            bearer_token=connection.get("bearer_token"), **context.integration_config, admit=observation.admit,
        )
        operation = args["operation"]
        if operation == "label_names":
            target = "label_names"
            read = adapter.label_names
        elif operation == "label_values" and "label" in args:
            target = "label_values:" + args["label"]
            read = partial(adapter.label_values, args["label"])
        elif operation == "series" and "match" in args:
            target = "series"
            read = partial(adapter.series, args["match"])
        else:
            return _failure("invalid_observation_arguments")
        raw = read_with_transport_retry(partial(read, start=start, end=end))
        data = raw["data"]
        if not isinstance(data, list) or not all(isinstance(item, dict if operation == "series" else str) for item in data):
            return _failure("invalid_response")
    except ObservationDenied:
        return _failure("observation_not_allowed")
    except PrometheusFailure as exc:
        return _failure(exc.code)
    except (ValueError, OverflowError):
        return _failure("invalid_observation_arguments")

    try:
        safe = normalize_tool_result(raw, process)
    except (ValueError, RecursionError):
        return _failure("sensitive_processing_failed")
    warnings = safe.value["warnings"]
    evidence_id = uuid4()
    result = {
        "status": "success", "evidence_ids": [str(evidence_id)], "data": safe.value,
        "warnings": warnings, "query_duration_ms": safe.value["duration_ms"],
        "completeness": "partial" if warnings else "complete" if data else "empty", "requeried": True,
    }
    try:
        observation.save(identity, ObservationSnapshot(
            evidence_id, "prometheus", target, connection_id, None, start, end, result, safe.redaction_count > 0,
        ))
    except ObservationDenied:
        return NormalizedToolResult({"status": "unknown", "error_code": "observation_not_allowed",
                                     "evidence_ids": [], "requeried": True}, safe.redaction_count)
    return NormalizedToolResult(result, safe.redaction_count)
