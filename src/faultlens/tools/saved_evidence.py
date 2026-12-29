"""A local saved-evidence capability; never instantiates a source client."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
import json
from typing import Any
from uuid import UUID

from faultlens.config import Settings
from faultlens.investigations import _bounded_snapshot, _validate_snapshot_range
from faultlens.tool_pipeline import NormalizedToolResult, ToolCall
from faultlens.tools.observation import ObservationDenied


READ_EVIDENCE_TOOLS = {f"{source}_read_evidence": source for source in ("prometheus", "loki", "tempo")}
SavedEvidenceReader = Callable[[UUID, str, str], dict[str, Any] | None]


def unavailable_evidence() -> dict[str, Any]:
    return {"status": "unavailable", "evidence_ids": [], "data": None, "next_cursor": None, "requeried": False}


async def read_evidence(call: ToolCall, *, settings: Settings,
                        process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    return await asyncio.to_thread(_read_evidence, call, settings, process)


def _read_evidence(call: ToolCall, settings: Settings,
                   process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    source = READ_EVIDENCE_TOOLS[call.name]
    context = call.context
    read: SavedEvidenceReader | None = context.capabilities.get("read_saved_evidence") if context else None
    connection_id = context.connections.get(source, {}).get("url") if context else None
    if not callable(read) or not isinstance(connection_id, str) or call.identity is None:
        return NormalizedToolResult(unavailable_evidence(), 0)
    cursor, limit = call.arguments.get("cursor", 0), call.arguments.get("limit", 1200)
    try:
        evidence_id = UUID(call.arguments["evidence_id"])
        _validate_snapshot_range(cursor, limit)
    except (ValueError, TypeError, AttributeError):
        return _invalid_page()
    try:
        row = read(evidence_id, source, connection_id)
    except ObservationDenied:
        row = None
    redactions = 0
    if row is None:
        result = unavailable_evidence()
    else:
        # Apply the current policy to snapshot metadata and content before
        # deriving record paths, cursors or the final token budget.
        row, redactions = process(row)
        try:
            page = _bounded_snapshot(row, cursor, limit, settings)
        except ValueError:
            return _invalid_page()
        result = {"status": "success", "evidence_ids": [str(evidence_id)], "data": page,
                  "next_cursor": page["next_cursor"], "requeried": False}
    if settings.token_counter.estimate_tool_content(json.dumps(result, ensure_ascii=False)) > min(
        limit, 2000, max(1, settings.max_input_tokens // 4),
    ):
        return _invalid_page()
    return NormalizedToolResult(result, redactions)


def _invalid_page() -> NormalizedToolResult:
    return NormalizedToolResult({"status": "failed", "error_code": "invalid_evidence_page",
                                 "evidence_ids": [], "requeried": False}, 0)
