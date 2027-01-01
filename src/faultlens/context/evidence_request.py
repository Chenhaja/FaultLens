"""Model-request projection of retained references and live-only observations."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import json
from typing import Any
from uuid import UUID

from faultlens.config import Settings
from faultlens.context.manager import evidence_reference_card
from faultlens.context.report_request import project_no_tool_request
from faultlens.context.request import fit_optional_service_mappings, fits_request
from faultlens.prompt import REQUEST_CONTEXT_TYPE, request_context_message
from faultlens.tool_pipeline import TemporaryToolResult, encode_tool_result


EvidenceRef = tuple[UUID, str]
_TEMPORARY_GUIDANCE = {
    "role": "system",
    "content": "Use temporary observations only as non-retrievable clues for this Turn. Do not quote their "
               "payload, cite them as retained evidence, or claim they can be reloaded. State that limitation "
               "if a conclusion relies on them.",
}


@dataclass(slots=True)
class TemporaryEvidence:
    """One request overlay for a live Turn; only metadata is in the transcript."""

    # Key by exact message identity, not by provider IDs that may repeat across
    # model rounds or older checkpoint history. Keep references until projected.
    _pending: dict[int, tuple[dict[str, Any], TemporaryToolResult]] = field(default_factory=dict, repr=False)

    def stage(self, message: dict[str, Any], result: TemporaryToolResult) -> None:
        self._pending[id(message)] = (message, result)

    def take(self, admit: Callable[[], None]) -> dict[int, tuple[dict[str, Any], TemporaryToolResult]]:
        """Consume the batch at admission; denied material is never projected."""
        pending, self._pending = self._pending, {}
        if pending:
            admit()
        return pending


def project_evidence_request(
    settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
    pending: Mapping[int, tuple[dict[str, Any], TemporaryToolResult]],
) -> list[dict[str, Any]]:
    """Fit authorized observations and the one-shot live overlay for this request only."""
    def render(view: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if tools == []:
            view = project_no_tool_request(view)
        return fit_optional_service_mappings(settings, view, tools)

    base = messages
    request = render(base)
    cards = _retained_observation_cards(base)
    if cards and not fits_request(settings, request, tools or []):
        base = list(base)
        for _, index, card in cards:
            base[index] = {**base[index], "content": card}
            request = render(base)
            if fits_request(settings, request, tools or []):
                break
    if not pending:
        return request
    index = next((i for i, message in enumerate(base) if message["role"] != "system"), len(base))
    projected = [*base[:index], _TEMPORARY_GUIDANCE, *base[index:]]
    for i, message in enumerate(projected):
        if (entry := pending.get(id(message))) is None:
            continue
        _, result = entry
        projected[i] = {**message, "content": encode_tool_result({**result.metadata, "data": result.data})}
        candidate = render(projected)
        if fits_request(settings, candidate, tools or []):
            request = candidate
        else:
            projected[i] = message
    return request


def _retained_observation_cards(messages: list[dict[str, Any]]) -> list[tuple[int, int, str]]:
    calls: dict[str, str] = {}
    cards: list[tuple[int, int, str]] = []
    for index, message in enumerate(messages):
        if message.get("role") == "assistant":
            calls = {call["id"]: call["function"]["name"] for call in message.get("tool_calls") or []}
        elif message.get("role") == "tool":
            card = evidence_reference_card(message, calls.get(message["tool_call_id"]))
            if card is not None and (savings := len(message["content"]) - len(card)) > 0:
                cards.append((savings, index, card))
    cards.sort(key=lambda item: -item[0])
    return cards


def evidence_id(value: Any) -> UUID | None:
    try:
        return UUID(value) if isinstance(value, str) else None
    except ValueError:
        return None


def unavailable_evidence() -> dict[str, Any]:
    return {"status": "unavailable", "evidence_ids": [], "data": None, "next_cursor": None, "requeried": False}


def project_available_evidence(
    messages: list[dict[str, Any]], sources_by_tool: Mapping[str, str],
    available: Callable[[set[EvidenceRef]], set[EvidenceRef]], *, rendered: bool,
) -> list[dict[str, Any]]:
    """Check request data without retaining another copy or changing protocol history."""
    calls: dict[str, str | None] = {}
    results: dict[int, set[EvidenceRef] | None] = {}
    links: dict[int, list[tuple[dict[str, Any], list[tuple[dict[str, Any], EvidenceRef | None]]]]] = {}
    refs: set[EvidenceRef] = set()
    envelope_index = (next((i for i, msg in enumerate(messages) if msg.get("role") != "system"), None)
                      if rendered else None)
    for index, message in enumerate(messages):
        content = message.get("content")
        if message.get("role") == "assistant":
            calls = {call["id"]: sources_by_tool.get(call["function"]["name"])
                     for call in message.get("tool_calls") or []}
        elif message.get("role") == "tool":
            call_id = message.get("tool_call_id")
            source = calls.get(call_id) if isinstance(call_id, str) else None
            if source is None:
                continue
            if not isinstance(content, str):
                results[index] = None
                continue
            result = json.loads(content)
            if not isinstance(result, dict) or result.get("status") != "success":
                continue
            ids = result.get("evidence_ids")
            if not isinstance(ids, list) or not ids or any(evidence_id(value) is None for value in ids):
                results[index] = None
                continue
            current = {(identifier, source) for value in ids if (identifier := evidence_id(value)) is not None}
            results[index] = current
            refs.update(current)
        elif (index == envelope_index and message.get("role") == "user" and isinstance(content, str)
              and content.startswith('{"type":"' + REQUEST_CONTEXT_TYPE + '","version":1,"items":[')):
            envelope = json.loads(content)
            entries = []
            for item in envelope["items"]:
                rows = []
                if item.get("kind") == "running_investigation":
                    for row in item["data"]["evidence"]:
                        identifier = evidence_id(row.get("evidence_id"))
                        source = row.get("source")
                        ref = (identifier, source) if identifier is not None and isinstance(source, str) else None
                        if ref is not None:
                            refs.add(ref)
                        rows.append((row, ref))
                entries.append((item, rows))
            links[index] = entries

    live = available(refs) if refs else set()
    projected = list(messages)
    for index, needed in results.items():
        if needed is None or not needed <= live:
            projected[index] = {**messages[index], "content": encode_tool_result(unavailable_evidence())}
    for index, entries in links.items():
        changed = False
        items = []
        for item, rows in entries:
            if rows and (retained := [row for row, ref in rows if ref in live]) != [row for row, _ in rows]:
                changed = True
                item = {**item, "data": {**item["data"], "evidence": retained}}
            items.append(item)
        if changed:
            projected[index] = request_context_message(items)
    return projected
