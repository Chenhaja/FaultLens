from __future__ import annotations

from copy import deepcopy
from collections.abc import Awaitable, Callable
import hashlib
import json
from typing import Any, cast

from faultlens.config import Settings


MODEL_MESSAGE_FIELDS = {"role", "content", "tool_calls", "tool_call_id", "reasoning_content"}


def protocol_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Remove local persistence metadata before sending messages to the model."""
    return [{key: value for key, value in message.items() if key in MODEL_MESSAGE_FIELDS} for message in messages]


REFERENCE_CONTENT = "[Historical tool result; explicit read required.]"
SUMMARY_PREFIX = "Historical context summary, not reasoning or a report."


def identify_context(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Assign stable local identities to newly introduced context records."""
    result = deepcopy(messages)
    occurrences: dict[str, int] = {}
    for message in result:
        if message.get("role") != "system":
            if message.get("id") is not None:
                message["id"] = str(message["id"])
            else:
                encoded = json.dumps(message, sort_keys=True, ensure_ascii=False, default=str).encode()
                digest = hashlib.sha256(encoded).hexdigest()
                occurrence = occurrences.get(digest, 0)
                occurrences[digest] = occurrence + 1
                message["id"] = f"context:{digest}:{occurrence}"
    return result


def summary_message(summary: dict[str, Any]) -> dict[str, Any]:
    """Render a persisted summary as context, never as a report or evidence."""
    return {
        "role": "system",
        "content": SUMMARY_PREFIX + " User statements are not observed evidence; explicitly read original materials when uncertain. "
        + json.dumps(summary, ensure_ascii=False),
    }


def is_summary_message(message: dict[str, Any]) -> bool:
    content = message.get("content")
    return message.get("role") == "system" and isinstance(content, str) and content.startswith(SUMMARY_PREFIX)


def read_summary_message(message: dict[str, Any]) -> dict[str, Any]:
    """Read the legacy checkpoint format used by context compaction."""
    from faultlens.model import ModelFailure

    content = message["content"]
    try:
        summary = json.loads(content[content.index("{"):])
        if not isinstance(summary, dict):
            raise ValueError("summary must be an object")
        return summary
    except ValueError as exc:
        raise ModelFailure("invalid_context_summary") from exc


async def prepare_context(
    messages: list[dict[str, Any]], *, settings: Settings,
    generate: Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any]]],
    saved_summary: dict[str, Any] | None = None,
    tools: list[dict[str, Any]] | None = None,
    anchor_message_id: str | None = None,
    request_local_messages: list[dict[str, Any]] | None = None,
    preserve_historical_tool_results: bool = False,
    render_request: Callable[[list[dict[str, Any]]], list[dict[str, Any]]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Prepare bounded model context while retaining full source records.

    A saved summary replaces only the source prefix it identifies. If a new
    summary fails, the original request can proceed only when it still fits.
    """
    from faultlens.model import ModelFailure

    original = identify_context(messages)
    summary = deepcopy(saved_summary)
    embedded = [item for item in original if is_summary_message(item)]
    if embedded:
        summary = read_summary_message(embedded[-1])
        original = [item for item in original if not is_summary_message(item)]
    if not embedded and summary and summary.get("retired_through_message_id"):
        boundary = next(
            (i for i, item in enumerate(original) if str(item.get("id")) == summary["retired_through_message_id"]),
            None,
        )
        if boundary is not None:
            original = [
                item for index, item in enumerate(original)
                if index > boundary or str(item.get("id")) == anchor_message_id
            ]
    current = ([summary_message(summary)] if summary else []) + original

    def estimate_request_tokens(
        candidate: list[dict[str, Any]], *, summarizing: bool = False,
    ) -> int:
        request_tools = None if summarizing else tools
        # Count the same request view that will be sent. Request-local data is
        # outside the history passed to the summarizer or saved by the caller.
        bounded_candidate = candidate
        if not summarizing and render_request is not None:
            bounded_candidate = render_request(candidate)
        elif request_tools and request_local_messages:
            bounded_candidate = [*candidate[:1], *request_local_messages, *candidate[1:]]
        request = {
            "model": settings.model_name, "messages": protocol_messages(bounded_candidate),
            "tools": request_tools or [], "stream": True,
            "thinking": {"type": settings.thinking}, "max_tokens": settings.max_output_tokens,
        }
        if request_tools:
            request["tool_choice"] = "auto"
        return settings.token_counter.estimate(request) + settings.token_reserve

    def compact_model_view(candidate: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if preserve_historical_tool_results:
            return candidate
        view = list(candidate)
        savings: list[tuple[int, int, str]] = []
        threshold = min(1500, max(1, settings.max_input_tokens // 4))
        for index, item in enumerate(candidate):
            if item.get("role") != "tool":
                continue
            card = _evidence_reference_card(item, candidate)
            if card is None:
                continue
            size = settings.token_counter.estimate_tool_content(item["content"])
            saved = size - settings.token_counter.estimate_tool_content(card)
            if saved <= 0:
                continue
            if size > threshold:
                view[index] = {**item, "content": card}
            else:
                savings.append((saved, index, card))
        for _, index, card in sorted(savings, key=lambda entry: -entry[0]):
            if estimate_request_tokens(view) <= settings.max_input_tokens:
                break
            view[index] = {**view[index], "content": card}
        return view

    current = compact_model_view(current)
    count = estimate_request_tokens(current)
    cut = max(0, len(original) - 6)
    while cut > 0 and original[cut].get("role") == "tool":
        cut -= 1
    if count <= settings.max_input_tokens * 0.8 or not cut:
        if count > settings.max_input_tokens:
            raise ModelFailure("input_token_limit")
        return current, summary

    def summarization_input(prefix: list[dict[str, Any]]) -> list[dict[str, Any]]:
        material: list[dict[str, Any]] = []
        for item in prefix:
            role = item.get("role")
            if role == "assistant" and item.get("tool_calls"):
                questions = [
                    call for call in item["tool_calls"]
                    if isinstance(call, dict) and call.get("function", {}).get("name") == "ask_user"
                ]
                if questions:
                    material.append({"source_message_id": str(item["id"]) if item.get("id") else None,
                                     "source": "assistant_question", "content": questions})
            elif role in {"user", "assistant"}:
                material.append({"source_message_id": str(item["id"]) if item.get("id") else None,
                                 "source": role, "content": item.get("content")})
        request = {"previous_summary": summary, "messages": material}
        return [{
            "role": "user",
            "content": "Summarize historical context, preserving source message IDs, user corrections and what they correct, questions asked and why, uncertainty, observed evidence versus user statements and Agent judgments. Do not give reasoning or a formal report. Prior summary and original messages: "
            + json.dumps(request, ensure_ascii=False, default=str),
        }]

    while cut > 0 and estimate_request_tokens(summarization_input(original[:cut]), summarizing=True) > settings.max_input_tokens:
        cut -= 1
        while cut > 0 and original[cut].get("role") == "tool":
            cut -= 1

    failure: ModelFailure | None = None
    while 0 < cut < len(original):
        retired = original[:cut]
        prompt = summarization_input(retired)
        if estimate_request_tokens(prompt, summarizing=True) > settings.max_input_tokens:
            break
        cards = compact_messages(
            original, anchor_message_id=anchor_message_id, recent_limit=len(original) - cut,
            card_historical_tool_results=not preserve_historical_tool_results,
        )["messages"]
        attempts = 1 if count <= settings.max_input_tokens else 2
        advance_cut = False
        for _ in range(attempts):
            try:
                response = await generate(prompt)
                content = response["choices"][0]["message"]["content"]
                if not isinstance(content, str) or not content.strip():
                    raise ModelFailure("invalid_context_summary")
                sources = list(dict.fromkeys(
                    (summary or {}).get("source_message_ids", [])
                    + [str(item["id"]) for item in retired if item.get("id")]
                ))
                candidate_summary = {
                    "kind": "conversation_context_summary", "content": content,
                    "source_message_ids": sources,
                    "retired_through_message_id": str(retired[-1]["id"]) if retired[-1].get("id") else None,
                }
                candidate = compact_model_view([summary_message(candidate_summary), *cards])
                if estimate_request_tokens(candidate) <= settings.max_input_tokens:
                    return candidate, candidate_summary
                failure = ModelFailure("input_token_limit")
                advance_cut = True
                break
            except ModelFailure as exc:
                if exc.code == "context_cancelled":
                    raise
                failure = exc
        if count <= settings.max_input_tokens:
            return current, summary
        if not advance_cut:
            break
        cut += 1
        while cut < len(original) and original[cut].get("role") == "tool":
            cut += 1
    if count <= settings.max_input_tokens:
        return current, summary
    raise ModelFailure("context_compaction_failed") from failure


READ_CONTEXT_TOOL = {"type": "function", "function": {
    "name": "read_context_message",
    "description": "Explicitly read an original message. User statements are not observed evidence. Bounded pages; continue with next_offset.",
    "parameters": {"type": "object", "properties": {"message_id": {"type": "string"}, "offset": {"type": "integer"}}, "required": ["message_id", "offset"], "additionalProperties": False},
}}


def _evidence_reference_card(message: dict[str, Any], messages: list[dict[str, Any]]) -> str | None:
    call_id = message.get("tool_call_id")
    for previous in reversed(messages):
        if previous.get("role") != "assistant":
            continue
        call = next((item for item in previous.get("tool_calls", []) if isinstance(item, dict) and item.get("id") == call_id), None)
        if call is not None:
            return evidence_reference_card(message, call.get("function", {}).get("name"))
    return None


def evidence_reference_card(message: dict[str, Any], tool_name: str | None) -> str | None:
    """Build the explicit-read view for a retained observation, never for a read page."""
    try:
        result = json.loads(message["content"])
    except (KeyError, TypeError, json.JSONDecodeError):
        return None
    if not isinstance(result, dict) or result.get("status") != "success":
        return None
    evidence_ids = result.get("evidence_ids")
    if not isinstance(evidence_ids, list) or not evidence_ids or not all(isinstance(item, str) for item in evidence_ids):
        return None
    read_tool = next((name + "_read_evidence" for name in ("prometheus", "loki", "tempo") if isinstance(tool_name, str) and tool_name.startswith(name + "_")), None)
    if read_tool is None or tool_name == read_tool or result.get("kind") == "evidence_reference":
        return None
    warnings = result.get("warnings", [])
    return json.dumps({
        "kind": "evidence_reference",
        "tool": tool_name,
        "read_tool": read_tool,
        "status": result.get("status"),
        "completeness": result.get("completeness"),
        "view_partial": True,
        "warnings": warnings if len(json.dumps(warnings)) <= 256 else [],
        "warnings_in_snapshot": bool(warnings),
        "evidence_ids": evidence_ids,
        "requires_explicit_read": True,
        "notice": f"Not fully read; use {read_tool} before content-dependent claims.",
    }, ensure_ascii=False, separators=(",", ":"))


def compact_messages(
    messages: list[dict[str, Any]],
    *,
    anchor_message_id: str | None,
    recent_limit: int,
    max_latest_tool_result_tokens: int | None = None,
    estimate_tool_tokens: Callable[[str], int] | None = None,
    force_latest_tool_call_ids: set[str] | None = None,
    card_historical_tool_results: bool = True,
) -> dict[str, Any]:
    """Retain an anchor and recent messages while reference-carding old tool results.

    The latest contiguous tool-result batch is kept, but oversized evidence-bearing
    results can be replaced in the model view by explicit-read cards.
    """
    if recent_limit < 0:
        raise ValueError("recent_limit must be non-negative")

    copied = deepcopy(messages)
    anchor = next(
        (deepcopy(message) for message in copied if message.get("id") == anchor_message_id),
        None,
    ) if anchor_message_id is not None else None

    recent_start = max(0, len(copied) - recent_limit)
    keep = set(range(recent_start, len(copied)))
    # A completed historical ask_user exchange is represented in the summary;
    # remove its protocol envelope and result together instead of retaining
    # repeated question cards that can dominate a long investigation context.
    retired_ask_user_calls: set[str] = set()
    for index, message in enumerate(copied):
        if index >= recent_start or message.get("role") != "assistant":
            continue
        calls = message.get("tool_calls", [])
        ask_user_calls = [
            call for call in calls
            if isinstance(call, dict)
            and call.get("function", {}).get("name") == "ask_user"
        ]
        completed = [
            (call, next((
                result_index for result_index in range(index + 1, len(copied))
                if copied[result_index].get("role") == "tool"
                and copied[result_index].get("tool_call_id") == call.get("id")
            ), None))
            for call in ask_user_calls
        ]
        if completed and len(completed) == len(calls) and all(
            result_index is not None and result_index < recent_start
            for _, result_index in completed
        ):
            retired_ask_user_calls.update(
                call_id for call, _ in completed
                if isinstance((call_id := call.get("id")), str)
            )
            keep.discard(index)
            for _, result_index in completed:
                keep.discard(result_index)
    keep.update(
        index for index, message in enumerate(copied)
        if message.get("role") == "tool" and message.get("tool_call_id") not in retired_ask_user_calls
    )
    # Keep each tool-call envelope with its result so the compacted request remains
    # a valid chat-completions transcript; old result payloads are still reference-carded.
    for tool_message in copied:
        if tool_message.get("role") != "tool" or tool_message.get("tool_call_id") in retired_ask_user_calls:
            continue
        call_id = tool_message.get("tool_call_id")
        call_index = next((
            index for index in range(len(copied) - 1, -1, -1)
            if copied[index].get("role") == "assistant"
            and any(call.get("id") == call_id for call in copied[index].get("tool_calls", []) if isinstance(call, dict))
        ), None)
        if call_index is not None:
            keep.add(call_index)

    latest_tool_index = next(
        (index for index in range(len(copied) - 1, -1, -1)
         if copied[index].get("role") == "tool" and copied[index].get("tool_call_id") not in retired_ask_user_calls),
        None,
    )
    latest_batch: set[int] = set()
    if latest_tool_index is not None:
        batch_start = latest_tool_index
        while batch_start > 0 and copied[batch_start - 1].get("role") == "tool":
            batch_start -= 1
        latest_batch.update(range(batch_start, latest_tool_index + 1))
        keep.update(latest_batch)

    if anchor_message_id is not None:
        anchor_index = next(
            (index for index, message in enumerate(copied) if message.get("id") == anchor_message_id),
            None,
        )
        if anchor_index is not None:
            keep.add(anchor_index)

    compacted: list[dict[str, Any]] = []
    for index, message in enumerate(copied):
        if index not in keep:
            continue
        if message.get("role") == "tool" and index not in latest_batch and card_historical_tool_results:
            evidence_card = _evidence_reference_card(message, copied)
            if evidence_card is not None:
                card = {key: deepcopy(value) for key, value in message.items() if key in {"id", "tool_call_id"}}
                card.update({"role": "tool", "content": evidence_card})
                compacted.append(card)
            else:
                card = {key: deepcopy(value) for key, value in message.items() if key in {"id", "tool_call_id"}}
                card.update({"role": "tool", "content": REFERENCE_CONTENT})
                compacted.append(card)
        elif message.get("role") == "tool" and (max_latest_tool_result_tokens is not None or force_latest_tool_call_ids) and estimate_tool_tokens is not None:
            card_content = _evidence_reference_card(message, copied)
            if card_content is not None:
                original_tokens = estimate_tool_tokens(message.get("content", ""))
                card_tokens = estimate_tool_tokens(card_content)
                force_card = message.get("tool_call_id") in (force_latest_tool_call_ids or set())
                should_card = force_card or (max_latest_tool_result_tokens is not None and original_tokens > max_latest_tool_result_tokens)
                if card_tokens < original_tokens and should_card:
                    compacted.append({**message, "content": card_content})
                else:
                    compacted.append(message)
            else:
                compacted.append(message)
        else:
            compacted.append(message)

    return {"anchor": anchor, "messages": compacted}
