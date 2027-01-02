"""Project a canonical Turn's tool history for a no-tools model request."""
from __future__ import annotations

import json
from typing import Any

from faultlens.prompt import REQUEST_CONTEXT_TYPE, request_context_message, runtime_item


def project_no_tool_request(messages: list[dict[str, Any]], *, distinguish_history: bool = False) -> list[dict[str, Any]]:
    """Keep observations as request data when the provider disallows native tool history.

    Call only after the canonical request renderer, whose first non-system
    message is a trusted service envelope. This does not change the durable
    transcript; the final projected payload still goes through normal limits.
    """
    if not any(item.get("role") == "tool" or item.get("tool_calls") for item in messages):
        return messages

    envelope_index = next(index for index, item in enumerate(messages) if item["role"] != "system")
    envelope = json.loads(messages[envelope_index]["content"])
    if envelope.get("type") != REQUEST_CONTEXT_TYPE or envelope.get("version") != 1:
        raise ValueError("a rendered conversation request is required")

    tool_history: list[dict[str, Any]] = []
    historical: dict[int, list[dict[str, Any]]] = {}
    target = tool_history
    dialogue: list[dict[str, Any]] = []
    for item in messages[envelope_index + 1:]:
        if item["role"] == "tool":
            target.append({key: item[key] for key in ("role", "tool_call_id", "content")})
        elif item["role"] == "assistant" and item.get("tool_calls"):
            turn_seq = item.get("historical_turn_seq") if distinguish_history else None
            target = historical.setdefault(turn_seq, []) if type(turn_seq) is int else tool_history
            target.append({key: item[key] for key in ("role", "content", "tool_calls")})
        elif item["role"] == "assistant":
            dialogue.append({"role": "assistant", "content": item["content"]})
        else:
            dialogue.append(item)

    items = list(envelope["items"])
    if tool_history:
        items.append(runtime_item("turn_tool_history", "current_turn", tool_history))
    if historical:
        items.append(runtime_item("historical_turn_tool_history", "earlier_turns", [
            {"turn_seq": seq, "messages": batch} for seq, batch in historical.items()
        ]))
    projected_context = request_context_message(items)
    return [*messages[:envelope_index], projected_context, *dialogue]
