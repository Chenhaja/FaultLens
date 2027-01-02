"""Project a canonical Turn's tool history for a no-tools model request."""
from __future__ import annotations

import json
from typing import Any

from faultlens.prompt import REQUEST_CONTEXT_TYPE, request_context_message, runtime_item


def project_no_tool_request(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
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
    dialogue: list[dict[str, Any]] = []
    for item in messages[envelope_index + 1:]:
        if item["role"] == "tool":
            tool_history.append({key: item[key] for key in ("role", "tool_call_id", "content")})
        elif item["role"] == "assistant" and item.get("tool_calls"):
            tool_history.append({key: item[key] for key in ("role", "content", "tool_calls")})
        elif item["role"] == "assistant":
            dialogue.append({"role": "assistant", "content": item["content"]})
        else:
            dialogue.append(item)

    projected_context = request_context_message([
        *envelope["items"], runtime_item("turn_tool_history", "current_turn", tool_history),
    ])
    return [*messages[:envelope_index], projected_context, *dialogue]
