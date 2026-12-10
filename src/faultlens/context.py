from __future__ import annotations

from copy import deepcopy
from typing import Any


REFERENCE_CONTENT = "[Historical tool result; explicit read required.]"


def compact_messages(
    messages: list[dict[str, Any]],
    *,
    anchor_message_id: str | None,
    recent_limit: int,
) -> dict[str, Any]:
    """Retain an anchor and recent messages while reference-carding old tool results.

    The latest contiguous tool-result batch is always retained, even when it falls
    just outside the recent-message window. The input list and its nested values
    are never modified.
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
    keep.update(index for index, message in enumerate(copied) if message.get("role") == "tool")
    # Keep each tool-call envelope with its result so the compacted request remains
    # a valid chat-completions transcript; old result payloads are still reference-carded.
    for tool_message in copied:
        if tool_message.get("role") != "tool":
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
        (index for index in range(len(copied) - 1, -1, -1) if copied[index].get("role") == "tool"),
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
        if message.get("role") == "tool" and index not in latest_batch:
            card = {key: deepcopy(value) for key, value in message.items() if key in {"id", "tool_call_id"}}
            card.update({"role": "tool", "content": REFERENCE_CONTENT})
            compacted.append(card)
        else:
            compacted.append(message)

    return {"anchor": anchor, "messages": compacted}
