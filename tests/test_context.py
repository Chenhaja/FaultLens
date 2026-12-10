from __future__ import annotations

from copy import deepcopy

from faultlens.context import compact_messages


def test_investigation_batch_compacts_before_next_model_request(monkeypatch) -> None:
    """Exercise the worker's post-tool-batch boundary without replacing its DB harness."""
    from faultlens import worker

    events: list[str] = []
    original = worker.compact_messages

    def audited(messages, *, anchor_message_id, recent_limit):
        events.append("compact")
        assert messages[-1]["role"] == "tool"
        return original(messages, anchor_message_id=anchor_message_id, recent_limit=recent_limit)

    monkeypatch.setattr(worker, "compact_messages", audited)
    messages = [
        {"id": "source", "role": "user", "content": "investigate"},
        {"role": "assistant", "content": None, "tool_calls": [{"id": "call-1"}]},
        {"role": "tool", "tool_call_id": "call-1", "content": "latest result"},
    ]

    prepared = worker._compact_investigation_messages(
        messages, anchor_message_id="source", recent_limit=1,
    )
    events.append("next-model-request")

    assert events.index("compact") < events.index("next-model-request")
    assert prepared[0]["content"] == "investigate"
    assert prepared[-1]["content"] == "latest result"


def test_anchor_outside_recent_window_is_retained() -> None:
    messages = [
        {"id": "anchor", "role": "user", "content": "investigate this"},
        {"id": "middle", "role": "assistant", "content": "working"},
        {"id": "latest", "role": "user", "content": "status?"},
    ]

    compacted = compact_messages(messages, anchor_message_id="anchor", recent_limit=1)

    assert compacted["anchor"] == messages[0]
    assert [message["id"] for message in compacted["messages"]] == ["anchor", "latest"]


def test_latest_tool_batch_is_retained() -> None:
    messages = [
        {"id": "old-tool", "role": "tool", "tool_call_id": "call-old", "content": "old"},
        {"id": "latest-tool", "role": "tool", "tool_call_id": "call-new", "content": "new"},
        {"id": "tail", "role": "assistant", "content": "done"},
    ]

    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=1)

    assert compacted["messages"][-2:] == messages[-2:]


def test_old_tool_payload_becomes_explicit_read_reference_card() -> None:
    messages = [
        {"id": "old", "role": "tool", "tool_call_id": "call-1", "content": "large payload"},
        {"id": "intervening", "role": "assistant", "content": "next batch"},
        {"id": "latest-tool", "role": "tool", "tool_call_id": "call-2", "content": "latest payload"},
        {"id": "recent", "role": "user", "content": "continue"},
    ]

    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=1)

    assert compacted["messages"][0] == {
        "id": "old",
        "role": "tool",
        "tool_call_id": "call-1",
        "content": "[Historical tool result; explicit read required.]",
    }


def test_compaction_does_not_mutate_source_messages() -> None:
    messages = [
        {"id": "old", "role": "tool", "tool_call_id": "call-1", "content": {"payload": [1, 2]}},
        {"id": "recent", "role": "user", "content": "continue"},
    ]
    original = deepcopy(messages)

    compact_messages(messages, anchor_message_id=None, recent_limit=1)

    assert messages == original
