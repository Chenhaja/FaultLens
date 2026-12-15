from __future__ import annotations

from copy import deepcopy
import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest

from faultlens.context import compact_messages, identify_context, prepare_context, protocol_messages


def test_request_local_authority_counts_toward_limit_without_entering_history() -> None:
    from faultlens.model import ModelFailure

    messages = [{"id": "source", "role": "user", "content": "question"}]
    authority = {"role": "system", "content": "current authority"}
    requests = []
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=150, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda request: requests.append(request) or len(request["messages"]) * 100),
    )

    async def generate(prompt):
        raise AssertionError("An irreducible request must fail before summarization")

    with pytest.raises(ModelFailure, match="input_token_limit"):
        asyncio.run(prepare_context(messages, settings=settings, generate=generate,
                                    tools=[{"type": "function"}], request_local_messages=[authority]))
    assert authority in requests[0]["messages"]
    assert messages == [{"id": "source", "role": "user", "content": "question"}]

    settings.max_input_tokens = 1000
    prepared, summary = asyncio.run(prepare_context(
        messages, settings=settings, generate=generate,
        tools=[{"type": "function"}], request_local_messages=[authority],
    ))
    assert prepared == messages
    assert authority not in prepared
    assert summary is None


def test_oversized_summary_candidate_retires_more_history_before_retry() -> None:
    from faultlens.model import ModelFailure

    messages = [
        {"id": f"m{index}", "role": "user", "content": f"source statement {index}"}
        for index in range(12)
    ]
    original = deepcopy(messages)
    prompts: list[list[dict[str, Any]]] = []
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=800, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda request: _compaction_test_estimate(request)),
    )

    async def summarize(prompt):
        prompts.append(prompt)
        return {"choices": [{"message": {"content": "compact history"}}]}

    prepared, summary = asyncio.run(prepare_context(messages, settings=settings, generate=summarize))

    assert summary is not None
    assert prepared[0]["role"] == "system"
    assert [item["id"] for item in prepared[1:]] == [f"m{index}" for index in range(7, 12)]
    assert summary["retired_through_message_id"] == "m6"
    assert summary["source_message_ids"] == [f"m{index}" for index in range(7)]
    assert _compaction_test_estimate({"messages": prepared, "tools": []}) <= settings.max_input_tokens
    assert len(prompts) == 2
    assert messages == original


def _compaction_test_estimate(request: dict[str, Any]) -> int:
    messages = request["messages"]
    if not request.get("tools") and len(messages) == 1 and messages[0]["role"] == "user":
        return 100
    if messages and messages[0]["role"] == "system" and len(messages) > 6:
        return 900
    if messages and messages[0]["role"] == "system" and messages[0].get("content", "").startswith("Historical context summary"):
        return 500
    return len(messages) * 100


    messages = [
        {"role": "user", "content": "repeat"},
        {"role": "assistant", "content": "same response"},
        {"role": "user", "content": "repeat"},
    ]

    first = identify_context(messages)
    second = identify_context(messages)

    assert first == second
    assert len({message["id"] for message in first}) == len(first)


def test_failed_summary_uses_original_only_when_it_still_fits() -> None:
    messages = [
        {"id": f"m{index}", "role": "user", "content": f"source statement {index}"}
        for index in range(10)
    ]
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=1200, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda request: len(request["messages"]) * 100),
    )
    prompts = []

    async def fail(prompt):
        prompts.append(prompt)
        from faultlens.model import ModelFailure
        raise ModelFailure("model_http_error")

    prepared, summary = asyncio.run(prepare_context(messages, settings=settings, generate=fail))

    assert len(prompts) == 1
    assert prepared == messages
    assert summary is None


def test_failed_summary_refuses_to_drop_originals_when_over_budget() -> None:
    messages = [
        {"id": f"m{index}", "role": "user", "content": f"source statement {index}"}
        for index in range(10)
    ]
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=800, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda request: len(request["messages"]) * 100),
    )
    prompts = []

    async def fail(prompt):
        prompts.append(prompt)
        from faultlens.model import ModelFailure
        raise ModelFailure("model_http_error")

    from faultlens.model import ModelFailure
    with pytest.raises(ModelFailure, match="context_compaction_failed"):
        asyncio.run(prepare_context(messages, settings=settings, generate=fail))
    assert len(prompts) == 2
    assert [message["id"] for message in messages] == [f"m{index}" for index in range(10)]


    messages = [
        {"id": f"m{index}", "role": "user" if index % 2 else "assistant", "content": f"message {index}"}
        for index in range(1, 6)
    ]
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=4000, token_reserve=32,
        token_counter=SimpleNamespace(estimate=lambda request: 100),
    )
    saved = {
        "kind": "conversation_context_summary", "content": "m1 through m3 summary",
        "source_message_ids": ["m1", "m2", "m3"], "retired_through_message_id": "m3",
    }
    calls = []

    async def generate(prompt):
        calls.append(prompt)
        raise AssertionError("A fitting saved summary does not need regeneration")

    prepared, reused = asyncio.run(prepare_context(messages, settings=settings, generate=generate, saved_summary=saved))

    assert [item.get("id") for item in prepared[1:]] == ["m4", "m5"]
    assert "m1 through m3 summary" in prepared[0]["content"]
    assert reused == saved
    assert calls == []
    assert [item["id"] for item in messages] == ["m1", "m2", "m3", "m4", "m5"]


def test_model_protocol_projection_excludes_local_message_ids() -> None:
    messages = [
        {"id": "source-message", "role": "user", "content": "investigate"},
        {"id": "call-message", "role": "assistant", "content": None, "tool_calls": [{"id": "logical-call"}]},
    ]

    assert protocol_messages(messages) == [
        {"role": "user", "content": "investigate"},
        {"role": "assistant", "content": None, "tool_calls": [{"id": "logical-call"}]},
    ]
    assert messages[0]["id"] == "source-message"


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


def test_compaction_leaves_corrected_persisted_messages_unchanged() -> None:
    messages = [
        {"id": "m1", "role": "user", "content": "The service is slow; release 1.2 deployed."},
        {"id": "m2", "role": "assistant", "content": "I will keep that context."},
        {"id": "m3", "role": "user", "content": "Correction to m1: release 1.3 deployed."},
        {"id": "m4", "role": "assistant", "content": "Understood."},
        {"id": "m5", "role": "user", "content": "Please investigate now."},
    ]
    original = deepcopy(messages)

    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=2)

    assert [item["id"] for item in compacted["messages"]] == ["m4", "m5"]
    assert messages == original


def test_completed_historical_ask_user_exchanges_are_removed_as_valid_pairs() -> None:
    messages = []
    for index in range(6):
        call_id = f"ask-{index}"
        messages.extend([
            {"id": f"question-{index}", "role": "assistant", "content": None, "tool_calls": [{"id": call_id, "type": "function", "function": {"name": "ask_user", "arguments": '{"question":"scope?"}'}}]},
            {"id": f"result-{index}", "role": "tool", "tool_call_id": call_id, "content": "question card"},
            {"id": f"answer-{index}", "role": "user", "content": f"Correction {index}: answer"},
        ])
    messages.extend([
        {"id": "latest-call", "role": "assistant", "content": None, "tool_calls": [{"id": "latest", "type": "function", "function": {"name": "observe", "arguments": "{}"}}]},
        {"id": "latest-result", "role": "tool", "tool_call_id": "latest", "content": "latest observation"},
    ])

    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=2)["messages"]

    assert not any(item.get("tool_call_id", "").startswith("ask-") for item in compacted)
    assert not any(call.get("id", "").startswith("ask-") for item in compacted for call in item.get("tool_calls", []))
    assert compacted[-2:] == messages[-2:]


def test_latest_tool_batch_and_explicit_read_cards_survive_compaction() -> None:
    messages = [
        {"id": "old-call", "role": "assistant", "tool_calls": [{"id": "old"}]},
        {"id": "old-result", "role": "tool", "tool_call_id": "old", "content": "large evidence"},
        {"id": "new-call", "role": "assistant", "tool_calls": [{"id": "new"}]},
        {"id": "new-result", "role": "tool", "tool_call_id": "new", "content": "latest result"},
    ]

    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=1)["messages"]

    assert next(item for item in compacted if item.get("id") == "old-result")["content"].startswith("[Historical")
    assert next(item for item in compacted if item.get("id") == "new-result")["content"] == "latest result"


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
        "id": "old", "role": "tool", "tool_call_id": "call-1",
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
