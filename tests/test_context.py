from __future__ import annotations

from copy import deepcopy
import asyncio
import json
import os
from types import SimpleNamespace
from typing import Any

import pytest

from faultlens.context import compact_messages, identify_context, prepare_context, protocol_messages


@pytest.mark.parametrize("rewrite_content_key", [False, True])
def test_replayed_assistant_prose_only_comes_from_policy_output(rewrite_content_key: bool) -> None:
    from faultlens.context.turn_trajectory import scrub_replayed_history
    from faultlens.safety import SensitivePolicy

    settings = SimpleNamespace(dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(),
                               sensitive_fields=(), sensitive_patterns=("^content$",) if rewrite_content_key else ())
    messages = [
        {"role": "assistant", "content": "Reading the supplied context.", "historical_tool": True,
         "historical_turn_seq": 1, "id": "trajectory:1:0", "tool_calls": [{
             "id": "history-1-1", "type": "function", "function": {"name": "read_context_message", "arguments": "{}"},
         }]},
        {"role": "tool", "tool_call_id": "history-1-1", "content": '{"status":"unavailable"}', "historical_tool": True},
    ]
    view, _ = scrub_replayed_history(messages, SensitivePolicy(settings))
    assistant, result = view
    assert assistant["content"] == (None if rewrite_content_key else "Reading the supplied context.")
    assert assistant["historical_turn_seq"] == 1
    assert assistant["tool_calls"][0]["id"] == result["tool_call_id"]


@pytest.mark.parametrize("body,receipt", [
    pytest.param("[此工具调用的输出已被移除，以便适应上下文窗口。如果仍然需要该输出，请重新调用此工具。]", False, id="placeholder"),
    pytest.param('{ "status": "unavailable", "call_id": "history-1-1" }', False, id="nonreceipt-json"),
    pytest.param('{"status":"question","question_id":"scope","call_id":"history-1-1"}', True, id="question-receipt"),
])
def test_rekeying_historical_clarification_preserves_pairing_and_nonreceipt_body(body, receipt) -> None:
    from faultlens.context.turn_trajectory import disambiguate_replay

    def batch(name, content, historical):
        call = {"id": "history-1-1", "type": "function", "function": {"name": name, "arguments": "{}"}}
        return [
            {"role": "assistant", "content": None, "tool_calls": [call], "historical_tool": historical},
            {"role": "tool", "tool_call_id": call["id"], "content": content, "historical_tool": historical},
        ]

    messages = [*batch("ask_user", body, True), *batch("lookup", '{"status":"success"}', False)]
    original = deepcopy(messages)
    old_call, old_result, current_call, current_result = protocol_messages(disambiguate_replay(messages))
    old_id = old_call["tool_calls"][0]["id"]
    assert old_id == old_result["tool_call_id"] != current_result["tool_call_id"]
    assert current_call["tool_calls"][0]["id"] == current_result["tool_call_id"] == "history-1-1"
    if receipt:
        assert json.loads(old_result["content"]) == {"status": "question", "question_id": "scope", "call_id": old_id}
    else:
        assert old_result["content"] == body
    assert messages == original


def test_compacting_old_clarification_does_not_leave_an_orphan_tool_result() -> None:
    call = {"id": "history-1-1", "type": "function", "function": {
        "name": "ask_user", "arguments": '{"question":"[Delivered as the assistant message.]"}',
    }}
    current = {"role": "user", "content": "Current question"}
    messages = [
        {"role": "user", "content": "Initial inquiry"},
        {"role": "assistant", "content": None, "tool_calls": [call], "historical_tool": True},
        {"role": "tool", "content": '{"status":"question"}', "tool_call_id": call["id"], "historical_tool": True},
        {"role": "assistant", "content": "Which region?"}, current,
    ]
    compacted = compact_messages(messages, anchor_message_id=None, recent_limit=2,
                                 card_historical_tool_results=False)["messages"]
    assert compacted == messages[-2:]


@pytest.mark.parametrize("investigate", [False, True], ids=["direct-answer", "early-report"])
def test_production_turn_request_guides_reports_without_requiring_one_for_direct_answers(investigate: bool) -> None:
    from faultlens.context.request import ConversationContextPreparerAdapter
    from faultlens.model import build_request_payload
    from faultlens.persistence.contracts.conversation_repository import ConversationHistory
    from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop
    from faultlens.safety import SensitivePolicy
    from faultlens.tokens import load_tokenizer

    tokenizer_path = os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH")
    if not tokenizer_path:
        pytest.skip("set FAULTLENS_TEST_TOKENIZER_PATH to run the configured tokenizer check")
    settings = SimpleNamespace(
        dsn="postgresql://localhost/test", auth_password="", model_key="", sensitive_fields=(),
        sensitive_patterns=(), sensitive_secrets=(), model_name="deepseek-flash", thinking="disabled",
        max_output_tokens=128, max_input_tokens=4096, token_reserve=32,
        token_counter=load_tokenizer(tokenizer_path),
    )
    tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
    preparer = ConversationContextPreparerAdapter(settings, SensitivePolicy(settings), lambda: tools)
    question = "Why is checkout slow?" if investigate else "What is latency?"
    history = ConversationHistory([{"role": "user", "content": question}], None, [])
    requests = []
    tool_calls = []
    answer = "Checkout latency rose; the cause is unknown." if investigate else "Latency is elapsed time."

    async def summarize(_):
        pytest.fail("The short conversation should not need summarization")

    async def model(messages, request_tools):
        payload = build_request_payload(settings, messages, request_tools)
        requests.append(payload)
        assert settings.token_counter.estimate(payload) + settings.token_reserve <= settings.max_input_tokens
        if investigate and len(requests) == 1:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": "I'll check checkout latency.", "tool_calls": [{
                    "id": "lookup-1", "type": "function", "function": {"name": "lookup", "arguments": "{}"},
                }],
            }}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": answer}}]}

    async def execute(call):
        tool_calls.append(call["name"])
        return {"status": "success", "observation": "checkout latency rose"}

    async def run():
        prepared = await preparer.prepare(history, summarize)
        return await react_loop(AgentRunInput(prepared.messages, model, tools=prepared.tools, execute_tool=execute))

    result = asyncio.run(run())

    assert tool_calls == (["lookup"] if investigate else [])
    assert len(requests) == result.model_turn == (2 if investigate else 1)
    assert result.status is (AgentRunStatus.REPORT if investigate else AgentRunStatus.NONE)
    assert result.report == answer
    assert all(payload["tools"] == tools and payload["max_tokens"] == 128 for payload in requests)
    system_layers = [message["content"] for message in requests[-1]["messages"] if message["role"] == "system"]
    assert len(system_layers) == 1  # No investigation mode or final-round override.
    core = " ".join(system_layers[0].split())
    assert "Answer a straightforward question directly." in core
    if investigate:
        assert requests[-1]["messages"][-1]["role"] == "tool"
        for topic in ("scope and impact", "evidence and conclusions", "uncertainties and gaps", "risks", "next steps"):
            assert topic in core
        assert "after investigation tool work" in core.lower()
        assert "formal report tool is available" in core


def test_service_mappings_yield_budget_to_current_tool_results() -> None:
    from faultlens.context.request import fit_optional_service_mappings
    from faultlens.prompt import request_context_message, runtime_item

    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_context=4096, max_input_tokens=100, token_reserve=10,
        token_counter=SimpleNamespace(estimate=lambda payload: 95 if any(
            "verified_service_mappings" in message["content"] for message in payload["messages"]
        ) else 70),
    )
    reference = runtime_item("referenced_reports", "explicit_reference", ["Historical report"])
    mapping = runtime_item("verified_service_mappings", "service_mapping_history", [{"service": "checkout"}])
    current_observation = {"role": "tool", "tool_call_id": "current", "content": "Fresh material"}
    messages = [
        {"role": "system", "content": "Write a report."},
        request_context_message([reference, mapping]),
        {"role": "user", "content": "What changed?"},
        current_observation,
    ]
    original = deepcopy(messages)

    projected = fit_optional_service_mappings(settings, messages, [])

    assert projected[0] == messages[0]
    assert projected[1] == request_context_message([reference])
    assert projected[2:] == [messages[2], current_observation]
    assert messages == original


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


def test_identical_context_messages_receive_distinct_stable_ids() -> None:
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


def test_saved_summary_retires_only_its_source_prefix() -> None:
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


@pytest.mark.parametrize("summary_result", ["failed", "too-large", "cancelled"])
def test_native_compaction_does_not_repeat_the_same_summary_input_within_one_turn(summary_result) -> None:
    from faultlens.context.session_compaction import SessionCompaction
    from faultlens.model import ModelFailure

    tools = [{"type": "function"}]
    history = [
        {"role": "user", "content": "Old input " * 14, "context_position": (1, -2), "context_old": True},
        {"role": "assistant", "content": "Old answer " * 14, "context_position": (1, -1), "context_old": True},
        {"role": "user", "content": "Current input " * 8, "context_position": (2, -2), "context_current": True},
    ]
    completed_batch = [
        {"role": "assistant", "content": "Checking", "tool_calls": [{"id": "new"}]},
        {"role": "tool", "tool_call_id": "new", "content": '{"status":"success"}'},
    ]
    prompts = []

    def check(messages, advertised_tools):
        if advertised_tools and sum(len(item["content"]) for item in messages) > 400:
            raise ModelFailure("input_token_limit")

    def render(messages, summary):
        return [{"role": "system", "content": summary.content}, *messages] if summary else messages

    async def summarize(prompt):
        prompts.append(prompt)
        if summary_result == "failed":
            raise ModelFailure("model_http_error")
        if summary_result == "cancelled":
            raise ModelFailure("context_cancelled")
        return {"choices": [{"message": {"content": "Unusable summary " * 40}}]}

    async def request(compaction, messages):
        return await compaction.prepare_request(messages, tools, check=check, render_summary=render,
                                                summarize=summarize, tool_tokens=len)

    async def run():
        turn = SessionCompaction()
        if summary_result == "cancelled":
            with pytest.raises(ModelFailure, match="^context_cancelled$"):
                await request(turn, history)
            assert len(prompts) == 1
            return
        first = await request(turn, history)
        assert history[-1] in first
        second = await request(turn, [*history, *completed_batch])
        assert second[-2:] == completed_batch
        assert len(prompts) == 1

        corrected = [{**history[0], "content": "Corrected old input " * 10}, *history[1:]]
        await request(turn, corrected)
        assert len(prompts) == 2 and prompts[0] != prompts[1]
        assert "Corrected old input" in prompts[1][0]["content"]

        await request(SessionCompaction(), history)
        assert len(prompts) == 3 and prompts[0] == prompts[2]

    asyncio.run(run())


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


def test_compaction_preserves_anchor_and_latest_complete_tool_batch() -> None:
    messages = [
        {"id": "source", "role": "user", "content": "investigate"},
        {"role": "assistant", "content": None, "tool_calls": [{"id": "call-1"}]},
        {"role": "tool", "tool_call_id": "call-1", "content": "latest result"},
    ]

    prepared = compact_messages(messages, anchor_message_id="source", recent_limit=1)["messages"]

    assert prepared[0]["content"] == "investigate"
    assert prepared[-2]["tool_calls"] == [{"id": "call-1"}]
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


def test_oversized_latest_observation_result_is_carded_without_mutating_source() -> None:
    tool_result = {
        "status": "success", "evidence_ids": ["evidence-1"], "completeness": "complete",
        "data": {"data": [{"__name__": f"metric_{index}", "labels": {"job": "api"}} for index in range(30)]},
    }
    messages = [
        {"id": "anchor", "role": "user", "content": "Investigate service health."},
        {"id": "tool-call", "role": "assistant", "content": None, "tool_calls": [{"id": "call-1", "type": "function", "function": {"name": "prometheus_discover", "arguments": "{}"}}]},
        {"id": "tool-result", "role": "tool", "tool_call_id": "call-1", "content": json.dumps(tool_result)},
    ]
    original = deepcopy(messages)

    compacted = compact_messages(
        messages, anchor_message_id="anchor", recent_limit=1,
        max_latest_tool_result_tokens=30,
        estimate_tool_tokens=lambda content: len(content),
    )
    result = next(item for item in compacted["messages"] if item.get("role") == "tool")
    card = json.loads(result["content"])

    assert result["tool_call_id"] == "call-1"
    assert card["evidence_ids"] == ["evidence-1"]
    assert card["read_tool"] == "prometheus_read_evidence"
    assert card["completeness"] == "complete"
    assert card["requires_explicit_read"] is True
    assert "Not fully read" in card["notice"]
    assert messages == original


def test_latest_tool_result_below_card_threshold_remains_available() -> None:
    messages = [
        {"role": "assistant", "content": None, "tool_calls": [{"id": "call-1", "type": "function", "function": {"name": "prometheus_query", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "call-1", "content": json.dumps({"status": "success", "evidence_ids": ["e-1"], "data": [1]})},
    ]
    compacted = compact_messages(
        messages, anchor_message_id=None, recent_limit=1,
        max_latest_tool_result_tokens=1000,
        estimate_tool_tokens=lambda content: len(content),
    )
    assert compacted["messages"][-1]["content"] == messages[-1]["content"]


def test_anchor_outside_recent_window_is_retained() -> None:
    messages = [
        {"id": "anchor", "role": "user", "content": "investigate this"},
        {"id": "middle", "role": "assistant", "content": "working"},
        {"id": "latest", "role": "user", "content": "status?"},
    ]

    compacted = compact_messages(messages, anchor_message_id="anchor", recent_limit=1)

    assert compacted["anchor"] == messages[0]
    assert [message["id"] for message in compacted["messages"]] == ["anchor", "latest"]


def test_prepare_context_cards_large_latest_result_before_failing_input_limit() -> None:
    tool_result = {"status": "success", "evidence_ids": ["evidence-1"], "completeness": "complete", "data": [{"series": index, "labels": {"job": "api"}} for index in range(50)]}
    messages = [
        {"id": "anchor", "role": "user", "content": "Investigate."},
        {"id": "call", "role": "assistant", "content": None, "tool_calls": [{"id": "call-1", "type": "function", "function": {"name": "prometheus_discover", "arguments": "{}"}}]},
        {"id": "result", "role": "tool", "tool_call_id": "call-1", "content": json.dumps(tool_result)},
    ]
    original = deepcopy(messages)
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=1200, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda request: len(json.dumps(request)), estimate_tool_content=len),
    )

    async def no_summary(prompt):
        raise AssertionError("A carded latest result should fit without historical summarization")

    prepared, summary = asyncio.run(prepare_context(messages, settings=settings, generate=no_summary, tools=[]))

    card = json.loads(prepared[-1]["content"])
    assert card["evidence_ids"] == ["evidence-1"]
    assert card["requires_explicit_read"] is True
    assert summary is None
    assert messages == original


def test_prepare_context_cards_latest_batch_until_complete_request_fits() -> None:
    calls = [{"id": str(i), "type": "function", "function": {"name": "prometheus_discover", "arguments": "{}"}} for i in range(6)]
    messages = [{"id": "anchor", "role": "user", "content": "Investigate"},
                {"role": "assistant", "content": None, "tool_calls": calls}]
    for call in calls:
        messages.append({"role": "tool", "tool_call_id": call["id"], "content": json.dumps({
            "status": "success", "evidence_ids": [call["id"]], "data": "x" * 850})})
    original = deepcopy(messages)
    settings = SimpleNamespace(model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=6000, token_reserve=32, token_counter=SimpleNamespace(
            estimate=lambda request: len(json.dumps(request)), estimate_tool_content=len))

    async def summarize(prompt):
        return {"choices": [{"message": {"content": "Investigate"}}]}

    prepared, _ = asyncio.run(prepare_context(messages, settings=settings, generate=summarize, anchor_message_id="anchor"))
    results = [m for m in prepared if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in results] == [str(i) for i in range(6)]
    assert [json.loads(m["content"])["evidence_ids"] for m in results] == [[str(i)] for i in range(6)]
    assert any(json.loads(m["content"]).get("kind") == "evidence_reference" for m in results)
    assert len(json.dumps(protocol_messages(prepared))) < 6000
    assert messages == original


def test_evidence_snapshot_reader_returns_structured_bounded_pages() -> None:
    from faultlens.investigations import _bounded_snapshot

    value = {
        "id": "evidence-1", "source": "prometheus", "target": "series",
        "completeness": "complete", "warnings": [],
        "value": {"data": {"data": [{"__name__": f"metric_{i}", "labels": {"job": "api"}} for i in range(40)]}},
    }
    original = deepcopy(value)
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=12000,
        token_counter=SimpleNamespace(estimate_tool_content=len),
    )

    first = _bounded_snapshot(value, 0, 2000, settings)
    pages = [first]
    while pages[-1]["has_more"]:
        pages.append(_bounded_snapshot(value, pages[-1]["next_cursor"], 2000, settings))

    assert first["format"] == "json_records"
    assert first["has_more"] is True
    assert first["source_completeness"] == "complete"
    assert first["view_partial"] is True
    assert all("path" in record and ("value" in record or record.get("oversized")) for page in pages for record in page["records"])
    assert pages[-1]["next_cursor"] is None
    assert pages[-1]["has_more"] is False
    assert pages[-1]["view_partial"] is True
    paths = [record["path"] for page in pages for record in page["records"]]
    assert len(paths) == len(set(paths))
    assert [r["value"] for p in pages for r in p["records"] if r["path"].endswith("/__name__")] == [f"metric_{i}" for i in range(40)]
    for changed in ({**value, "id": "another"}, {**value, "value": {}}):
        with pytest.raises(ValueError):
            _bounded_snapshot(changed, first["next_cursor"], 2000, settings)
    with pytest.raises(ValueError):
        _bounded_snapshot(value, first["next_cursor"], 1200, settings)
    assert _bounded_snapshot(value, 0, 2000, settings) == first
    assert all(len(json.dumps(page, ensure_ascii=False)) <= 2000 for page in pages)
    assert value == original
    with pytest.raises(ValueError, match="证据读取游标无效"):
        _bounded_snapshot(value, 1_000_000, 2000, settings)


def test_evidence_page_limit_uses_the_configured_tokenizer() -> None:
    tokenizer_path = os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH")
    if not tokenizer_path:
        pytest.skip("set FAULTLENS_TEST_TOKENIZER_PATH to run the configured tokenizer check")
    from faultlens.investigations import _bounded_snapshot, _snapshot_page_tokens
    from faultlens.tokens import load_tokenizer

    value = {
        "id": "evidence-tokenizer", "source": "prometheus", "target": "series",
        "completeness": "complete", "warnings": [],
        "value": {"data": {"data": [{"__name__": f"metric_{index}", "labels": {"job": "api", "instance": f"host-{index}"}} for index in range(200)]}},
    }
    settings = SimpleNamespace(
        model_name="deepseek-flash", thinking="disabled", max_output_tokens=128,
        max_input_tokens=12000, token_counter=load_tokenizer(tokenizer_path),
    )

    page = _bounded_snapshot(value, 0, 1500, settings)

    assert page["records"]
    assert _snapshot_page_tokens(page, settings) <= 1500
    assert page["has_more"] is True


def test_evidence_snapshot_reader_marks_an_indivisible_oversized_value() -> None:
    from faultlens.investigations import _bounded_snapshot

    value = {"id": "e-1", "source": "prometheus", "completeness": "complete", "warnings": [], "value": {"opaque": "x" * 5000}}
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=12000,
        token_counter=SimpleNamespace(estimate_tool_content=len),
    )

    page = _bounded_snapshot(value, 0, 2000, settings)

    assert any(record.get("oversized") is True for record in page["records"])
    assert page["source_completeness"] == "complete"
    assert page["view_partial"] is True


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


def test_prepare_context_preserves_historical_evaluator_tool_results_without_read_tool() -> None:
    toolset = [{"type": "function", "function": {"name": name}} for name in (
        "describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary", "call_graph",
    )]
    messages: list[dict[str, Any]] = []
    for index in range(8):
        call_id = f"call-{index}"
        messages.extend([
            {"id": f"assistant-{index}", "role": "assistant", "tool_calls": [
                {"id": call_id, "type": "function", "function": {"name": "get_metric", "arguments": "{}"}},
            ]},
            {"id": f"tool-{index}", "role": "tool", "tool_call_id": call_id,
             "content": json.dumps({"status": "success", "payload": f"result-{index}"})},
        ])
    settings = SimpleNamespace(
        model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_input_tokens=800, token_reserve=0,
        token_counter=SimpleNamespace(estimate=_evaluator_context_estimate),
    )

    async def summarize(prompt: list[dict[str, Any]]) -> dict[str, Any]:
        return {"choices": [{"message": {"content": "summarized user and assistant history"}}]}

    prepared, summary = asyncio.run(prepare_context(
        messages, settings=settings, generate=summarize, tools=toolset,
        preserve_historical_tool_results=True,
    ))

    assert summary is not None
    assert any(message.get("role") == "tool" and "result-0" in message["content"] for message in prepared)
    assert "explicit read required" not in json.dumps(prepared)
    assert messages[1]["content"].find("result-0") >= 0


def _evaluator_context_estimate(request: dict[str, Any]) -> int:
    messages = request["messages"]
    if messages and messages[0].get("role") == "system" and str(messages[0].get("content", "")).startswith("Historical context summary"):
        return 100
    if not request.get("tools") and len(messages) == 1 and messages[0].get("role") == "user":
        return 100
    return 1000


def test_compaction_does_not_mutate_source_messages() -> None:
    messages = [
        {"id": "recent", "role": "user", "content": "continue"},
    ]
    original = deepcopy(messages)

    compact_messages(messages, anchor_message_id=None, recent_limit=1)

    assert messages == original
