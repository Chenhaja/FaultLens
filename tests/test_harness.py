from __future__ import annotations

import asyncio

import pytest

from faultlens.harness import TurnInput, run_turn
from faultlens.react_loop import AgentRunInput, AgentRunStatus


def test_harness_does_not_deliver_or_append_when_turn_is_cancelled() -> None:
    entered = asyncio.Event()

    async def model(messages, tools):
        entered.set()
        await asyncio.Future()

    async def deliver(messages, result):
        raise AssertionError("cancelled turn must not be delivered")

    messages = [{"role": "user", "content": "Hi"}]

    async def scenario():
        task = asyncio.create_task(run_turn(TurnInput(AgentRunInput(messages, model), deliver)))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())
    assert messages == [{"role": "user", "content": "Hi"}]


def test_result_vocabulary_includes_handoff_and_failed_is_turn_scoped() -> None:
    assert {status.value for status in AgentRunStatus} == {"none", "report", "handoff", "failed"}


def test_harness_reports_delivery_rejection_as_a_turn_failure() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "answer"}}]}

    async def reject_delivery(messages, result):
        raise OSError("delivery rejected")

    result = asyncio.run(run_turn(TurnInput(AgentRunInput([], model), reject_delivery)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "turn_delivery_failed"
    assert result.assistant_content == ""


def test_harness_persists_question_as_assistant_timeline_message() -> None:
    delivered = []

    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": "q", "function": {
                "name": "ask_user", "arguments": '{"question":"Which cluster?","missing_information_significance":"scope"}'
            }}],
        }}]}

    async def execute(call):
        return {"status": "question", "question_id": "q1", "question": "Which cluster?"}

    async def deliver(messages, result):
        delivered.append((messages, result))

    messages = [{"role": "user", "content": "Investigate this"}]
    result = asyncio.run(run_turn(TurnInput(
        AgentRunInput(messages, model, tools=[{"name": "ask_user"}], execute_tool=execute), deliver,
    )))

    assert result.status is AgentRunStatus.HANDOFF
    assert messages[-1] == {"role": "assistant", "content": "Which cluster?"}
    assert delivered[0][0] is messages
    assert delivered[0][1].question_receipt["question_id"] == "q1"


def test_question_handoff_delivers_the_entire_tool_batch() -> None:
    delivered = []

    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [
                {"id": "question", "function": {"name": "ask_user", "arguments": '{"question":"Which region?"}'}},
                {"id": "check", "function": {"name": "lookup", "arguments": "{}"}},
            ],
        }}]}

    async def execute(call):
        if call["name"] == "ask_user":
            return {"status": "question", "question_id": "q1", "question": "Which region?"}
        return {"status": "completed"}

    async def deliver(messages, result):
        delivered.extend(messages)

    result = asyncio.run(run_turn(TurnInput(
        AgentRunInput([], model, tools=[{"name": "ask_user"}, {"name": "lookup"}], execute_tool=execute), deliver,
    )))

    assert result.status is AgentRunStatus.HANDOFF
    assert [message["tool_call_id"] for message in delivered if message["role"] == "tool"] == ["question", "check"]
    assert delivered[-1] == {"role": "assistant", "content": "Which region?"}


def test_rejected_question_receipt_cannot_become_a_formal_question() -> None:
    delivered = []

    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [
                {"id": "q", "function": {"name": "ask_user", "arguments": '{"question":"Unaccepted question"}'}},
            ],
        }}]}

    async def execute(call):
        return {"status": "rejected", "error_code": "invalid_arguments"}

    async def deliver(messages, result):
        delivered.append(result)

    result = asyncio.run(run_turn(TurnInput(
        AgentRunInput([], model, tools=[{"name": "ask_user"}], execute_tool=execute), deliver,
    )))
    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "invalid_question_receipt"
    assert result.model_turn == 1
    assert delivered[0].assistant_content == ""
