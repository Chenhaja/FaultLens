from __future__ import annotations

import asyncio

import pytest

from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop


def test_tool_result_turn_is_report() -> None:
    async def model(messages, tools):
        if tools:
            return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}]}}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "# Root cause\\nEvidence supports it."}}]}

    async def execute(call):
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=execute)))

    assert result.status is AgentRunStatus.REPORT
    assert result.assistant_content.startswith("# Root cause")


def test_empty_report_gets_one_tools_disabled_handoff_request() -> None:
    calls = []

    async def model(messages, tools):
        calls.append(tools)
        content = "" if len(calls) == 1 else "Continue from the collected evidence."
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.HANDOFF
    assert result.assistant_content == "Continue from the collected evidence."
    assert calls == [None, []]


def test_no_tool_answer_is_none_result() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Hello"}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.NONE
    assert result.assistant_content == "Hello"


def test_empty_handoff_fails_without_another_retry() -> None:
    calls = 0

    async def model(messages, tools):
        nonlocal calls
        calls += 1
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": ""}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.FAILED
    assert calls == 2


def test_turn_cancellation_propagates_without_fabricating_result() -> None:
    async def cancelled_model(messages, tools):
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(react_loop(AgentRunInput([], cancelled_model)))


def test_tool_execution_failure_is_failed_turn_not_investigation_transition() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}]}}]}

    async def unavailable(call):
        raise OSError("tool unavailable")

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=unavailable)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "turn_execution_failed"
