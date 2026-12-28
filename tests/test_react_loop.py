from __future__ import annotations

import asyncio

import pytest

from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop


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
