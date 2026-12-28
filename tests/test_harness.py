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
