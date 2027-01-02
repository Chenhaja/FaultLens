from __future__ import annotations

import asyncio
from dataclasses import dataclass

from faultlens.conversation_harness import (
    ConversationContext,
    ConversationTurnInput,
    ConversationTurnHarness,
    PreparedConversation,
)
from faultlens.react_loop import AgentRunStatus


@dataclass
class FakeContext:
    async def load(self) -> ConversationContext:
        return ConversationContext(
            conversation_id="conversation-1",
            messages=[{"role": "user", "content": "hello"}],
            saved_summary=None,
            reference_data=[],
            input_count=0,
        )

    async def prepare(self, context: ConversationContext, model) -> PreparedConversation:
        return PreparedConversation(
            messages=context.messages,
            tools=[{"type": "function", "function": {"name": "create_investigation"}}],
            summary=None,
            sensitive_processed=False,
        )


class FakeModel:
    async def complete(self, messages, tools):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "hello back"}}]}


class FakeDelivery:
    def __init__(self) -> None:
        self.calls = []

    async def deliver(self, messages, result) -> None:
        self.calls.append((messages, result))


class FakeHandoff:
    async def create(self, call, messages, *, sensitive_processed: bool):
        raise AssertionError("ordinary reply must not hand off")


def test_harness_assembles_one_turn_from_narrow_capabilities_and_delivers() -> None:
    delivery = FakeDelivery()
    result = asyncio.run(ConversationTurnHarness().run(ConversationTurnInput(
        conversation_id="conversation-1",
        turn_id="turn-1",
        context=FakeContext(),
        preparer=FakeContext(),
        model=FakeModel(),
        delivery=delivery,
        handoff=FakeHandoff(),
    )))

    assert result.status is AgentRunStatus.NONE
    assert result.report == "hello back"
    assert len(delivery.calls) == 1
    assert delivery.calls[0][0][-1] == {"role": "assistant", "content": "hello back"}
