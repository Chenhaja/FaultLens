from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass

from faultlens.context.request import PreparedConversation
from faultlens.harness import ClaimedTurnInput, run_turn
from faultlens.persistence.contracts.conversation_repository import ConversationHistory
from faultlens.react_loop import AgentRunStatus


@dataclass
class FakeContext:
    async def load(self) -> ConversationHistory:
        return ConversationHistory(
            messages=[{"role": "user", "content": "hello"}],
            saved_summary=None,
            referenced_reports=[],
        )

    async def prepare(self, context: ConversationHistory, model) -> PreparedConversation:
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

    async def deliver(self, messages, result, *, summary, sensitive_processed, selected_investigation_id=None) -> None:
        self.calls.append((messages, result))


class FakeGate:
    @contextmanager
    def admit_model(self):
        yield True

    @contextmanager
    def watch(self):
        yield "running"


async def unexpected_handoff(call, messages, sensitive_processed):
    raise AssertionError("ordinary reply must not hand off")


def test_harness_assembles_one_turn_from_narrow_capabilities_and_delivers() -> None:
    delivery = FakeDelivery()
    result = asyncio.run(run_turn(ClaimedTurnInput(
        conversation_id="conversation-1",
        turn_id="turn-1",
        context=FakeContext(),
        preparer=FakeContext(),
        model=FakeModel().complete,
        prepare_response=lambda response: (response, 0),
        gate=FakeGate(),
        settle_cancel=lambda: None,
        delivery=delivery,
        handoff=unexpected_handoff,
    )))

    assert result.status is AgentRunStatus.NONE
    assert result.report == "hello back"
    assert len(delivery.calls) == 1
    assert delivery.calls[0][0][-1] == {"role": "assistant", "content": "hello back"}
