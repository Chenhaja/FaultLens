"""Harness-owned ReAct Turn execution and result delivery seam."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus, react_loop


DeliverResult = Callable[[list[dict[str, Any]], AgentRunResult], Awaitable[None]]


@dataclass(slots=True)
class TurnInput:
    """Capabilities required to run and durably deliver one ReAct Turn."""

    run: AgentRunInput
    deliver: DeliverResult


async def run_turn(turn: TurnInput) -> AgentRunResult:
    """Run one Turn, append its formal assistant result, and deliver it.

    A failed result describes this Turn's undelivered outcome only. Persistence
    owns any Investigation transition and may reject delivery without implying
    a domain-level Investigation failure.
    """
    result = await react_loop(turn.run)
    if result.assistant_content:
        turn.run.messages.append({"role": "assistant", "content": result.assistant_content})
    try:
        await turn.deliver(turn.run.messages, result)
    except Exception:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_delivery_failed")
    return result
