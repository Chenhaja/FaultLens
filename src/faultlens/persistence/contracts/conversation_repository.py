"""Conversation history and Turn delivery interfaces used by the Harness."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from faultlens.react_loop import AgentRunResult


@dataclass(slots=True)
class ConversationHistory:
    messages: list[dict[str, Any]]
    saved_summary: dict[str, Any] | None
    referenced_reports: list[dict[str, Any]]


class ConversationContextSource(Protocol):
    async def load(self) -> ConversationHistory: ...


class ConversationDelivery(Protocol):
    async def deliver(
        self, messages: list[dict[str, Any]], result: AgentRunResult, *,
        summary: dict[str, Any] | None, sensitive_processed: bool,
    ) -> None: ...
