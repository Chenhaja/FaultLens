"""Conversation history and Turn delivery interfaces used by the Harness."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from faultlens.react_loop import AgentRunResult


@dataclass(frozen=True, slots=True)
class RunningInvestigationContext:
    """The selected conversation's question anchor and bounded historical references."""

    investigation_id: UUID
    source_message_id: UUID
    evidence: list[dict[str, Any]]


@dataclass(slots=True)
class ConversationHistory:
    messages: list[dict[str, Any]]
    saved_summary: dict[str, Any] | None
    referenced_reports: list[dict[str, Any]]
    running_investigation: RunningInvestigationContext | None = None
    # The existing context read can prove there is no frontier to invalidate
    # before the first request. Unknown adapters leave the conservative default.
    recovery_frontier_absent: bool = False


class ConversationContextSource(Protocol):
    async def load(self) -> ConversationHistory: ...


class ConversationDelivery(Protocol):
    async def deliver(
        self, messages: list[dict[str, Any]], result: AgentRunResult, *,
        summary: dict[str, Any] | None, sensitive_processed: bool,
        selected_investigation_id: UUID | None = None,
    ) -> None: ...
