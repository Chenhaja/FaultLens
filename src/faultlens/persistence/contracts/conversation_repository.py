"""Conversation history and Turn delivery interfaces used by the Harness."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID

from faultlens.context.turn_trajectory import TurnTrajectory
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
    trust_compaction: bool = False


@dataclass(frozen=True, slots=True)
class ConversationSnapshot:
    system_prompt: str
    topology: list[dict[str, Any]]
    service_mappings: list[dict[str, Any]]
    include_history_transcript: bool


@dataclass(frozen=True, slots=True)
class SessionCursor:
    """An append boundary plus the revision of the history before it."""

    turn_seq: int
    message_seq: int
    history_revision: int


@dataclass(frozen=True, slots=True)
class TurnSegment:
    turn_seq: int
    user: dict[str, Any]
    assistant: dict[str, Any] | None = None
    input_note: dict[str, Any] | None = None
    include_user: bool = True
    trajectory: TurnTrajectory = field(default_factory=list)
    turn_id: str = ""


@dataclass(frozen=True, slots=True)
class SessionLoad:
    cursor: SessionCursor
    incremental: bool
    segments: list[TurnSegment]
    # Pre-Session messages not owned by a Turn retain their timeline positions.
    legacy_messages: list[dict[str, Any]]
    current: TurnSegment
    context: ConversationHistory
    snapshot: ConversationSnapshot | None
    # Snapshot of the display selection, used only by fenced delivery.
    selected_investigation_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class SavedTurn:
    message_seq: int
    assistant: dict[str, Any] | None


class SessionSource(Protocol):
    async def load_session(self, after: SessionCursor | None) -> SessionLoad: ...
    async def freeze_snapshot(self, snapshot: ConversationSnapshot) -> ConversationSnapshot | None: ...


class ConversationContextSource(Protocol):
    async def load(self) -> ConversationHistory: ...


class TurnSaveError(Exception):
    """The formal save failed, possibly after its fence already rejected delivery."""

    def __init__(self, *, rejected: bool = False) -> None:
        super().__init__("Turn result could not be saved")
        self.rejected = rejected


class ConversationDelivery(Protocol):
    async def deliver(
        self, messages: list[dict[str, Any]], result: AgentRunResult, *,
        summary: dict[str, Any] | None, sensitive_processed: bool,
        selected_investigation_id: UUID | None = None, trajectory: TurnTrajectory | None = None,
    ) -> SavedTurn | None: ...
