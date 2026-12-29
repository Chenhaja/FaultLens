"""Claim-scoped input and response receipt capabilities for a continuation."""
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class FrozenSupplement:
    message_id: UUID
    request_id: UUID
    content: str
    model_turn: int


class TurnSupplements(Protocol):
    def open_window(self, investigation_id: UUID) -> bool: ...
    async def close_window(self, investigation_id: UUID, *, keep_pending: bool = False) -> bool:
        """Return whether input is pending; with keep_pending, close only an empty window."""
        ...
    def freeze_for_request(self, investigation_id: UUID, model_turn: int, *, keep_empty_window: bool) -> FrozenSupplement | None: ...
    async def record_response(self, investigation_id: UUID, frozen: FrozenSupplement,
                              response: dict[str, Any], *, reopen: bool) -> None: ...
