"""Claim-scoped input and response receipt capabilities for a continuation."""
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class FrozenSupplement:
    message_id: UUID
    request_id: UUID
    content: str


class TurnSupplements(Protocol):
    def open_first_request(self, investigation_id: UUID) -> bool: ...
    async def close_window(self, investigation_id: UUID) -> bool: ...
    def close_and_freeze_next_request(self, investigation_id: UUID) -> FrozenSupplement | None: ...
    async def record_response(self, investigation_id: UUID, frozen: FrozenSupplement,
                              response: dict[str, Any]) -> None: ...
