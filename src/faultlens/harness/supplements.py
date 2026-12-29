"""Coordinate the narrow Supplement window without persisting Harness messages."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
from uuid import UUID

from faultlens.model import ModelFailure
from faultlens.persistence.contracts.turn_supplements import FrozenSupplement, TurnSupplements


@dataclass(slots=True)
class SupplementWindow:
    store: TurnSupplements
    investigation_id: UUID
    prepare_message: Callable[[str], tuple[dict[str, Any], int]]
    window_open: bool = field(default=False, init=False)
    pending_at_close: bool = field(default=False, init=False)
    frozen: FrozenSupplement | None = field(default=None, init=False)
    message: dict[str, Any] | None = field(default=None, init=False)
    sensitive_processed: bool = field(default=False, init=False)

    def request(self, model_turn: int, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if model_turn == 1:
            self.window_open = self.store.open_first_request(self.investigation_id)
        elif model_turn == 2 and self.window_open:
            self.frozen = self.store.close_and_freeze_next_request(self.investigation_id)
            self.window_open = False
            if self.frozen is not None:
                self.message, count = self.prepare_message(self.frozen.content)
                self.sensitive_processed = count > 0
                return [*messages, self.message]
        return messages

    async def close_window(self) -> None:
        if self.window_open:
            self.pending_at_close = await self.store.close_window(self.investigation_id)
            self.window_open = False

    async def response(self, model_turn: int, response: dict[str, Any], transcript: list[dict[str, Any]]) -> None:
        if model_turn == 1:
            choice = response["choices"][0]
            following_batch = choice["finish_reason"] == "tool_calls" and all(
                call["function"]["name"] != "ask_user" for call in choice["message"]["tool_calls"]
            )
            if not following_batch:
                # Keep the existing fail-closed end boundary: neither a
                # drafted answer nor a question has seen an accepted input.
                await self.close_window()
                if self.pending_at_close:
                    raise ModelFailure("supplement_no_normal_model_turn")
            # Otherwise leave the window open; ReAct does not admit the next
            # normal request until all results have been appended in order.
        elif model_turn == 2 and self.frozen is not None:
            assert self.message is not None
            await self.store.record_response(self.investigation_id, self.frozen, response)
            transcript.append(self.message)
            self.frozen = None

    async def before_handoff(self) -> None:
        # ReAct may ask for compensation before the first successful response.
        await self.close_window()
        if self.pending_at_close or self.frozen is not None:
            raise ModelFailure("supplement_no_normal_model_turn")

    async def validate_normal_response(
        self, model_turn: int, call: Awaitable[dict[str, Any]], transcript: list[dict[str, Any]],
    ) -> dict[str, Any]:
        try:
            response = await call
        except ModelFailure as exc:
            if exc.code != "context_cancelled" and model_turn == 1:
                await self.close_window()
            if (self.pending_at_close or self.frozen is not None) and exc.code in {"invalid_model_response", "response_limit"}:
                # Do not let ReAct's repair path change this to a no-tool handoff
                # or replace the actual failure reason with a compensation code.
                raise ModelFailure("supplement_response_unusable") from exc
            raise
        await self.response(model_turn, response, transcript)
        return response
