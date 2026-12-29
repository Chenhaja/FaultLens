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
    first_request_open: bool = field(default=False, init=False)
    pending: bool = field(default=False, init=False)
    frozen: FrozenSupplement | None = field(default=None, init=False)
    message: dict[str, Any] | None = field(default=None, init=False)
    sensitive_processed: bool = field(default=False, init=False)

    def request(self, model_turn: int, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if model_turn == 1:
            self.first_request_open = self.store.open_first_request(self.investigation_id)
        elif model_turn == 2 and self.pending:
            self.frozen = self.store.freeze_next_request(self.investigation_id)
            self.message, count = self.prepare_message(self.frozen.content)
            self.sensitive_processed = count > 0
            return [*messages, self.message]
        return messages

    async def close_first_request(self) -> None:
        if self.first_request_open:
            self.pending = await self.store.close_first_request(self.investigation_id)
            self.first_request_open = False

    async def response(self, model_turn: int, response: dict[str, Any], transcript: list[dict[str, Any]]) -> None:
        if model_turn == 1:
            await self.close_first_request()
            if self.pending:
                choice = response["choices"][0]
                following_batch = choice["finish_reason"] == "tool_calls" and all(
                    call["function"]["name"] != "ask_user" for call in choice["message"]["tool_calls"]
                )
                if not following_batch:
                    # This slice cannot reopen a drafted answer/question or
                    # pretend that it saw an input not in its request.
                    raise ModelFailure("supplement_no_normal_model_turn")
        elif model_turn == 2 and self.frozen is not None:
            assert self.message is not None
            await self.store.record_response(self.investigation_id, self.frozen, response)
            transcript.append(self.message)
            self.pending = False

    async def before_handoff(self) -> None:
        # ReAct may ask for compensation before the first successful response.
        await self.close_first_request()
        if self.pending:
            raise ModelFailure("supplement_no_normal_model_turn")

    async def validate_normal_response(
        self, model_turn: int, call: Awaitable[dict[str, Any]], transcript: list[dict[str, Any]],
    ) -> dict[str, Any]:
        try:
            response = await call
        except ModelFailure as exc:
            if exc.code != "context_cancelled" and model_turn == 1:
                await self.close_first_request()
            if self.pending and exc.code in {"invalid_model_response", "response_limit"}:
                # Do not let ReAct's repair path change this to a no-tool handoff
                # or replace the actual failure reason with a compensation code.
                raise ModelFailure("supplement_response_unusable") from exc
            raise
        await self.response(model_turn, response, transcript)
        return response
