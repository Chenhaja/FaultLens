"""Coordinate the narrow Supplement window without persisting Harness messages."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
from uuid import UUID

from faultlens.model import ModelFailure
from faultlens.persistence.contracts.turn_supplements import FrozenSupplement, TurnSupplements
from faultlens.react_loop import NormalModelDirective


@dataclass(slots=True)
class SupplementWindow:
    store: TurnSupplements
    investigation_id: UUID
    prepare_message: Callable[[str], tuple[dict[str, Any], int]]
    window_open: bool = field(default=False, init=False)
    reopen_after_question: bool = field(default=False, init=False)
    pending_at_close: bool = field(default=False, init=False)
    frozen: FrozenSupplement | None = field(default=None, init=False)
    message: dict[str, Any] | None = field(default=None, init=False)
    sensitive_processed: bool = field(default=False, init=False)

    def request(self, model_turn: int, messages: list[dict[str, Any]], *, final_round: bool) -> list[dict[str, Any]]:
        if model_turn == 1 or self.reopen_after_question:
            self.reopen_after_question = False
            self.window_open = not final_round and self.store.open_window(self.investigation_id)
        elif self.window_open:
            self.frozen = self.store.freeze_for_request(self.investigation_id, model_turn, keep_empty_window=not final_round)
            self.window_open = self.frozen is None and not final_round
            if self.frozen is not None:
                self.message, count = self.prepare_message(self.frozen.content)
                self.sensitive_processed = self.sensitive_processed or count > 0
                return [*messages, self.message]
        return messages

    async def close_window(self) -> None:
        if self.window_open:
            self.pending_at_close = await self.store.close_window(self.investigation_id)
            self.window_open = False

    async def response(self, response: dict[str, Any], transcript: list[dict[str, Any]], *,
                       final_round: bool) -> dict[str, Any] | NormalModelDirective:
        choice = response["choices"][0]
        tool_batch = not final_round and choice["finish_reason"] == "tool_calls"
        proposed_question = tool_batch and any(
            call["function"]["name"] == "ask_user" for call in choice["message"]["tool_calls"]
        )
        following_batch = tool_batch and not proposed_question
        if self.frozen is not None:
            assert self.message is not None
            await self.store.record_response(self.investigation_id, self.frozen, response, reopen=following_batch)
            transcript.append(self.message)
            self.frozen = self.message = None
            self.window_open = following_batch
        elif not following_batch and self.window_open:
            # No stale draft or question may cross the terminal boundary. If
            # input won, keep this window for the next fenced normal request.
            pending = await self.store.close_window(self.investigation_id, keep_pending=not final_round)
            if pending and not final_round:
                return NormalModelDirective.NEXT_ROUND
            self.window_open = False
            self.pending_at_close = pending
            if pending:
                raise ModelFailure("supplement_no_normal_model_turn")
        # A proposal is not a handoff. If ReAct advances after Tool Pipeline
        # rejects it, reopen only at the next fenced non-final normal request.
        self.reopen_after_question = proposed_question
        return response

    async def before_handoff(self) -> None:
        # ReAct may ask for compensation, which is not a supplement boundary.
        await self.close_window()
        if self.pending_at_close or self.frozen is not None:
            raise ModelFailure("supplement_no_normal_model_turn")

    async def validate_normal_response(
        self, call: Awaitable[dict[str, Any]], transcript: list[dict[str, Any]], *, final_round: bool,
    ) -> dict[str, Any] | NormalModelDirective:
        try:
            response = await call
        except ModelFailure as exc:
            if exc.code != "context_cancelled":
                await self.close_window()
            if (self.pending_at_close or self.frozen is not None) and exc.code in {"invalid_model_response", "response_limit"}:
                # Do not let ReAct's repair path change this to a no-tool handoff
                # or replace the actual failure reason with a compensation code.
                raise ModelFailure("supplement_response_unusable") from exc
            raise
        return await self.response(response, transcript, final_round=final_round)
