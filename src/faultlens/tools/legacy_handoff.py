"""Compatibility executor for the existing create_investigation tool."""
from __future__ import annotations

import asyncio
import json
from typing import Any
from uuid import UUID

from faultlens import investigations
from faultlens.model import ModelFailure
from faultlens.tool_registry import CHAT_TOOLSET, ToolRegistry, validate_tool_call


def validate_legacy_handoff_response(response: dict[str, Any]) -> None:
    """Enforce the ordinary conversation tool contract on a provider-validated reply."""
    choice = response["choices"][0]
    if choice["finish_reason"] == "tool_calls":
        calls = choice["message"]["tool_calls"]
        if len(calls) != 1 or calls[0]["function"]["name"] != "create_investigation":
            raise ModelFailure("unsupported_tool_call")
        arguments = json.loads(calls[0]["function"]["arguments"])
        if set(arguments) != {"question", "scope"} or any(
            not isinstance(value, str) or not value.strip() for value in arguments.values()
        ):
            raise ModelFailure("invalid_investigation_tool_arguments")


class LegacyInvestigationHandoff:
    """Adapt the ordinary create-investigation capability only."""

    def __init__(self, pool: Any, task: Any, conversation_id: UUID, turn_id: UUID, attempt_id: UUID, worker_run_id: UUID, registry: ToolRegistry) -> None:
        self.pool, self.task, self.conversation_id = pool, task, conversation_id
        self.turn_id, self.attempt_id, self.worker_run_id, self.registry = turn_id, attempt_id, worker_run_id, registry

    async def __call__(self, call: dict[str, Any], messages: list[dict[str, Any]], sensitive_processed: bool) -> Any:
        name, arguments = call.get("name"), call.get("arguments")
        if name != "create_investigation" or not isinstance(arguments, dict):
            raise ValueError("unsupported ordinary conversation tool")
        validate_tool_call(self.registry, CHAT_TOOLSET, name, arguments)
        return await asyncio.to_thread(
            self._create, str(call.get("id", "")), arguments, messages, sensitive_processed,
        )

    def _create(self, call_id: str, arguments: dict[str, Any], messages: list[dict[str, Any]], sensitive_processed: bool) -> Any:
        investigations.record_turn_progress(
            self.pool, self.turn_id, self.attempt_id, self.worker_run_id, "create_investigation",
        )
        result = investigations.handoff(
            self.pool, self.task, self.conversation_id, self.turn_id, self.attempt_id,
            self.worker_run_id, call_id, arguments["question"], arguments["scope"],
            messages, sensitive_processed,
        )
        investigations.record_turn_progress(
            self.pool, self.turn_id, self.attempt_id, self.worker_run_id, "create_investigation", result,
        )
        # ReAct serializes the tool receipt into its messages and checkpoint.
        return {**result, "investigation_id": str(result["investigation_id"])}
