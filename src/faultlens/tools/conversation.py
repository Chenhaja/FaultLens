"""Admit and execute the bounded tools available in a conversation Turn."""
from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any
from uuid import UUID

from faultlens.model import ModelFailure
from faultlens.tool_pipeline import BoundToolPipeline, CallState, ToolCall
from faultlens.tool_registry import CONVERSATION_TOOLSET, ToolRegistry


class ConversationTools:
    def __init__(self, registry: ToolRegistry, read_message: Callable[[UUID, int], dict[str, Any]]) -> None:
        async def ask_user(call: ToolCall) -> Any:
            return registry.get("ask_user").executor(call.arguments, call.call_id)

        async def read_context_message(call: ToolCall) -> Any:
            arguments = call.arguments
            try:
                source = UUID(arguments["message_id"])
            except ValueError:
                return {"message_id": arguments["message_id"], "status": "unavailable"}
            if not 0 <= arguments["offset"] <= 2**63 - 1:
                return {"status": "rejected", "error_code": "invalid_message_offset"}
            return await asyncio.to_thread(read_message, source, arguments["offset"])

        # Do not bind protected or data-source tools from the global registry.
        # Registry entries, model input and retained history cannot supply a binding.
        self._pipeline = BoundToolPipeline(registry, CONVERSATION_TOOLSET, {
            "ask_user": ask_user,
            "read_context_message": read_context_message,
        })

    def schemas(self) -> list[dict[str, Any]]:
        return [dict(schema) for schema in self._pipeline.schemas()]

    def validate_batch(self, response: dict[str, Any]) -> None:
        choice = response["choices"][0]
        if choice["finish_reason"] != "tool_calls":
            return
        calls = choice["message"]["tool_calls"]
        for call in calls:
            function = call["function"]
            name = function["name"]
            if not self._pipeline.contains(name):
                raise ModelFailure("unsupported_tool_call")
            arguments = json.loads(function["arguments"])
            try:
                self._pipeline.validate(name, arguments)
            except ValueError:
                raise ModelFailure("invalid_tool_arguments") from None
            if name == "ask_user" and (len(calls) != 1 or not all(value.strip() for value in arguments.values())):
                raise ModelFailure("invalid_tool_arguments")

    async def execute(self, call: dict[str, Any]) -> Any:
        admitted = await self._pipeline.execute(ToolCall(call["id"], call["name"], call["arguments"]))
        if admitted.state is CallState.FAILED:
            # Keep the existing fail-the-Turn contract for infrastructure errors;
            # domain denials such as an unavailable message remain tool results.
            raise ModelFailure("turn_execution_failed")
        return admitted.result
