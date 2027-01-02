"""Admit and execute the bounded tools available in a conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import json
from typing import Any
from uuid import UUID

from faultlens.model import ModelFailure
from faultlens.tool_registry import ToolRegistry, ToolSet, validate_tool_call


@dataclass(frozen=True, slots=True)
class ConversationTools:
    registry: ToolRegistry
    toolset: ToolSet
    read_message: Callable[[UUID, int], dict[str, Any]]

    def validate_batch(self, response: dict[str, Any]) -> None:
        choice = response["choices"][0]
        if choice["finish_reason"] != "tool_calls":
            return
        calls = choice["message"]["tool_calls"]
        for call in calls:
            function = call["function"]
            name = function["name"]
            if not self.toolset.contains(name):
                raise ModelFailure("unsupported_tool_call")
            arguments = json.loads(function["arguments"])
            try:
                validate_tool_call(self.registry, self.toolset, name, arguments)
            except ValueError:
                raise ModelFailure("invalid_tool_arguments") from None
            if name == "ask_user" and (len(calls) != 1 or not all(value.strip() for value in arguments.values())):
                raise ModelFailure("invalid_tool_arguments")

    async def execute(self, call: dict[str, Any]) -> Any:
        arguments = call["arguments"]
        declaration = validate_tool_call(self.registry, self.toolset, call["name"], arguments)
        if declaration.name == "ask_user":
            return declaration.executor(arguments, call["id"])
        if declaration.name == "read_context_message":
            try:
                source = UUID(arguments["message_id"])
            except ValueError:
                return {"message_id": arguments["message_id"], "status": "unavailable"}
            if not 0 <= arguments["offset"] <= 2**63 - 1:
                return {"status": "rejected", "error_code": "invalid_message_offset"}
            return await asyncio.to_thread(self.read_message, source, arguments["offset"])
        raise ValueError("unbound conversation tool")
