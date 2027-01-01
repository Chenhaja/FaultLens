"""Admit and execute the bounded tools available in a conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID

from faultlens.model import ModelFailure
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING
from faultlens.tool_pipeline import (
    BoundToolPipeline, CallState, Executor, ToolBatchRejected, ToolCall, invalid_arguments_result,
    normalize_tool_result,
)
from faultlens.tool_registry import CONVERSATION_TOOLSET, ExecutionMode, ToolRegistry


class ConversationTools:
    def __init__(
        self, registry: ToolRegistry, read_message: Callable[[ToolCall, UUID, int], dict[str, Any]],
        process: Callable[[Any], tuple[Any, int]], observation_tools: Mapping[str, Executor],
        submit_mapping: Executor | None = None,
        dispatch_question: Callable[[ToolCall], Any] | None = None,
    ) -> None:
        self._process = process
        self._observation_tools = frozenset(observation_tools)
        self._submit_mapping = submit_mapping

        async def ask_user(call: ToolCall) -> Any:
            # Admission validated both fields as strings. A blank question or
            # explanation is a domain rejection, never a question receipt.
            if any(not value.strip() for value in call.arguments.values()):
                return invalid_arguments_result()
            if dispatch_question is not None:
                return await asyncio.to_thread(dispatch_question, call)
            return registry.get("ask_user").executor(call.arguments, call.call_id)

        async def read_context_message(call: ToolCall) -> Any:
            arguments = call.arguments
            try:
                source = UUID(arguments["message_id"])
            except ValueError:
                return {"message_id": arguments["message_id"], "status": "unavailable"}
            if not 0 <= arguments["offset"] <= 2**63 - 1:
                return {"status": "rejected", "error_code": "invalid_message_offset"}
            return await asyncio.to_thread(read_message, call, source, arguments["offset"])

        # A protected tool needs an explicit scoped executor, never a binding
        # to the global declaration's legacy executor or to retained history.
        self._pipeline = BoundToolPipeline(registry, CONVERSATION_TOOLSET, {
            **observation_tools,
            **({SUBMIT_SERVICE_MAPPING: submit_mapping} if submit_mapping is not None else {}),
            "ask_user": ask_user,
            "read_context_message": read_context_message,
        })

    def execution_mode(self, name: str) -> ExecutionMode:
        return self._pipeline.execution_mode(name)

    def schemas(self) -> list[dict[str, Any]]:
        return [dict(schema) for schema in self._pipeline.schemas()]

    def validate_batch(self, response: dict[str, Any], advertised: frozenset[str]) -> None:
        choice = response["choices"][0]
        if choice["finish_reason"] != "tool_calls":
            return
        names = [call["function"]["name"] for call in choice["message"]["tool_calls"]]
        try:
            self._pipeline.validate_batch_names(names, advertised, singleton=frozenset({"ask_user"}))
        except ToolBatchRejected as exc:
            raise ModelFailure(str(exc)) from None

    async def execute(self, call: dict[str, Any]) -> tuple[Any, int]:
        prepared = ToolCall(call["id"], call["name"], call["arguments"],
                            context=call.get("context"), identity=call.get("identity"),
                            execution_identity=call.get("execution_identity"))
        try:
            admitted = await self._pipeline.execute(prepared)
        finally:
            # Local tools use a validated copy; propagate actual admission, not WAL success.
            call["dispatched"] = prepared.dispatched
            call["display"] = prepared.display
        if admitted.state is CallState.FAILED:
            if admitted.result["error_code"] == "invalid_arguments":
                if admitted.name in self._observation_tools:
                    return {"status": "failed", "error_code": "invalid_observation_arguments",
                            "evidence_ids": [], "requeried": False}, 0
                if admitted.name == SUBMIT_SERVICE_MAPPING and self._submit_mapping is not None:
                    # Admission rejected the write. Record the safe rejection under
                    # the same claim and logical key, without attempting a mutation.
                    rejected = await self._submit_mapping(admitted)
                    safe = normalize_tool_result(rejected, self._process)
                    return safe.value, safe.redaction_count
                return admitted.result, 0
            # Keep the existing fail-the-Turn contract for infrastructure errors.
            raise ModelFailure("turn_execution_failed")
        safe = admitted.result if admitted.name in self._observation_tools else normalize_tool_result(admitted.result, self._process)
        return safe.value, safe.redaction_count
