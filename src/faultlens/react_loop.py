"""Provider-neutral ReAct loop; Harness owns Turn lifecycle and delivery."""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable

from faultlens.model import ModelFailure
from faultlens.tool_pipeline import (
    CallState,
    ToolCall,
    ToolContextFactory,
    ToolWalIdentity,
    ToolWalRecorder,
    execute_batch,
)


MAX_MODEL_TURNS = 30


class AgentRunStatus(str, Enum):
    NONE = "none"
    REPORT = "report"
    HANDOFF = "handoff"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class AgentRunResult:
    """Result of one Turn; failed means undelivered, not Investigation failure.

    ``report`` is the assistant正文 delivered by the ReAct loop.  It is kept
    separate from tool payloads so production reporting never depends on a
    structured report tool contract.
    """

    status: AgentRunStatus
    report: str = ""
    error_code: str | None = None
    question_receipt: dict[str, Any] | None = None
    handoff: dict[str, Any] | None = None
    model_response: dict[str, Any] | None = None
    model_turn: int = 0
    preserve_checkpoint: bool = False

    @property
    def delivery_metadata(self) -> dict[str, Any]:
        """New delivery contract kept separate from the legacy model response."""
        return {
            "status": self.status.value,
            "report": self.report or None,
            "error_code": self.error_code,
            "question_receipt": self.question_receipt,
            "handoff": self.handoff,
            "model_turn": self.model_turn,
        }

    @property
    def assistant_content(self) -> str:
        """Compatibility name for delivery callers; ownership remains ``report``."""
        return self.report


ModelCall = Callable[[list[dict[str, Any]], list[dict[str, Any]] | None], Awaitable[dict[str, Any]]]
ToolExecutor = Callable[[dict[str, Any]], Awaitable[Any]]


@dataclass(slots=True)
class AgentRunInput:
    """Narrow runtime capabilities supplied by the Harness."""

    messages: list[dict[str, Any]]
    model_call: ModelCall
    tools: list[dict[str, Any]] | None = None
    execute_tool: ToolExecutor | None = None
    max_model_turns: int = MAX_MODEL_TURNS
    tool_context_factory: ToolContextFactory | None = None
    tool_wal: ToolWalRecorder | None = None
    wal_identity_factory: Callable[[int, str], ToolWalIdentity] | None = None
    conversation_id: str = ""
    turn_id: str = ""
    worker_run_id: str | None = None
    model_turn_start: int = 0
    recovery_count: int = 0
    recovered_tool_work: bool = False

    @property
    def execution_generation(self) -> tuple[str, int]:
        """Stable ReAct identity; worker identity is intentionally excluded."""
        return self.turn_id, self.recovery_count


async def react_loop(runtime: AgentRunInput) -> AgentRunResult:
    """Run model/tool steps against Harness-owned in-memory messages.

    The final normal model turn is always a tools=[] request.  A non-empty
    assistant正文 after tool work is the report; an empty, truncated, or
    unavailable final response gets exactly one tools=[] handoff request.
    """
    tools = runtime.tools
    model_turn = runtime.model_turn_start
    def run_result(status: AgentRunStatus, **kwargs: Any) -> AgentRunResult:
        return AgentRunResult(status, model_turn=model_turn, **kwargs)

    try:
        while model_turn < runtime.max_model_turns:
            model_turn += 1
            request_tools = [] if model_turn == runtime.max_model_turns else tools
            response = await runtime.model_call(runtime.messages, request_tools)
            choices = response.get("choices") if isinstance(response, dict) else None
            choice = choices[0] if isinstance(choices, list) and choices else None
            message = choice.get("message") if isinstance(choice, dict) else None
            if not isinstance(message, dict):
                if request_tools == [] and _has_investigation_material(runtime.messages):
                    return await _handoff(runtime, model_turn)
                return run_result(AgentRunStatus.FAILED, error_code="invalid_model_response")
            finish = choice.get("finish_reason") if isinstance(choice, dict) else None
            if finish == "tool_calls":
                if request_tools == []:
                    return run_result(AgentRunStatus.FAILED, error_code="tools_returned_when_disabled")
                raw_calls = message.get("tool_calls")
                if not isinstance(raw_calls, list) or runtime.execute_tool is None:
                    return run_result(AgentRunStatus.FAILED, error_code="tool_execution_unavailable")
                parsed_calls: list[ToolCall] = []
                for raw_call in raw_calls:
                    call_id = raw_call.get("id") if isinstance(raw_call, dict) else None
                    function = raw_call.get("function") if isinstance(raw_call, dict) else None
                    if not isinstance(call_id, str) or not isinstance(function, dict):
                        return run_result(AgentRunStatus.FAILED, error_code="invalid_tool_call")
                    try:
                        arguments = json.loads(function.get("arguments", "{}"))
                        if not isinstance(arguments, dict):
                            raise ValueError
                    except (TypeError, ValueError, json.JSONDecodeError):
                        return run_result(AgentRunStatus.FAILED, error_code="invalid_tool_arguments")
                    parsed_calls.append(ToolCall(call_id, function.get("name", ""), arguments))

                async def run_tool(call: ToolCall) -> ToolCall:
                    spec: dict[str, Any] = {"id": call.call_id, "name": call.name, "arguments": call.arguments}
                    if call.context is not None:
                        spec["context"] = call.context
                    try:
                        result = await runtime.execute_tool(spec)
                    except Exception:
                        call.state = CallState.FAILED
                        call.result = {"status": "failed", "error_code": "tool_execution_failed"}
                        return call
                    call.result = result
                    call.state = CallState.COMPLETED
                    return call

                identity = (runtime.wal_identity_factory(model_turn, parsed_calls[0].call_id)
                            if runtime.wal_identity_factory is not None and parsed_calls
                            else ToolWalIdentity(runtime.conversation_id, runtime.turn_id, model_turn, "", runtime.worker_run_id))
                runtime.messages.append(message)
                batch = await execute_batch(
                    parsed_calls, lambda call: run_tool(call), runner=run_tool,
                    context_factory=runtime.tool_context_factory,
                    wal=runtime.tool_wal, wal_identity=identity,
                    assistant_content=message.get("content"),
                )
                if any(call.state is CallState.FAILED for call in batch.calls):
                    return run_result(AgentRunStatus.FAILED, error_code="turn_execution_failed")
                for call in batch.calls:
                    runtime.messages.append({"role": "tool", "tool_call_id": call.call_id, "content": json.dumps(call.result, ensure_ascii=False)})
                    if call.name == "create_investigation" and isinstance(call.result, dict):
                        # The domain handoff is already persisted by its executor;
                        # delivery only records the ReAct checkpoint for this Turn.
                        if call.result.get("investigation_id") is not None:
                            return AgentRunResult(
                                AgentRunStatus.HANDOFF,
                                handoff=dict(call.result),
                                model_turn=model_turn,
                            )
                    if call.name == "ask_user" and isinstance(call.result, dict):
                        receipt = dict(call.result)
                        question = receipt.get("question")
                        if not isinstance(question, str) or not question.strip():
                            question = call.arguments.get("question") if isinstance(call.arguments, dict) else None
                        if not isinstance(question, str) or not question.strip():
                            return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_question_receipt")
                        receipt.setdefault("question", question)
                        return AgentRunResult(
                            AgentRunStatus.HANDOFF,
                            report=question,
                            question_receipt=receipt,
                            model_turn=model_turn,
                        )
                continue
            content = message.get("content")
            deliverable = isinstance(content, str) and bool(content.strip()) and finish not in {"length", "max_tokens"}
            if not deliverable:
                if _has_investigation_material(runtime.messages) or not (isinstance(content, str) and content.strip()):
                    return await _handoff(runtime, model_turn)
                return run_result(AgentRunStatus.NONE, report=content, model_response=response)
            status = AgentRunStatus.REPORT if _has_investigation_material(runtime.messages) else AgentRunStatus.NONE
            return run_result(status, report=content, model_response=response)
    except asyncio.CancelledError:
        raise
    except ModelFailure as exc:
        if exc.code == "context_cancelled":
            raise
        return run_result(AgentRunStatus.FAILED, error_code=exc.code)
    # Unexpected runtime faults (e.g. loss of model admission) belong to the
    # caller's fenced error path, not to normal Agent result delivery.
    return run_result(AgentRunStatus.FAILED, error_code="max_model_turns_exhausted")


def _has_investigation_material(messages: list[dict[str, Any]]) -> bool:
    return any(item.get("role") == "tool" for item in messages)


async def _handoff(runtime: AgentRunInput, model_turn: int) -> AgentRunResult:
    """Make the single permitted no-tools compensation request."""
    response = await runtime.model_call(runtime.messages, [])
    choices = response.get("choices") if isinstance(response, dict) else None
    choice = choices[0] if isinstance(choices, list) and choices else None
    message = choice.get("message") if isinstance(choice, dict) else None
    if not isinstance(message, dict) or choice.get("finish_reason") == "tool_calls":
        return AgentRunResult(AgentRunStatus.FAILED, error_code="tools_returned_when_disabled" if isinstance(message, dict) and choice.get("finish_reason") == "tool_calls" else "handoff_failed", model_turn=model_turn)
    content = message.get("content")
    if not isinstance(content, str) or not content.strip() or choice.get("finish_reason") in {"length", "max_tokens"}:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="handoff_failed", model_turn=model_turn)
    return AgentRunResult(AgentRunStatus.HANDOFF, report=content, model_turn=model_turn)
