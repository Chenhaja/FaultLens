"""Provider-neutral ReAct loop; Harness owns Turn lifecycle and delivery."""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable

from faultlens.tool_pipeline import (
    AgentToolContext,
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
    """Result of one Turn; failed means undelivered, not Investigation failure."""

    status: AgentRunStatus
    assistant_content: str = ""
    error_code: str | None = None
    question_receipt: dict[str, Any] | None = None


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


async def react_loop(runtime: AgentRunInput) -> AgentRunResult:
    """Run model/tool steps against Harness-owned in-memory messages."""
    tools = runtime.tools
    try:
        for model_turn in range(runtime.max_model_turns):
            request_tools = [] if model_turn + 1 == runtime.max_model_turns else tools
            response = await runtime.model_call(runtime.messages, request_tools)
            choices = response.get("choices") if isinstance(response, dict) else None
            choice = choices[0] if isinstance(choices, list) and choices else None
            message = choice.get("message") if isinstance(choice, dict) else None
            if not isinstance(message, dict):
                return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_model_response")
            finish = choice.get("finish_reason") if isinstance(choice, dict) else None
            if finish == "tool_calls":
                if request_tools == []:
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="tools_returned_when_disabled")
                raw_calls = message.get("tool_calls")
                if not isinstance(raw_calls, list) or runtime.execute_tool is None:
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="tool_execution_unavailable")
                parsed_calls: list[ToolCall] = []
                for raw_call in raw_calls:
                    call_id = raw_call.get("id") if isinstance(raw_call, dict) else None
                    function = raw_call.get("function") if isinstance(raw_call, dict) else None
                    if not isinstance(call_id, str) or not isinstance(function, dict):
                        return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_tool_call")
                    try:
                        arguments = json.loads(function.get("arguments", "{}"))
                        if not isinstance(arguments, dict):
                            raise ValueError
                    except (TypeError, ValueError, json.JSONDecodeError):
                        return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_tool_arguments")
                    parsed_calls.append(ToolCall(call_id, function.get("name", ""), arguments))

                async def run_tool(call: ToolCall) -> ToolCall:
                    try:
                        result = await runtime.execute_tool({"id": call.call_id, "name": call.name, "arguments": call.arguments})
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
                )
                if any(call.state is CallState.FAILED for call in batch.calls):
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_execution_failed")
                for call in batch.calls:
                    runtime.messages.append({"role": "tool", "tool_call_id": call.call_id, "content": json.dumps(call.result, ensure_ascii=False)})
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
                            assistant_content=question,
                            question_receipt=receipt,
                        )
                continue
            content = message.get("content")
            if not isinstance(content, str) or not content.strip():
                if runtime.messages and any(item.get("role") == "tool" for item in runtime.messages):
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="empty_report")
                handoff_response = await runtime.model_call(runtime.messages, [])
                handoff_choices = handoff_response.get("choices") if isinstance(handoff_response, dict) else None
                handoff_choice = handoff_choices[0] if isinstance(handoff_choices, list) and handoff_choices else None
                handoff_finish = handoff_choice.get("finish_reason") if isinstance(handoff_choice, dict) else None
                handoff_message = handoff_choice.get("message") if isinstance(handoff_choice, dict) else None
                if handoff_finish == "tool_calls":
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="tools_returned_when_disabled")
                handoff_content = handoff_message.get("content") if isinstance(handoff_message, dict) else None
                if isinstance(handoff_content, str) and handoff_content.strip():
                    return AgentRunResult(AgentRunStatus.HANDOFF, assistant_content=handoff_content)
                return AgentRunResult(AgentRunStatus.FAILED, error_code="empty_final_content")
            status = AgentRunStatus.REPORT if any(item.get("role") == "tool" for item in runtime.messages) else AgentRunStatus.NONE
            return AgentRunResult(status, assistant_content=content)
    except asyncio.CancelledError:
        raise
    except Exception:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_execution_failed")
    return AgentRunResult(AgentRunStatus.FAILED, error_code="max_model_turns_exhausted")
