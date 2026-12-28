"""Provider-neutral ReAct loop; Harness owns Turn lifecycle and delivery."""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable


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


ModelCall = Callable[[list[dict[str, Any]], list[dict[str, Any]] | None], Awaitable[dict[str, Any]]]
ToolExecutor = Callable[[dict[str, Any]], Awaitable[Any]]


@dataclass(slots=True)
class AgentRunInput:
    """Narrow runtime capabilities supplied by the Harness."""

    messages: list[dict[str, Any]]
    model_call: ModelCall
    tools: list[dict[str, Any]] | None = None
    execute_tool: ToolExecutor | None = None
    max_model_turns: int = 30


async def react_loop(runtime: AgentRunInput) -> AgentRunResult:
    """Run model/tool steps against Harness-owned in-memory messages."""
    tools = runtime.tools
    try:
        for model_turn in range(runtime.max_model_turns):
            response = await runtime.model_call(runtime.messages, tools)
            choices = response.get("choices") if isinstance(response, dict) else None
            choice = choices[0] if isinstance(choices, list) and choices else None
            message = choice.get("message") if isinstance(choice, dict) else None
            if not isinstance(message, dict):
                return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_model_response")
            finish = choice.get("finish_reason")
            if finish != "tool_calls":
                content = message.get("content")
                if not isinstance(content, str) or not content.strip():
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="empty_turn_result")
                status = AgentRunStatus.REPORT if model_turn else AgentRunStatus.NONE
                return AgentRunResult(status, content)
            calls = message.get("tool_calls")
            if model_turn + 1 == runtime.max_model_turns:
                tools = []
                continue
            if not isinstance(calls, list) or runtime.execute_tool is None:
                return AgentRunResult(AgentRunStatus.FAILED, error_code="tool_execution_unavailable")
            runtime.messages.append(message)
            for call in calls:
                call_id = call.get("id") if isinstance(call, dict) else None
                function = call.get("function") if isinstance(call, dict) else None
                if not isinstance(call_id, str) or not isinstance(function, dict):
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_tool_call")
                try:
                    arguments = json.loads(function.get("arguments", "{}"))
                    if not isinstance(arguments, dict):
                        raise ValueError
                    result = await runtime.execute_tool({"id": call_id, "name": function.get("name"), "arguments": arguments})
                except (TypeError, ValueError, json.JSONDecodeError):
                    return AgentRunResult(AgentRunStatus.FAILED, error_code="invalid_tool_arguments")
                runtime.messages.append({"role": "tool", "tool_call_id": call_id, "content": json.dumps(result, ensure_ascii=False)})
    except asyncio.CancelledError:
        raise
    except Exception:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_execution_failed")
    return AgentRunResult(AgentRunStatus.FAILED, error_code="max_model_turns_exhausted")
