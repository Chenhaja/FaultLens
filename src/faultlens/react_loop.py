"""Provider-neutral ReAct loop; Harness owns Turn lifecycle and delivery."""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Awaitable, Callable

from faultlens.model import ModelFailure
from faultlens.context.turn_trajectory import TurnTrajectory, archive_batch
from faultlens.tool_pipeline import (
    AfterBatch,
    CallState,
    TemporaryToolResult,
    ToolBatchIdentity,
    ToolCall,
    ToolContextFactory,
    ToolCallHooks,
    ToolWalIdentity,
    ToolWalRecorder,
    encode_tool_result,
    execute_batch,
    is_invalid_arguments_result,
    notify_after_batch,
    prepare_model_tool_batch, ToolExecutionIdentity, ToolProgressRecorder,
)
from faultlens.tool_registry import ExecutionMode


MAX_MODEL_TURNS = 30
_REPORT_REQUEST = (
    "Tools are unavailable. Write the final investigation report in the assistant response using only available "
    "material. State the scope, impact, evidence and conclusions, alternatives, unknowns, risks, and next steps."
)
_CONTROL_FINAL_REQUEST = (
    "Tools are unavailable. Give a final answer in the assistant response based on the available material. "
    "State any limits on what was verified."
)
_HANDOFF_REQUEST = (
    "The final investigation report could not be delivered. Tools are unavailable. Write a brief handoff "
    "summarizing the available evidence, remaining uncertainties, and the next useful steps."
)
_HANDOFF_FAILURE = "本轮调查未能生成可交付的报告或交接。调查尚未完成，可根据现有结果继续处理。"
_FINAL_ROUND_HANDOFF_FAILURE = "调查已达到最大迭代次数，无法继续执行工具。当前调查尚未完成，请根据已有结果继续处理。"
_UNDELIVERABLE_REPORT_ERRORS = {"invalid_model_response", "response_limit"}
# Transport errors mean compensation was attempted, but do not trigger it
# when they happen on a normal model turn. Admission refusals stay silent.
_HANDOFF_NOTICE_ERRORS = _UNDELIVERABLE_REPORT_ERRORS | {
    "tools_returned_when_disabled", "model_timeout", "model_http_error",
}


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
    model_response: dict[str, Any] | None = None
    model_turn: int = 0
    # Trusted fixed prose only when no-tools report compensation was undeliverable.
    failure_message: str | None = None
    preserve_checkpoint: bool = False

    @property
    def failure_notice(self) -> str | None:
        """Ordinary assistant history only; never a model response or report."""
        if self.status is AgentRunStatus.FAILED and not self.preserve_checkpoint:
            return self.failure_message
        return None

    @property
    def delivery_metadata(self) -> dict[str, Any]:
        """New delivery contract kept separate from the legacy model response."""
        return {
            "status": self.status.value,
            "report": self.report or None,
            "error_code": self.error_code,
            "question_receipt": self.question_receipt,
            "handoff": None,  # Preserve the late-delivery metadata shape.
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
    tool_finished: ToolProgressRecorder | None = None
    wal_identity_factory: Callable[[int, str], ToolWalIdentity] | None = None
    conversation_id: str = ""
    turn_id: str = ""
    worker_run_id: str | None = None
    attempt_id: str | None = None
    model_turn_start: int = 0
    recovery_count: int = 0
    recovered_tool_work: bool = False
    execution_mode: Callable[[str], ExecutionMode] | None = None
    tool_concurrency: int = 4
    before_tool_batch: Callable[[int, list[dict[str, Any]]], Awaitable[None]] | None = None
    tool_hooks: ToolCallHooks | Callable[[ToolCall], ToolCallHooks | None] | None = None
    non_investigative_tools: frozenset[str] = frozenset()
    after_batch: AfterBatch | None = None
    stage_temporary_result: Callable[[dict[str, Any], TemporaryToolResult], None] | None = None
    trajectory: TurnTrajectory | None = None
    turn_seq: int | None = None
    encode_result: Callable[[Any], str] = encode_tool_result
    observation_proof: Callable[[ToolCall, str], dict[str, Any] | None] | None = None
    observation_connections: Mapping[str, str] = field(default_factory=dict)

    @property
    def execution_generation(self) -> tuple[str, int]:
        """Stable ReAct identity; worker identity is intentionally excluded."""
        return self.turn_id, self.recovery_count


async def react_loop(runtime: AgentRunInput) -> AgentRunResult:
    """Run model/tool steps against Harness-owned in-memory messages.

    The final normal model turn is always a tools=[] request.  A non-empty
    assistant正文 after tool work is the report. An undeliverable final report,
    including early empty or truncated prose after tool work, can get one
    tools=[] handoff request; a forbidden tool call cannot.
    """
    tools = runtime.tools
    model_turn = runtime.model_turn_start
    has_investigation_material = runtime.recovered_tool_work
    ran_non_investigative_tool = False
    next_step_seq = 0

    def run_result(status: AgentRunStatus, **kwargs: Any) -> AgentRunResult:
        return AgentRunResult(status, model_turn=model_turn, **kwargs)

    try:
        while model_turn < runtime.max_model_turns:
            model_turn += 1
            final_round = model_turn == runtime.max_model_turns
            request_tools = [] if final_round else tools
            # A standalone control-only Turn may answer but never escalate to
            # a report or compensating Investigation handoff by iteration alone.
            allow_handoff = has_investigation_material or not ran_non_investigative_tool
            request_messages = runtime.messages
            if final_round:
                instruction = _REPORT_REQUEST if allow_handoff else _CONTROL_FINAL_REQUEST
                request_messages = _with_instruction(request_messages, instruction)
            try:
                response = await runtime.model_call(request_messages, request_tools)
            except ModelFailure as exc:
                report_expected = allow_handoff and (final_round or (request_tools == [] and has_investigation_material))
                undeliverable_prose = (
                    has_investigation_material and exc.code == "invalid_model_response"
                    and exc.diagnostics.get("parse_reason") in {"empty_prose", "truncated_prose"}
                )
                if (report_expected and exc.code in _UNDELIVERABLE_REPORT_ERRORS) or undeliverable_prose:
                    return await _handoff(runtime, model_turn)
                raise
            message, finish = _assistant_response(response)
            if request_tools == [] and _returns_tools(message, finish):
                return run_result(AgentRunStatus.FAILED, error_code="tools_returned_when_disabled")
            if message is None:
                if allow_handoff and (final_round or (request_tools == [] and has_investigation_material)):
                    return await _handoff(runtime, model_turn)
                return run_result(AgentRunStatus.FAILED, error_code="invalid_model_response")
            if finish == "tool_calls":
                execute_tool = runtime.execute_tool
                if execute_tool is None:
                    return run_result(AgentRunStatus.FAILED, error_code="tool_execution_unavailable")
                try:
                    calls, history_calls = prepare_model_tool_batch(message.get("tool_calls"), runtime.execution_mode)
                except ValueError:
                    return run_result(AgentRunStatus.FAILED, error_code="invalid_tool_call")

                temporary: dict[str, TemporaryToolResult] = {}

                async def run_tool(call: ToolCall) -> ToolCall:
                    spec: dict[str, Any] = {"id": call.call_id, "name": call.name, "arguments": call.arguments}
                    if call.context is not None:
                        spec["context"] = call.context
                    if runtime.worker_run_id is not None:
                        spec["identity"] = call.identity
                    if call.execution_identity is not None:
                        spec["execution_identity"] = call.execution_identity
                    try:
                        result = await execute_tool(spec)
                    except Exception:
                        call.state = CallState.FAILED
                        call.result = {"status": "failed", "error_code": "tool_execution_failed"}
                        return call
                    finally:
                        call.dispatched |= spec.get("dispatched") is True
                        # Local dispatch updates the validated call; observation
                        # access can also update this original pipeline call.
                        call.display = call.display or spec.get("display")
                    if isinstance(result, TemporaryToolResult):
                        # Only metadata flows through Tool Pipeline hooks and WAL.
                        if runtime.stage_temporary_result is not None:
                            temporary[call.call_id] = result
                        result = result.metadata
                    call.result = result
                    call.state = CallState.COMPLETED
                    return call

                identity = (runtime.wal_identity_factory(model_turn, calls[0].call_id)
                            if runtime.wal_identity_factory is not None
                            else ToolWalIdentity(runtime.conversation_id, runtime.turn_id, model_turn, "", runtime.worker_run_id))
                assistant_step_seq = next_step_seq
                next_step_seq += 1 + len(calls)
                attempt_id, worker_run_id = runtime.attempt_id, runtime.worker_run_id

                def execution_identity(index: int, call_id: str) -> ToolExecutionIdentity:
                    assert attempt_id is not None and worker_run_id is not None
                    return ToolExecutionIdentity(runtime.conversation_id, runtime.turn_id, attempt_id, worker_run_id,
                                                 assistant_step_seq, index, call_id)

                assistant = {"content": None, **message, "tool_calls": history_calls}
                runtime.messages.append(assistant)
                if runtime.before_tool_batch is not None:
                    await runtime.before_tool_batch(model_turn, runtime.messages)
                batch = await execute_batch(
                    calls, run_tool, runner=run_tool,
                    concurrency_limit=runtime.tool_concurrency,
                    context_factory=runtime.tool_context_factory,
                    hooks=runtime.tool_hooks,
                    wal=runtime.tool_wal, wal_identity=identity,
                    assistant_content=message.get("content"),
                    execution_identity=execution_identity if attempt_id is not None and worker_run_id is not None else None,
                    tool_finished=runtime.tool_finished,
                )
                batch_failed = any(call.state is CallState.FAILED for call in batch.calls)
                result_messages = []
                for index, call in enumerate(batch.calls, start=1):
                    body = runtime.encode_result(call.result)
                    tool_message: dict[str, Any] = {"role": "tool", "tool_call_id": call.call_id, "content": body}
                    if runtime.trajectory is not None:
                        if runtime.turn_seq is not None:
                            tool_message["context_position"] = (runtime.turn_seq, assistant_step_seq + index)
                        tool_message["trajectory_position"] = (runtime.turn_id, assistant_step_seq + index)
                        tool_message["trajectory_round"] = model_turn
                        if (tag := runtime.observation_connections.get(call.name)) is not None:
                            tool_message["observation_connection"] = tag
                        if runtime.observation_proof is not None and (proof := runtime.observation_proof(call, body)):
                            tool_message["observation_proof"] = proof
                    if runtime.stage_temporary_result is not None and (pending := temporary.pop(call.call_id, None)) is not None:
                        runtime.stage_temporary_result(tool_message, pending)
                    result_messages.append(tool_message)
                runtime.messages.extend(result_messages)
                if runtime.trajectory is not None:
                    archive_batch(runtime.trajectory, assistant_step_seq, model_turn, assistant, result_messages)
                notify_after_batch(runtime.after_batch, ToolBatchIdentity(runtime.conversation_id, runtime.turn_id, model_turn), batch)
                if batch_failed:
                    return run_result(AgentRunStatus.FAILED, error_code="turn_execution_failed")
                handoff = None
                for call in batch.calls:
                    if call.name == "ask_user":
                        receipt = call.result
                        if is_invalid_arguments_result(receipt):
                            continue  # An admission error is not a question receipt.
                        question = receipt.get("question") if isinstance(receipt, dict) else None
                        question_id = receipt.get("question_id") if isinstance(receipt, dict) else None
                        if (not isinstance(receipt, dict) or receipt.get("status") != "question"
                                or not isinstance(question_id, str) or not question_id.strip()
                                or receipt.get("call_id", call.call_id) != call.call_id
                                or not isinstance(question, str) or not question.strip()):
                            return run_result(AgentRunStatus.FAILED, error_code="invalid_question_receipt")
                        handoff = run_result(AgentRunStatus.HANDOFF, report=question, question_receipt=dict(receipt))
                        break
                if handoff is not None:
                    return handoff
                has_investigation_material |= any(call.name not in runtime.non_investigative_tools for call in batch.calls)
                ran_non_investigative_tool |= any(call.name in runtime.non_investigative_tools for call in batch.calls)
                continue
            content = _completed_text(message, finish)
            if content is None:
                if allow_handoff and (final_round or has_investigation_material or (finish == "stop" and not _returns_tools(message, finish))):
                    return await _handoff(runtime, model_turn)
                return run_result(AgentRunStatus.FAILED, error_code="invalid_model_response")
            status = AgentRunStatus.REPORT if has_investigation_material else AgentRunStatus.NONE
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


def _with_instruction(messages: list[dict[str, Any]], instruction: str) -> list[dict[str, Any]]:
    """Insert request-only guidance among the system layers, not in the checkpoint."""
    system_end = next((index for index, item in enumerate(messages) if item.get("role") != "system"), len(messages))
    return [*messages[:system_end], {"role": "system", "content": instruction}, *messages[system_end:]]


def _assistant_response(response: Any) -> tuple[dict[str, Any] | None, Any]:
    choices = response.get("choices") if isinstance(response, dict) else None
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        return None, None
    choice = choices[0]
    message = choice.get("message")
    return (message if isinstance(message, dict) else None), choice.get("finish_reason")


def _returns_tools(message: dict[str, Any] | None, finish: Any) -> bool:
    return finish in ("tool_calls", "function_call") or bool(message and (message.get("tool_calls") or message.get("function_call")))


def _completed_text(message: dict[str, Any], finish: Any) -> str | None:
    if finish != "stop" or message.get("role") != "assistant" or message.get("refusal") or _returns_tools(message, finish):
        return None
    content = message.get("content")
    return content if isinstance(content, str) and content.strip() else None


async def _handoff(runtime: AgentRunInput, model_turn: int) -> AgentRunResult:
    """Make the single permitted no-tools compensation request."""
    failure_message = _FINAL_ROUND_HANDOFF_FAILURE if model_turn == runtime.max_model_turns else _HANDOFF_FAILURE

    def failed(code: str, *, undeliverable: bool = True) -> AgentRunResult:
        return AgentRunResult(
            AgentRunStatus.FAILED, error_code=code, model_turn=model_turn,
            failure_message=failure_message if undeliverable else None,
        )

    try:
        response = await runtime.model_call(_with_instruction(runtime.messages, _HANDOFF_REQUEST), [])
    except ModelFailure as exc:
        if exc.code == "context_cancelled":
            raise
        return failed(exc.code, undeliverable=exc.code in _HANDOFF_NOTICE_ERRORS)
    message, finish = _assistant_response(response)
    if _returns_tools(message, finish):
        return failed("tools_returned_when_disabled")
    content = _completed_text(message, finish) if message is not None else None
    if content is None:
        return failed("handoff_failed")
    return AgentRunResult(AgentRunStatus.HANDOFF, report=content, model_turn=model_turn)
