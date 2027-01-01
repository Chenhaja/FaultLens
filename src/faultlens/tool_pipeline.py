"""Shared Tool Execution Pipeline lifecycle and validation primitives.

The pipeline owns model-facing admission, logical-call identity, common lifecycle
states, safe failure envelopes, and batch ordering. ``record`` is the synchronous
handoff for each lifecycle boundary to a durable owner. Domain executors retain
authorization, external I/O, business validation, evidence semantics, and domain
settlement/recovery. A deferred call therefore remains ``running`` until that
owner commits its terminal result; cancellation is ``unknown`` because execution
may have reached the external system without a durable result.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import json
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Awaitable, Callable, Literal, Mapping, Sequence

from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.tokens import decode_history_tool_arguments
from faultlens.tool_registry import AgentTool, ExecutionMode, ToolRegistry, ToolSet, finite_json, validate_tool_call


logger = logging.getLogger("faultlens.tool_pipeline")


class CallState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class AgentToolContext:
    """Narrow, per-call resources exposed to an Agent Tool.

    Integrations interpret their own connection and configuration mappings. The
    context intentionally has no Harness, messages, checkpoint, WAL, or view.
    """

    connections: Mapping[str, Any] = field(repr=False)
    integration_config: Mapping[str, Any] = field(repr=False)
    capabilities: Mapping[str, Any] = field(repr=False)


class ToolWalEventKind(str, Enum):
    START = "start"
    RUNNING = "running"
    END = "end"


@dataclass(frozen=True, slots=True)
class ToolWalIdentity:
    conversation_id: str
    turn_id: str
    model_turn: int
    call_id: str
    worker_run_id: str | None = None
    call_index: int | None = None  # Position in the model's batch, not part of logical_key.

    @property
    def logical_key(self) -> tuple[str, str, int, str]:
        return (self.conversation_id, self.turn_id, self.model_turn, self.call_id)

    @property
    def execution_fence(self) -> str | None:
        return self.worker_run_id


@dataclass(frozen=True, slots=True)
class ToolExecutionIdentity:
    """The Turn-relative execution position shared by intent and progress adapters."""

    conversation_id: str
    turn_id: str
    attempt_id: str
    worker_run_id: str
    assistant_step_seq: int
    call_index: int
    call_id: str = field(repr=False)


ToolDispatch = Callable[[ToolExecutionIdentity, str], None]
ToolProgressStatus = Literal["running", "completed", "failed", "unknown", "not_executed"]


def _unchanged_display(value: Any, policy: SensitivePolicy) -> bool:
    try:
        safe, count = policy.process(value)
        return count == 0 and safe == value
    except SensitiveFailure:
        return False


def safe_tool_display_name(name: str, policy: SensitivePolicy) -> str | None:
    """Reject labels modified by the active deployment policy, rather than clipping a secret."""
    bounded = name[:96]
    if _unchanged_display(name, policy) and (bounded == name or _unchanged_display(bounded, policy)):
        return bounded
    generic = "工具调用"
    return generic if _unchanged_display(generic, policy) else None


def safe_tool_input_preview(preview: dict[str, str], policy: SensitivePolicy) -> dict[str, str]:
    return {key: value for key, value in preview.items() if _unchanged_display({key: value}, policy)}


@dataclass(frozen=True, slots=True)
class ToolDisplay:
    name: str | None
    input_preview: Mapping[str, str]

    @classmethod
    def from_tool(cls, tool: AgentTool, arguments: Any, policy: SensitivePolicy) -> ToolDisplay:
        # Only fixed public choices are displayed. Arbitrary strings, nested
        # arguments, identifiers and query text never reach a display adapter.
        preview = {
            key: value for key, choices in tool.public_input_choices[:4]
            if len(key) <= 40 and isinstance(arguments, dict)
            and isinstance(value := arguments.get(key), str) and len(value) <= 40 and value in choices
        }
        # Bound serialized bytes including multibyte characters/JSON escaping.
        if len(json.dumps(preview, ensure_ascii=False).encode("utf-8")) > 512:
            preview = {}
        label = tool.display_name or tool.name.replace("_", " ")
        return cls(safe_tool_display_name(label, policy), safe_tool_input_preview(preview, policy))


RecordToolProgress = Callable[[ToolExecutionIdentity, int, str, ToolProgressStatus, ToolDisplay | None], None]
ToolProgressRecorder = Callable[[ToolExecutionIdentity, int, str, ToolProgressStatus, ToolDisplay | None], Awaitable[None]]


def notify_tool_dispatch(
    wal: ToolDispatch, progress: RecordToolProgress, call: ToolCall, tool: AgentTool, policy: SensitivePolicy,
) -> None:
    """Fan out tool.started at actual admission, isolating each adapter."""
    call.dispatched = True
    if call.execution_identity is None or call.identity is None:
        return
    try:
        wal(call.execution_identity, call.name)
    except Exception:
        # Exception messages and call arguments can contain private material.
        logger.warning("Tool intent persistence failed", extra={"event": "tool_intent_persistence_failed",
                                                                 "turn_id": call.execution_identity.turn_id})
    try:
        call.display = ToolDisplay.from_tool(tool, call.arguments, policy)
        progress(call.execution_identity, call.identity.model_turn, call.name, "running", call.display)
    except Exception:
        _warn_tool_progress(call.execution_identity)


@dataclass(frozen=True, slots=True)
class ToolWalCallSpec:
    call_id: str
    tool_name: str
    arguments: Any


@dataclass(frozen=True, slots=True)
class ToolWalEvent:
    """Best-effort recovery record, not proof that an external call did or did not run."""

    kind: ToolWalEventKind
    identity: ToolWalIdentity
    tool_name: str
    state: CallState | None = None
    result: Any = None
    calls: tuple[ToolWalCallSpec, ...] = ()
    assistant_content: str | None = None

    @property
    def call_ids(self) -> tuple[str, ...]:
        return tuple(call.call_id for call in self.calls)


@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: Any
    mode: ExecutionMode = ExecutionMode.SERIAL
    context: AgentToolContext | None = None
    state: CallState = CallState.PENDING
    result: Any = None
    error: str | None = None
    identity: ToolWalIdentity | None = None
    execution_identity: ToolExecutionIdentity | None = None
    dispatched: bool = False
    display: ToolDisplay | None = None


def _warn_tool_progress(identity: ToolExecutionIdentity) -> None:
    logger.warning("Tool progress persistence failed", extra={"event": "tool_progress_persistence_failed",
                                                               "turn_id": identity.turn_id})


async def _notify_tool_finished(recorder: ToolProgressRecorder | None, call: ToolCall) -> None:
    if recorder is None or call.execution_identity is None or call.identity is None:
        return
    outcome = call.result.get("status") if isinstance(call.result, dict) else None
    status: ToolProgressStatus
    if not call.dispatched:
        # A domain-valid request might still be ineligible at the last-use fence.
        status = "not_executed"
    elif call.state is CallState.UNKNOWN or outcome in ("unknown", "cancelled", "temporary"):
        status = "unknown"
    elif call.state is CallState.FAILED or outcome in ("denied", "rejected", "failed"):
        status = "failed"
    else:
        status = "completed"
    try:
        await recorder(call.execution_identity, call.identity.model_turn, call.name, status,
                       call.display if call.dispatched else None)
    except Exception:
        _warn_tool_progress(call.execution_identity)


class _MalformedToolArguments(dict[str, str]):
    """An admission rejection that still has a safe JSON identity for WAL."""


def prepare_model_tool_batch(
    raw_calls: Any, execution_mode: Callable[[str], ExecutionMode] | None,
) -> tuple[list[ToolCall], list[dict[str, Any]]]:
    """Prepare calls and their replayable history before any WAL or execution.

    Call identity is batch-critical. Arguments that cannot be represented in
    tool history become a safe rejection marker for admission, never raw WAL.
    """
    if not isinstance(raw_calls, list) or not raw_calls:
        raise ValueError("invalid tool call batch")
    calls: list[ToolCall] = []
    history: list[dict[str, Any]] = []
    ids: set[str] = set()
    for raw_call in raw_calls:
        if not isinstance(raw_call, dict) or not isinstance((function := raw_call.get("function")), dict):
            raise ValueError("invalid tool call identity")
        call_id = raw_call.get("id")
        name = function.get("name")
        if not isinstance(call_id, str) or not call_id or call_id in ids or not isinstance(name, str) or not name:
            raise ValueError("invalid tool call identity")
        ids.add(call_id)
        raw = function.get("arguments", "{}")
        try:
            if not isinstance(raw, str) or "\x00" in raw:
                raise ValueError
            raw.encode("utf-8")
            args = decode_history_tool_arguments(raw)
            encode_tool_result(args)
        except (ValueError, RecursionError):
            # Keep the existing mapping receipt fingerprint representation.
            payload = raw.encode("utf-8", errors="surrogatepass") if isinstance(raw, str) else b""
            args = _MalformedToolArguments(invalid_arguments_digest=hashlib.sha256(payload).hexdigest())
            raw = json.dumps(args)
        mode = execution_mode(name) if execution_mode is not None else ExecutionMode.SERIAL
        calls.append(ToolCall(call_id, name, args, mode=mode))
        history.append({**raw_call, "function": {**function, "arguments": raw}})
    return calls, history


def invalid_arguments_result() -> dict[str, str]:
    return {"status": "failed", "error_code": "invalid_arguments"}


def is_invalid_arguments_result(value: Any) -> bool:
    return isinstance(value, dict) and value == invalid_arguments_result()


@dataclass(frozen=True)
class PipelineResult:
    calls: tuple[ToolCall, ...]


@dataclass(frozen=True, slots=True)
class ToolBatchIdentity:
    conversation_id: str
    turn_id: str
    model_turn: int


AfterBatch = Callable[[ToolBatchIdentity, PipelineResult], None]


class ToolHookAction(str, Enum):
    """The only active decision a per-call hook may make."""

    INTERCEPT = "intercept"


@dataclass(frozen=True, slots=True)
class ToolHookDecision:
    """A hook's explicit, safe result for one call.

    ``None`` from a hook means observe and continue.  An intercept is a
    deliberate tool result and therefore remains distinguishable from a hook
    exception (which is a pipeline failure) and from a tool business error
    (which is the tool's own returned result).
    """

    action: ToolHookAction
    result: Any = None
    state: CallState = CallState.COMPLETED

    @classmethod
    def intercept(cls, result: Any, *, state: CallState = CallState.COMPLETED) -> "ToolHookDecision":
        if state not in {CallState.COMPLETED, CallState.FAILED, CallState.UNKNOWN}:
            raise ValueError("hook intercept must be terminal")
        return cls(ToolHookAction.INTERCEPT, result, state)


HookDecision = ToolHookDecision
ToolHook = Callable[[ToolCall], Awaitable[ToolHookDecision | None] | ToolHookDecision | None]


@dataclass(frozen=True, slots=True)
class ToolCallHooks:
    """Optional per-call lifecycle hooks owned by the pipeline boundary."""

    before: ToolHook | None = None
    after: ToolHook | None = None


async def _hook_decision(hook: ToolHook | None, call: ToolCall) -> ToolHookDecision | None:
    if hook is None:
        return None
    decision = hook(call)
    if inspect.isawaitable(decision):
        decision = await decision
    if decision is not None and not isinstance(decision, ToolHookDecision):
        raise TypeError("tool hook must return ToolHookDecision or None")
    return decision


def _apply_hook_decision(call: ToolCall, decision: ToolHookDecision) -> None:
    call.result = copy.deepcopy(decision.result)
    call.state = decision.state


async def _run_before_hook(hooks: ToolCallHooks | None, call: ToolCall) -> bool:
    if hooks is None or hooks.before is None:
        return False
    try:
        decision = await _hook_decision(hooks.before, call)
    except asyncio.CancelledError:
        raise
    except Exception:
        call.state = CallState.FAILED
        call.result = {"status": "failed", "error_code": "hook_failed"}
        return True
    if decision is not None:
        _apply_hook_decision(call, decision)
        return True
    return False


async def _run_after_hook(hooks: ToolCallHooks | None, call: ToolCall) -> None:
    if hooks is None or hooks.after is None:
        return
    try:
        decision = await _hook_decision(hooks.after, call)
    except asyncio.CancelledError:
        raise
    except Exception:
        # After hooks are observers by default: a telemetry/instrumentation
        # failure cannot erase an already obtained domain result.
        logger.warning("tool after-hook failed", extra={
            "event": "tool_after_hook_failed", "call_id": call.call_id, "tool_name": call.name,
        })
        return
    if decision is not None:
        _apply_hook_decision(call, decision)


def notify_after_batch(callback: AfterBatch | None, identity: ToolBatchIdentity, batch: PipelineResult) -> None:
    """Notify a synchronous, nonblocking observer of accepted ordered results.

    Observers must treat the supplied batch as read-only and enqueue only the
    material they need. Scheduling failure cannot change tool delivery.
    """
    if callback is None or not batch.calls:
        return
    try:
        callback(identity, batch)
    except Exception:
        logger.warning("After Batch callback failed", extra={
            "event": "after_tool_batch_failed", "turn_id": identity.turn_id, "model_round": identity.model_turn,
        })


@dataclass(frozen=True)
class LifecycleRecord:
    call_id: str
    name: str
    arguments: Any
    state: CallState
    result: Any = None


@dataclass(frozen=True)
class UserProgress:
    """Safe, concise communication around one meaningful logical tool call."""
    rationale: str
    observation: str | None
    next_step: str | None
    user_visible: bool = True


_MECHANICAL_TOOL_SUFFIXES = ("_read_evidence",)
_MEANINGFUL_TOOL_NAMES = {
    "create_investigation", "ask_user", "read_context_message",
    "prometheus_discover", "prometheus_query", "loki_discover",
    "loki_query_logs", "loki_query_stats", "tempo_discover",
    "tempo_search", "tempo_read_trace", "tcp_tls_check", "http_health_check",
}


def user_progress(name: str, result: Any = None) -> UserProgress | None:
    """Build the output contract without exposing arguments, data, or reasoning.

    Mechanical evidence paging and report submission are intentionally silent.
    The returned text is based only on an allowlisted tool name and safe status.
    """
    if name not in _MEANINGFUL_TOOL_NAMES or name.endswith(_MECHANICAL_TOOL_SUFFIXES):
        return None
    labels = {
        "create_investigation": "发起受控调查",
        "ask_user": "请求补充关键信息",
        "read_context_message": "读取用户明确指定的原始上下文",
        "prometheus_discover": "确认 Prometheus 可用的观测范围",
        "prometheus_query": "查询 Prometheus 指标",
        "loki_discover": "确认 Loki 可用的日志范围",
        "loki_query_logs": "查询 Loki 日志",
        "loki_query_stats": "汇总 Loki 日志统计",
        "tempo_discover": "确认 Tempo 可用的调用链范围",
        "tempo_search": "查询 Tempo 调用链",
        "tempo_read_trace": "读取已定位调用链的详情",
        "tcp_tls_check": "执行已获明确授权的 TCP/TLS 检查",
        "http_health_check": "执行已获明确授权的 HTTP 健康检查",
    }
    label = labels[name]
    rationale = f"为了判断当前问题，我将{label}。"
    if result is None:
        return UserProgress(rationale, None, f"完成后我会说明观察到的结果，并决定下一步。")
    if not isinstance(result, dict):
        return UserProgress(rationale, "工具已返回结果。", "下一步将结合该结果与已有上下文继续判断。")
    status = result.get("status")
    if status in {"failed", "denied", "rejected", "cancelled", "unknown"}:
        observation = "这一步未取得可用观测。"
        next_step = "下一步将保留该缺口，并在现有能力范围内继续判断。"
    elif name == "create_investigation" and status == "queued":
        observation = "调查已可靠排队。"
        next_step = "下一步由受控调查继续收集材料，并在完成后提供正式报告。"
    elif result.get("evidence_ids"):
        count = len(result["evidence_ids"]) if isinstance(result["evidence_ids"], list) else 1
        observation = f"已取得 {count} 份观测材料。"
        next_step = "下一步将结合这些材料与已有上下文继续判断。"
    elif name == "ask_user" and status in {"question", "waiting_user"}:
        observation = "需要的补充信息已明确。"
        next_step = (
            "下一步等待你的回答后继续调查。" if status == "waiting_user"
            else "你可以发送普通会话消息来继续调查。"
        )
    else:
        observation = "工具已返回结果。"
        next_step = "下一步将结合该结果与已有上下文继续判断。"
    return UserProgress(rationale, observation, next_step)


Executor = Callable[[ToolCall], Awaitable[Any]]
Recorder = Callable[[LifecycleRecord], None]
Runner = Callable[[ToolCall], Awaitable[ToolCall]]
ToolContextFactory = Callable[[ToolCall], AgentToolContext | Awaitable[AgentToolContext]]
WalRecorder = Callable[[ToolWalEvent], Any]
ToolWalRecorder = WalRecorder


def _wal_call_identity(identity: ToolWalIdentity | None, call: ToolCall, index: int | None = None) -> ToolWalIdentity:
    if identity is None:
        return ToolWalIdentity("", "", 0, call.call_id)
    return ToolWalIdentity(
        identity.conversation_id, identity.turn_id, identity.model_turn, call.call_id,
        identity.worker_run_id, index,
    )


async def _best_effort_wal(
    recorder: WalRecorder | None, kind: ToolWalEventKind, identity: ToolWalIdentity, tool_name: str,
    *, state: CallState | None = None, result: Any = None, calls: Sequence[ToolCall] = (),
    assistant_content: str | None = None,
) -> None:
    if recorder is None:
        return
    try:
        recorded = recorder(ToolWalEvent(
            kind, identity, tool_name, state, copy.deepcopy(result),
            tuple(ToolWalCallSpec(call.call_id, call.name, copy.deepcopy(call.arguments)) for call in calls),
            assistant_content,
        ))
        if inspect.isawaitable(recorded):
            await recorded
    except Exception as exc:
        # Database errors can contain bound payloads. Keep diagnostics metadata-only.
        logger.warning(
            "tool WAL event persistence failed (%s): %s",
            kind.value, type(exc).__name__,
            extra={"event": "tool_wal_persistence_failed", "turn_id": identity.turn_id},
        )


async def _call_wal(
    recorder: WalRecorder | None, kind: ToolWalEventKind, identity: ToolWalIdentity | None, call: ToolCall,
) -> None:
    if recorder is None:
        return
    # Running describes the attempt; a legacy runner still owns its call state.
    state = CallState.RUNNING if kind is ToolWalEventKind.RUNNING else call.state
    if kind is ToolWalEventKind.END and state is CallState.COMPLETED and isinstance(call.result, dict):
        # A returned domain error is still a usable tool message, not a Turn
        # failure. Only the WAL's terminal classification reflects the outcome.
        outcome = call.result.get("status")
        if outcome in ("denied", "rejected", "failed"):
            state = CallState.FAILED
        elif outcome in ("unknown", "cancelled"):
            state = CallState.UNKNOWN
    await _best_effort_wal(
        recorder, kind, call.identity or _wal_call_identity(identity, call), call.name, state=state,
        result=call.result if kind is ToolWalEventKind.END else None,
    )


def _valid(value: Any, schema: Mapping[str, Any]) -> bool:
    kind = schema.get("type")
    if kind == "object":
        if not isinstance(value, dict):
            return False
        required = schema.get("required", [])
        props = schema.get("properties", {})
        if any(key not in value for key in required):
            return False
        if schema.get("additionalProperties") is False and set(value) - set(props):
            return False
        return all(key not in props or _valid(item, props[key]) for key, item in value.items())
    if kind == "array":
        return isinstance(value, list) and all(_valid(item, schema.get("items", {})) for item in value)
    if kind == "string":
        return (
            isinstance(value, str)
            and ("enum" not in schema or value in schema["enum"])
            and ("maxLength" not in schema or len(value) <= schema["maxLength"])
        )
    if kind == "integer":
        return (
            isinstance(value, int) and not isinstance(value, bool)
            and ("minimum" not in schema or value >= schema["minimum"])
            and ("maximum" not in schema or value <= schema["maximum"])
        )
    if kind == "number":
        return (
            isinstance(value, (int, float)) and not isinstance(value, bool)
            and ("minimum" not in schema or value >= schema["minimum"])
            and ("maximum" not in schema or value <= schema["maximum"])
        )
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "null":
        return value is None
    return True


def validate_arguments(registry: ToolRegistry, toolset: ToolSet, name: str, arguments: Any) -> AgentTool:
    if isinstance(arguments, _MalformedToolArguments):
        raise ValueError("invalid tool arguments")
    tool = validate_tool_call(registry, toolset, name, arguments)
    if not tool.schema_validation:
        return tool
    parameters = tool.schema.get("function", {}).get("parameters", {})
    if not _valid(arguments, parameters):
        raise ValueError("invalid tool arguments")
    return tool


class ToolBatchRejected(ValueError):
    """The batch cannot execute safely, independently of per-call arguments."""


class BoundToolPipeline:
    """Select only in-scope, explicitly bound capabilities for new calls.

    A registry declaration is not a runtime binding or a grant. Bind only
    executors that are safe for the invocation scope; a protected executor
    would still need its own current authorization and last-use fences.
    """

    def __init__(self, registry: ToolRegistry, toolset: ToolSet, executors: Mapping[str, Executor]) -> None:
        self._registry = registry
        self._executors = dict(executors)
        self._selected = ToolSet(toolset.name, toolset.tool_names.intersection(self._executors))

    def schemas(self) -> list[Mapping[str, Any]]:
        return self._selected.schemas(self._registry)

    def contains(self, name: str) -> bool:
        return self._selected.contains(name)

    def validate_batch_names(self, names: Sequence[str], advertised: frozenset[str], *, singleton: frozenset[str]) -> None:
        if any(name not in advertised or not self._selected.contains(name) for name in names):
            raise ToolBatchRejected("unsupported_tool_call")
        if len(names) != 1 and any(name in singleton for name in names):
            raise ToolBatchRejected("invalid_tool_arguments")

    def execution_mode(self, name: str) -> ExecutionMode:
        self._selected.require(name)
        return self._registry.get(name).execution_mode

    async def execute(self, call: ToolCall) -> ToolCall:
        async def dispatch(admitted: ToolCall) -> Any:
            return await self._executors[admitted.name](admitted)

        return await execute_call(call, self._registry, self._selected, dispatch)


@dataclass(frozen=True, slots=True)
class TemporaryToolResult:
    """Request-only tool data kept separate from its JSON-safe lifecycle result."""

    metadata: dict[str, Any]
    data: Any = field(repr=False)


@dataclass(frozen=True, slots=True)
class NormalizedToolResult:
    value: Any
    redaction_count: int


def normalize_tool_result(result: Any, process: Callable[[Any], tuple[Any, int]]) -> NormalizedToolResult:
    safe, redaction_count = process(result)
    encode_tool_result(safe)
    return NormalizedToolResult(safe, redaction_count)


def encode_tool_result(result: Any) -> str:
    """Validate the model/persistence JSON representation without changing the domain result."""
    def valid_text(value: Any) -> bool:
        if isinstance(value, dict):
            return all(valid_text(key) and valid_text(child) for key, child in value.items())
        if isinstance(value, list):
            return all(valid_text(child) for child in value)
        return not isinstance(value, str) or "\x00" not in value

    if not finite_json(result) or not valid_text(result):
        raise ValueError("non-JSON tool result")
    encoded = json.dumps(result, ensure_ascii=False, allow_nan=False)
    encoded.encode("utf-8")
    return encoded


def _record(call: ToolCall, recorder: Recorder | None) -> None:
    if recorder is not None:
        recorder(LifecycleRecord(
            call.call_id,
            call.name,
            copy.deepcopy(call.arguments),
            call.state,
            copy.deepcopy(call.result),
        ))


async def execute_call(
    call: ToolCall,
    registry: ToolRegistry,
    toolset: ToolSet,
    executor: Executor,
    *,
    record: Recorder | None = None,
    defer_settlement: bool = False,
    propagate_executor_errors: bool = False,
    wal: WalRecorder | None = None,
    wal_identity: ToolWalIdentity | None = None,
) -> ToolCall:
    """Validate and run one logical call, recording every externally visible state.

    ``defer_settlement`` is used by domain-owned executors: the shared pipeline
    admits and marks a call running, while the domain later commits its safe
    result and asks the persistence boundary to settle the lifecycle.
    ``propagate_executor_errors`` lets durable domain integrations abort the
    investigation on persistence failures after recording a safe envelope;
    expected domain failures should be returned as explicit tool results.
    """
    _record(call, record)
    try:
        validate_arguments(registry, toolset, call.name, call.arguments)
    except (ValueError, TypeError):
        call.state = CallState.FAILED
        call.result = invalid_arguments_result()
        _record(call, record)
        await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
        return call
    call.state = CallState.RUNNING
    _record(call, record)
    await _call_wal(wal, ToolWalEventKind.RUNNING, wal_identity, call)
    try:
        call.result = await executor(call)
        if not defer_settlement:
            call.state = CallState.COMPLETED
    except asyncio.CancelledError:
        call.state = CallState.UNKNOWN
        _record(call, record)
        await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
        raise
    except Exception:
        call.state = CallState.FAILED
        call.result = {"status": "failed", "error_code": "tool_execution_failed"}
        _record(call, record)
        await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
        if propagate_executor_errors:
            raise
        return call
    _record(call, record)
    await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
    return call


async def execute_batch(
    calls: Sequence[ToolCall], executor: Executor, *, concurrency_limit: int = 4,
    runner: Runner | None = None,
    context_factory: ToolContextFactory | None = None,
    hooks: ToolCallHooks | Callable[[ToolCall], ToolCallHooks | None] | None = None,
    wal: WalRecorder | None = None,
    wal_identity: ToolWalIdentity | None = None,
    registry: ToolRegistry | None = None,
    toolset: ToolSet | None = None,
    assistant_content: str | None = None,
    execution_identity: Callable[[int, str], ToolExecutionIdentity] | None = None,
    tool_finished: ToolProgressRecorder | None = None,
) -> PipelineResult:
    """Execute one model-response batch, splitting modes and preserving order.

    ``runner`` lets an integration provide the full admission/lifecycle seam;
    the default runner remains a lightweight executor for domain-neutral callers.
    """
    if concurrency_limit < 1:
        raise ValueError("concurrency_limit must be positive")
    calls = list(calls)
    if any(call.mode is ExecutionMode.CONDITIONAL for call in calls):
        raise ValueError("conditional execution mode is not implemented")
    if wal is not None and calls:
        start_identity = wal_identity or ToolWalIdentity("", "", 0, calls[0].call_id)
        await _best_effort_wal(
            wal, ToolWalEventKind.START, start_identity, "batch", calls=calls, assistant_content=assistant_content,
        )
    semaphore = asyncio.Semaphore(concurrency_limit)

    async def run(call: ToolCall, index: int) -> None:
        try:
            call_hooks = hooks(call) if callable(hooks) and not isinstance(hooks, ToolCallHooks) else hooks
            async with semaphore:
                call.identity = _wal_call_identity(wal_identity, call, index) if wal_identity is not None else None
                if execution_identity is not None:
                    call.execution_identity = execution_identity(index, call.call_id)
                await _call_wal(wal, ToolWalEventKind.RUNNING, wal_identity, call)
                intercepted = await _run_before_hook(call_hooks, call)
                if not intercepted:
                    if context_factory is not None:
                        context = context_factory(call)
                        call.context = await context if inspect.isawaitable(context) else context
                    if runner is not None:
                        await runner(call)
                        if call.state is CallState.RUNNING:
                            call.state = CallState.COMPLETED
                    elif registry is not None and toolset is not None:
                        await execute_call(
                            call, registry, toolset, executor,
                        )
                    else:
                        call.state = CallState.RUNNING
                        call.result = await executor(call)
                        call.state = CallState.COMPLETED
                await _run_after_hook(call_hooks, call)
        except asyncio.CancelledError:
            call.state = CallState.UNKNOWN
            await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
            raise
        except Exception:
            call.state = CallState.FAILED
            call.result = {"status": "failed", "error_code": "tool_execution_failed"}
        await _call_wal(wal, ToolWalEventKind.END, wal_identity, call)
        await _notify_tool_finished(tool_finished, call)

    index = 0
    while index < len(calls):
        concurrent = calls[index].mode == ExecutionMode.CONCURRENT
        end = index + 1
        while end < len(calls) and (calls[end].mode == ExecutionMode.CONCURRENT) == concurrent:
            end += 1
        if concurrent:
            await asyncio.gather(*(run(calls[i], i) for i in range(index, end)))
        else:
            for i in range(index, end):
                await run(calls[i], i)
        index = end
    return PipelineResult(tuple(calls))
