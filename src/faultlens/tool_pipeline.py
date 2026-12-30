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
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable, Mapping, Sequence

from faultlens.tool_registry import ExecutionMode, ToolRegistry, ToolSet, validate_tool_call


class CallState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    UNKNOWN = "unknown"


@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: Any
    mode: ExecutionMode = ExecutionMode.SERIAL
    state: CallState = CallState.PENDING
    result: Any = None
    error: str | None = None


@dataclass(frozen=True)
class PipelineResult:
    calls: tuple[ToolCall, ...]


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
    elif name == "ask_user" and status == "waiting_user":
        observation = "需要的补充信息已明确。"
        next_step = "下一步等待你的回答后继续调查。"
    else:
        observation = "工具已返回结果。"
        next_step = "下一步将结合该结果与已有上下文继续判断。"
    return UserProgress(rationale, observation, next_step)


Executor = Callable[[ToolCall], Awaitable[Any]]
Recorder = Callable[[LifecycleRecord], None]
Runner = Callable[[ToolCall], Awaitable[ToolCall]]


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


def validate_arguments(registry: ToolRegistry, toolset: ToolSet, name: str, arguments: Any):
    tool = validate_tool_call(registry, toolset, name, arguments)
    if not tool.schema_validation:
        return tool
    parameters = tool.schema.get("function", {}).get("parameters", {})
    if not _valid(arguments, parameters):
        raise ValueError("invalid tool arguments")
    return tool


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
        call.result = {"status": "failed", "error_code": "invalid_arguments"}
        _record(call, record)
        return call
    call.state = CallState.RUNNING
    _record(call, record)
    try:
        call.result = await executor(call)
        if not defer_settlement:
            call.state = CallState.COMPLETED
    except asyncio.CancelledError:
        call.state = CallState.UNKNOWN
        _record(call, record)
        raise
    except Exception:
        call.state = CallState.FAILED
        call.result = {"status": "failed", "error_code": "tool_execution_failed"}
        if propagate_executor_errors:
            _record(call, record)
            raise
    _record(call, record)
    return call


async def execute_batch(
    calls: Sequence[ToolCall], executor: Executor, *, concurrency_limit: int = 4,
    runner: Runner | None = None,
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
    semaphore = asyncio.Semaphore(concurrency_limit)

    async def run(call: ToolCall) -> None:
        try:
            async with semaphore:
                if runner is not None:
                    await runner(call)
                    if call.state is CallState.RUNNING:
                        call.state = CallState.COMPLETED
                else:
                    call.state = CallState.RUNNING
                    call.result = await executor(call)
                    call.state = CallState.COMPLETED
        except asyncio.CancelledError:
            call.state = CallState.UNKNOWN
            raise
        except Exception:
            call.state = CallState.FAILED
            call.result = {"status": "failed", "error_code": "tool_execution_failed"}

    index = 0
    while index < len(calls):
        concurrent = calls[index].mode == ExecutionMode.CONCURRENT
        end = index + 1
        while end < len(calls) and (calls[end].mode == ExecutionMode.CONCURRENT) == concurrent:
            end += 1
        segment = calls[index:end]
        if concurrent:
            await asyncio.gather(*(run(call) for call in segment))
        else:
            for call in segment:
                await run(call)
        index = end
    return PipelineResult(tuple(calls))
