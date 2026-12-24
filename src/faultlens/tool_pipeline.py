"""Shared Tool Execution Pipeline lifecycle and validation primitives."""
from __future__ import annotations

import asyncio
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
        recorder(LifecycleRecord(call.call_id, call.name, dict(call.arguments) if isinstance(call.arguments, dict) else call.arguments, call.state, call.result))


async def execute_call(
    call: ToolCall,
    registry: ToolRegistry,
    toolset: ToolSet,
    executor: Executor,
    *,
    record: Recorder | None = None,
    defer_settlement: bool = False,
) -> ToolCall:
    """Validate and run one logical call, recording every externally visible state.

    ``defer_settlement`` is used by domain-owned executors: the shared pipeline
    admits and marks a call running, while the domain later commits its safe
    result and asks the persistence boundary to settle the lifecycle.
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
