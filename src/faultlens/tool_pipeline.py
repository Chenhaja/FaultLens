"""Shared, domain-neutral Tool Execution Pipeline primitives."""
from __future__ import annotations
import asyncio
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable, Sequence

class CallState(str, Enum):
    PENDING = "pending"; RUNNING = "running"; COMPLETED = "completed"; FAILED = "failed"; UNKNOWN = "unknown"
class ExecutionMode(str, Enum):
    SERIAL = "serial"; CONCURRENT = "concurrent"; CONDITIONAL = "conditional"

@dataclass
class ToolCall:
    call_id: str
    name: str
    arguments: dict[str, Any]
    mode: ExecutionMode = ExecutionMode.SERIAL
    state: CallState = CallState.PENDING
    result: Any = None
    error: str | None = None

@dataclass(frozen=True)
class PipelineResult:
    calls: tuple[ToolCall, ...]

Executor = Callable[[ToolCall], Awaitable[Any]]

async def execute_batch(calls: Sequence[ToolCall], executor: Executor, *, concurrency_limit: int = 4) -> PipelineResult:
    """Execute one model response's batch, preserving input order and partial success."""
    if concurrency_limit < 1:
        raise ValueError("concurrency_limit must be positive")
    calls = list(calls)
    semaphore = asyncio.Semaphore(concurrency_limit)
    async def run(call: ToolCall) -> None:
        call.state = CallState.RUNNING
        try:
            async with semaphore:
                call.result = await executor(call)
            call.state = CallState.COMPLETED
        except asyncio.CancelledError:
            call.state = CallState.UNKNOWN
            raise
        except Exception as exc:
            call.state = CallState.FAILED
            call.error = str(exc)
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
