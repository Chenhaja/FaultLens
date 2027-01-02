"""Coordinate model admission and cancellation for the claimed Turn."""
from __future__ import annotations

import asyncio
from contextlib import AbstractContextManager, suppress
from typing import Any, Callable, Coroutine, Protocol

from faultlens.model import ModelFailure


class ModelExecutionGate(Protocol):
    def admit_model(self) -> AbstractContextManager[bool]: ...
    def watch(self) -> AbstractContextManager[str]: ...


async def call_until_stopped(
    gate: ModelExecutionGate,
    call: Callable[[], Coroutine[Any, Any, dict[str, Any]]],
    settle_cancel: Callable[[], None],
) -> dict[str, Any] | None:
    calling: asyncio.Task[dict[str, Any]] | None = None
    try:
        # Task creation stays inside the same admission scope as the final check.
        with gate.admit_model() as admitted:
            if not admitted:
                return None
            calling = asyncio.create_task(call())
        while True:
            done, _ = await asyncio.wait({calling}, timeout=0.05)
            with gate.watch() as status:
                if status == "cancelling":
                    calling.cancel()
                    with suppress(asyncio.CancelledError):
                        await calling
                    settle_cancel()
                    raise ModelFailure("context_cancelled")
                if done:
                    return await calling
    finally:
        if calling is not None and not calling.done():
            calling.cancel()
            with suppress(asyncio.CancelledError):
                await calling
