"""Coordinate model admission and cancellation for the claimed Turn."""
from __future__ import annotations

import asyncio
from contextlib import AbstractContextManager, suppress
from typing import Any, Callable, Coroutine, Protocol, TypeVar

from faultlens.model import ModelFailure


class ModelExecutionGate(Protocol):
    def admit_model(self) -> AbstractContextManager[bool]: ...
    def watch(self) -> AbstractContextManager[str]: ...


T = TypeVar("T")


async def call_until_stopped(
    gate: ModelExecutionGate,
    call: Callable[[], Coroutine[Any, Any, T]],
    settle_cancel: Callable[[], None],
    *,
    join_on_cancel: bool = False,
) -> T | None:
    calling: asyncio.Task[T] | None = None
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
                    if join_on_cancel:
                        # A synchronous observation may already be running in
                        # an executor thread. Cancelling its asyncio wrapper
                        # does not stop that work; join it before settling the
                        # Turn so an admitted late result can be audited.
                        try:
                            try:
                                await calling
                            except asyncio.CancelledError:
                                pass
                            except Exception:
                                # Cancellation owns the domain outcome even when
                                # the joined adapter reports a late I/O error.
                                pass
                        finally:
                            settle_cancel()
                        raise ModelFailure("context_cancelled")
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
