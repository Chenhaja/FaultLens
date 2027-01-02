"""Model requests for independently queued legacy investigations, not ReAct Turns."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from contextlib import suppress
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens import investigations
from faultlens.config import Settings
from faultlens.context import protocol_messages
from faultlens.model import ModelFailure, validate_response
from faultlens.persistence.postgres.legacy_investigation_gate import legacy_investigation_model_admission
from faultlens.safety import SensitiveFailure, SensitivePolicy


@dataclass(slots=True)
class LegacyInvestigationModel:
    pool: ConnectionPool[Any]
    investigation_id: UUID
    job_id: int
    worker_run_id: UUID
    settings: Settings
    policy: SensitivePolicy
    complete: Callable[..., Coroutine[Any, Any, dict[str, Any]]]

    async def request(self, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        """Schedule under the row lock; release it before waiting on the model."""
        calling: asyncio.Task[dict[str, Any]] | None = None
        try:
            with legacy_investigation_model_admission(
                self.pool, self.investigation_id, self.job_id, self.worker_run_id,
            ) as admitted:
                if not admitted:
                    raise ModelFailure("investigation_not_running")
                calling = asyncio.create_task(self.complete(self.settings, messages, tools=tools))
            while True:
                done, _ = await asyncio.wait({calling}, timeout=0.05)
                if investigations.is_cancelled(self.pool, self.investigation_id):
                    raise ModelFailure("investigation_cancelled")
                if done:
                    return await calling
        finally:
            if calling is not None:
                if not calling.done():
                    calling.cancel()
                with suppress(asyncio.CancelledError):
                    await calling

    async def summarize(self, prompt: list[dict[str, Any]]) -> dict[str, Any]:
        """Use the same admission and cancellation path for a tool-free summary."""
        try:
            response = await self.request(protocol_messages(prompt))
            response, _ = self.policy.process(response)
            return validate_response(response)
        except SensitiveFailure as exc:
            raise ModelFailure("sensitive_processing_failed") from exc
