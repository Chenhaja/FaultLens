"""Investigation-owned controls for the retained legacy queue, not ReAct Turns."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens import investigations
from faultlens.config import Settings
from faultlens.model import ModelFailure
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING
from faultlens.tool_pipeline import AgentToolContext, Executor, ToolCall, ToolContextFactory
from faultlens.tool_registry import ToolRegistry


@dataclass(slots=True)
class LegacyControlOutcome:
    """A model result to checkpoint, or a terminal result already committed."""

    tool_result: dict[str, Any]
    committed: bool = False
    supplements: list[dict[str, Any]] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class LegacyInvestigationControls:
    pool: ConnectionPool[Any]
    investigation_id: UUID
    job_id: int
    worker_run_id: UUID

    def bind(
        self, registry: ToolRegistry, model_round: int, assistant_message: dict[str, Any],
        represented: frozenset[str],
    ) -> dict[str, Executor]:
        """Bind only the controls of the current legacy response batch."""
        async def read_original(call: ToolCall) -> LegacyControlOutcome:
            arguments = call.arguments
            if arguments["offset"] < 0:
                raise ModelFailure("invalid_context_read_arguments")
            result = await asyncio.to_thread(
                registry.get(call.name).executor, self.pool, self.investigation_id,
                arguments["message_id"], arguments["offset"],
            )
            self._record_progress(model_round, call, result)
            return LegacyControlOutcome(result)

        async def ask_user(call: ToolCall) -> LegacyControlOutcome:
            arguments = call.arguments
            question, significance = arguments["question"], arguments["missing_information_significance"]
            if not question.strip() or not significance.strip():
                raise ModelFailure("invalid_ask_user_arguments")
            supplements = self._unrepresented_supplements(represented)
            if not supplements:
                outcome = investigations.wait_for_user(
                    self.pool, self.investigation_id, self.job_id, question, significance,
                    assistant_message, call.call_id, worker_run_id=self.worker_run_id,
                )
                if outcome != "supplement_pending":
                    return LegacyControlOutcome({"status": "waiting_user", "question_id": outcome}, committed=True)
                self._record_progress(model_round, call, {"status": "question_deferred"})
                supplements = self._unrepresented_supplements(represented)
                if not supplements:
                    raise ModelFailure("pending_supplement_not_loaded")
            return LegacyControlOutcome(
                {"status": "question_deferred", "reason": "新补充到达，先交由 Agent 纳入判断"},
                supplements=supplements,
            )

        return {"read_context_message": read_original, "ask_user": ask_user}

    def bind_admitted(
        self, registry: ToolRegistry, settings: Settings,
    ) -> tuple[ToolContextFactory, Callable[[int, ToolCall], Awaitable[LegacyControlOutcome | None]]]:
        """Bind mapping separately from controls that defer executor-failure settlement."""
        executor = registry.get(SUBMIT_SERVICE_MAPPING).executor
        connections = {source: url for source, url in (
            ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
        ) if url is not None}

        def context_for(call: ToolCall) -> AgentToolContext:
            return AgentToolContext(connections if call.name == SUBMIT_SERVICE_MAPPING else {}, {}, {})

        async def execute(model_round: int, call: ToolCall) -> LegacyControlOutcome | None:
            if call.name != SUBMIT_SERVICE_MAPPING:
                return None
            result = await asyncio.to_thread(
                executor, self.pool, self.investigation_id, self.job_id, self.worker_run_id, model_round, call,
            )
            return LegacyControlOutcome(result)

        return context_for, execute

    def _unrepresented_supplements(self, represented: frozenset[str]) -> list[dict[str, Any]]:
        return [item for item in investigations.pending_supplement_messages(self.pool, self.investigation_id)
                if str(item["user_message_id"]) not in represented]

    def _record_progress(self, model_round: int, call: ToolCall, result: dict[str, Any]) -> None:
        investigations.record_user_progress(
            self.pool, self.investigation_id, model_round, call.call_id, call.name, result,
            job_id=self.job_id, worker_run_id=self.worker_run_id,
        )
