"""Investigation-owned controls for the retained legacy queue, not ReAct Turns."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens import investigations
from faultlens.config import Settings
from faultlens.http_health_spec import HttpHealthFailure
from faultlens.model import ModelFailure
from faultlens.tcp_tls import TcpTlsFailure
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING
from faultlens.tool_pipeline import AgentToolContext, Executor, ToolCall, ToolContextFactory
from faultlens.tool_registry import ToolRegistry


@dataclass(slots=True)
class LegacyControlOutcome:
    """A model result to checkpoint, or a terminal result already committed."""

    tool_result: dict[str, Any]
    committed: bool = False
    supplements: list[dict[str, Any]] = field(default_factory=list)
    discarded: bool = False
    after_checkpoint: Callable[[], None] | None = None


def probe_lifecycle_completion(call: ToolCall) -> tuple[str, dict[str, Any]] | None:
    """Map a safely returned probe result onto the legacy durable lifecycle."""
    if call.name not in {"tcp_tls_check", "http_health_check"} or call.state.value != "running":
        return None
    result = call.result if isinstance(call.result, dict) else {"status": "failed", "error_code": "tool_execution_failed"}
    state = "failed" if result.get("status") in {"failed", "denied", "rejected"} else "completed"
    return state, result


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

    def bind_probes(
        self, registry: ToolRegistry, model_round: int, *, observations_allowed: bool,
    ) -> tuple[ToolContextFactory, dict[str, Executor]]:
        """Bind only the existing legacy probe executors to this investigation attempt."""
        operations = {
            "tcp_tls_check": partial(
                self._run_probe, registry.get("tcp_tls_check").executor, model_round,
                "invalid_tcp_tls_arguments", TcpTlsFailure, ("host", "port", "tls"),
                investigations.saved_tcp_tls_result, investigations.record_tcp_tls_evidence,
            ),
            "http_health_check": partial(
                self._run_probe, registry.get("http_health_check").executor, model_round,
                "invalid_http_health_arguments", HttpHealthFailure, ("fingerprint",),
                investigations.saved_http_health_result, investigations.record_http_health_evidence,
                progress_after_checkpoint=True,
            ),
        }

        def context_for(call: ToolCall) -> AgentToolContext:
            return AgentToolContext({}, {}, {"legacy_probe": operations[call.name]})

        async def execute(call: ToolCall) -> LegacyControlOutcome:
            operation = call.context.capabilities.get("legacy_probe") if call.context else None
            if not observations_allowed or operation is None:
                raise ModelFailure("observation_not_allowed")
            return await operation(call)

        return context_for, dict.fromkeys(operations, execute)

    async def _run_probe(
        self, executor: Callable[..., dict[str, Any]], model_round: int, argument_error: str,
        failure: type[TcpTlsFailure] | type[HttpHealthFailure], fields: tuple[str, ...],
        load_saved: Callable[..., dict[str, Any] | None], save_evidence: Callable[..., str],
        call: ToolCall, *, progress_after_checkpoint: bool = False,
    ) -> LegacyControlOutcome:
        # Structural validation already ran at pipeline admission. Legacy recovery
        # must use the saved logical outcome before considering a new dispatch.
        arguments = call.arguments
        try:
            authorization_id = UUID(arguments["authorization_id"])
        except ValueError:
            raise ModelFailure(argument_error) from None
        if investigations.is_cancelled(self.pool, self.investigation_id):
            return LegacyControlOutcome({}, discarded=True)
        identity = (self.pool, self.investigation_id, call.call_id, arguments)
        result = await asyncio.to_thread(load_saved, *identity, model_round=model_round)
        if result is None:
            try:
                result = await asyncio.to_thread(
                    executor, self.pool, self.investigation_id, authorization_id,
                    *(arguments[field] for field in fields), model_round=model_round,
                    call_id=call.call_id, worker_run_id=self.worker_run_id,
                )
            except failure as exc:
                if exc.code in {"operation_in_progress", "worker_owner_lost", "call_identity_conflict"}:
                    raise
                result = {"status": "denied", "error_code": exc.code, "network_view": "worker",
                          **{field: arguments[field] for field in fields if field != "fingerprint"}}
        evidence_id = await asyncio.to_thread(save_evidence, *identity, result, model_round=model_round)
        if not await asyncio.to_thread(
            investigations.execution_owner_active, self.pool, self.investigation_id, self.job_id, self.worker_run_id,
        ):
            return LegacyControlOutcome({}, discarded=True)
        result = {key: value for key, value in result.items() if key not in {"body", "response_body"}}
        result["evidence_ids"] = [evidence_id]
        progress = partial(self._record_progress, model_round, call, result)
        if progress_after_checkpoint:
            return LegacyControlOutcome(result, after_checkpoint=progress)
        if investigations.is_cancelled(self.pool, self.investigation_id):
            return LegacyControlOutcome({}, discarded=True)
        progress()
        return LegacyControlOutcome(result)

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
