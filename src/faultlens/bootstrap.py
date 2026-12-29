"""Wire concrete adapters for one claimed conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS, Settings
from faultlens.context.report_request import project_no_tool_request
from faultlens.context.request import ConversationContextPreparerAdapter, fit_optional_service_mappings
from faultlens.conversations import read_context_message
from faultlens.harness import ClaimedTurnInput
from faultlens.llm.response import prepare_turn_response
from faultlens.model import ModelFailure, complete
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository
from faultlens.persistence.postgres.service_mapping_context import load_verified_service_mappings
from faultlens.persistence.postgres.tool_wal import record_tool_wal
from faultlens.persistence.postgres.turn_gate import PostgresTurnGate
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation
from faultlens.persistence.postgres.turn_recovery import PostgresTurnRecovery
from faultlens.persistence.postgres.turn_service_mapping import PostgresTurnServiceMapping
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING, TurnMappingAccess, submit_turn_mapping
from faultlens.tool_pipeline import AgentToolContext, ToolCall, ToolContextFactory
from faultlens.tool_registry import ToolRegistry
from faultlens.tools.conversation import ConversationTools
from faultlens.tools.loki import LokiToolConfig, query_loki
from faultlens.tools.observation import ObservationAccess
from faultlens.tools.prometheus import PrometheusToolConfig, query_prometheus
from faultlens.tools.tempo import TempoToolConfig, observe_tempo


async def complete_conversation(
    settings: Settings, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    defer_arguments = any(tool["function"]["name"] == SUBMIT_SERVICE_MAPPING for tool in tools or ())
    return await complete(settings, messages, tools=tools,
                          defer_tool_arguments=frozenset({SUBMIT_SERVICE_MAPPING}) if defer_arguments else frozenset())


def assemble_claimed_turn(
    *, pool: ConnectionPool[Any], settings: Settings, policy: SensitivePolicy, registry: ToolRegistry,
    conversation_id: UUID, turn_id: str, attempt_id: UUID, worker_run_id: UUID,
    complete: Callable[..., Coroutine[Any, Any, dict[str, Any]]],
    owned: Callable[[Any, str, UUID], dict[str, Any] | None],
    settle_cancel: Callable[[str, UUID], None],
    publish_validated: Callable[[str], None],
) -> ClaimedTurnInput:
    conversation_id = UUID(str(conversation_id))
    turn_uuid = UUID(turn_id)
    store = PostgresConversationRepository(pool, conversation_id, turn_uuid, attempt_id, worker_run_id)
    tempo = TempoToolConfig.configured(settings)
    loki = LokiToolConfig.configured(settings)
    observation_bindings = {
        "prometheus_query": (PrometheusToolConfig.configured(settings), query_prometheus),
        "tempo_discover": (tempo, observe_tempo),
        "tempo_search": (tempo, observe_tempo),
        "tempo_read_trace": (tempo, observe_tempo),
        "loki_discover": (loki, query_loki),
        "loki_query_logs": (loki, query_loki),
        "loki_query_stats": (loki, query_loki),
    }
    observation_tools = {name: partial(executor, process=policy.process)
                         for name, (config, executor) in observation_bindings.items() if config is not None}
    connections = {source: url for source, url in (
        ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
    ) if url is not None}
    capability = ConversationTools(
        registry, partial(read_context_message, pool, conversation_id), policy.process, observation_tools,
        submit_mapping=submit_turn_mapping if connections else None,
    )

    def bind_tool_context(selected_investigation_id: UUID | None) -> ToolContextFactory:
        observation = PostgresTurnObservation(pool, conversation_id, turn_uuid, attempt_id,
                                              worker_run_id, selected_investigation_id)
        mapping = PostgresTurnServiceMapping(
            observation, getattr(settings, "evidence_retention_seconds", DEFAULT_EVIDENCE_RETENTION_SECONDS),
        )

        def context_for(call: ToolCall) -> AgentToolContext:
            if call.name == SUBMIT_SERVICE_MAPPING and connections:
                return AgentToolContext(connections, {}, {SUBMIT_SERVICE_MAPPING: TurnMappingAccess(mapping.settle)})
            config, _ = observation_bindings.get(call.name, (None, None))
            if config is not None:
                return config.context(ObservationAccess(observation.admit, observation.save))
            return AgentToolContext({}, {}, {})

        return context_for

    async def service_mappings() -> list[dict[str, Any]]:
        return await asyncio.to_thread(load_verified_service_mappings, pool, connections)

    async def execute_tool(call: dict[str, Any]) -> tuple[Any, int]:
        try:
            return await capability.execute(call)
        except SensitiveFailure:
            raise ModelFailure("sensitive_processing_failed") from None

    mapping_tools = frozenset({SUBMIT_SERVICE_MAPPING}) if connections else frozenset()

    def prepare_response(response: dict[str, Any], tools: list[dict[str, Any]] | None) -> tuple[dict[str, Any], int]:
        safe_response, count = prepare_turn_response(policy, response, defer_tool_arguments=mapping_tools if tools else frozenset())
        if tools:
            capability.validate_batch(safe_response)
        return safe_response, count

    def model_request(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> Coroutine[Any, Any, dict[str, Any]]:
        request = project_no_tool_request(messages) if tools == [] else messages
        if connections:
            request = fit_optional_service_mappings(settings, request, tools)
        return complete(settings, request, tools=tools)

    return ClaimedTurnInput(
        conversation_id=str(conversation_id),
        turn_id=turn_id,
        context=store,
        preparer=ConversationContextPreparerAdapter(
            settings, policy, capability.schemas,
            load_service_mappings=service_mappings if connections else None,
        ),
        model=model_request,
        prepare_response=prepare_response,
        gate=PostgresTurnGate(pool, turn_id, attempt_id, worker_run_id, owned),
        settle_cancel=partial(settle_cancel, turn_id, attempt_id),
        delivery=store,
        execute_tool=execute_tool,
        publish_validated=publish_validated,
        bind_tool_context=bind_tool_context,
        tool_wal=lambda event: asyncio.to_thread(record_tool_wal, pool, event, attempt_id=attempt_id),
        worker_run_id=str(worker_run_id),
        tool_execution_mode=capability.execution_mode,
        tool_concurrency=getattr(settings, "conversation_concurrency", 4),
        non_investigative_tools=mapping_tools,
        # Writes a frontier for the original Harness path only; takeover and
        # Worker/supervisor routing to recover_turn are separate work.
        recovery_frontier=(PostgresTurnRecovery(
            pool, conversation_id, turn_uuid, attempt_id, worker_run_id,
            evidence_retention_seconds=getattr(settings, "evidence_retention_seconds", DEFAULT_EVIDENCE_RETENTION_SECONDS),
            prometheus_connection_id=settings.prometheus_url if settings.allow_egress else None,
        ) if "prometheus_query" in observation_tools else None),
    )
