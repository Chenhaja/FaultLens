"""Wire concrete adapters for one claimed conversation Turn."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any
from uuid import UUID

from psycopg import Error as PostgresError
from psycopg_pool import ConnectionPool, PoolTimeout

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS, Settings
from faultlens.context.evidence_request import (
    EvidenceRef, TemporaryEvidence, project_available_evidence, project_evidence_request,
)
from faultlens.context.request import ConversationContextPreparerAdapter, project_conversation_dialogue
from faultlens.context.supplement_request import supplement_message
from faultlens.conversations import read_context_message
from faultlens.investigations import TURN_PROGRESS_PENDING, record_turn_progress as persist_turn_progress
from faultlens.harness import ClaimedTurnInput
from faultlens.llm.response import prepare_turn_response
from faultlens.model import ModelFailure, complete
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository
from faultlens.persistence.postgres.service_mapping_context import load_verified_service_mappings
from faultlens.persistence.postgres.tool_wal import record_tool_wal
from faultlens.persistence.postgres.turn_evidence import PostgresTurnEvidence, available_evidence
from faultlens.persistence.postgres.turn_gate import PostgresTurnGate
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation
from faultlens.persistence.postgres.turn_recovery import PostgresTurnRecovery, observation_selection_matches
from faultlens.persistence.postgres.turn_service_mapping import PostgresTurnServiceMapping
from faultlens.persistence.postgres.turn_supplements import PostgresTurnSupplements
from faultlens.persistence.postgres.turn_topology import load_historical_turn_topology
from faultlens.recovery import RecoveryRefused, RecoverySnapshot
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING, TurnMappingAccess, submit_turn_mapping
from faultlens.tool_pipeline import AfterBatch, AgentToolContext, ToolCall, ToolContextFactory
from faultlens.tool_registry import CONVERSATION_TOOLSET, ToolRegistry
from faultlens.tools.conversation import ConversationTools
from faultlens.tools.loki import LokiToolConfig, loki_stats_argument_rejection, query_loki
from faultlens.tools.observation import ObservationAccess, ObservationDenied
from faultlens.tools.prometheus import PrometheusToolConfig, prometheus_argument_rejection, query_prometheus
from faultlens.tools.prometheus_discovery import discover_prometheus
from faultlens.tools.saved_evidence import READ_EVIDENCE_TOOLS, read_evidence
from faultlens.tempo import MAX_SEARCH_TRACES
from faultlens.tools.tempo import (
    TempoToolConfig, observe_tempo, tempo_search_argument_rejection, tempo_trace_argument_rejection,
)
from faultlens.topology_refresh_background import BackgroundTopologyRefresh


def _advertised_names(tools: list[dict[str, Any]] | None) -> frozenset[str]:
    return frozenset(tool["function"]["name"] for tool in tools or ())


async def complete_conversation(
    settings: Settings, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    return await complete(settings, messages, tools=tools, defer_tool_arguments=_advertised_names(tools))


def assemble_claimed_turn(
    *, pool: ConnectionPool[Any], settings: Settings, policy: SensitivePolicy, registry: ToolRegistry,
    conversation_id: UUID, turn_id: str, attempt_id: UUID, worker_run_id: UUID,
    complete: Callable[..., Coroutine[Any, Any, dict[str, Any]]],
    owned: Callable[[Any, str, UUID], dict[str, Any] | None],
    settle_cancel: Callable[[str, UUID], None],
    publish_validated: Callable[[str], None],
    recovery_count: int = 0,
    recovering: bool = False,
    after_batch: Callable[[UUID | None], AfterBatch] | None = None,
    topology_refresh: BackgroundTopologyRefresh | None = None,
) -> ClaimedTurnInput:
    conversation_id = UUID(str(conversation_id))
    turn_uuid = UUID(turn_id)
    connections = {source: url for source, url in (
        ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
    ) if url is not None}
    retention_seconds = getattr(settings, "evidence_retention_seconds", DEFAULT_EVIDENCE_RETENTION_SECONDS)
    store = PostgresConversationRepository(pool, conversation_id, turn_uuid, attempt_id, worker_run_id)
    gate = PostgresTurnGate(pool, turn_id, attempt_id, worker_run_id, owned)
    selected: UUID | None = None
    observation: PostgresTurnObservation | None = None
    temporary = TemporaryEvidence()
    prometheus = PrometheusToolConfig.configured(settings)
    tempo = TempoToolConfig.configured(settings)
    loki = LokiToolConfig.configured(settings)
    observation_bindings = {
        "prometheus_discover": (prometheus, discover_prometheus),
        "prometheus_query": (prometheus, query_prometheus),
        "tempo_discover": (tempo, observe_tempo),
        "tempo_search": (tempo, observe_tempo),
        "tempo_read_trace": (tempo, observe_tempo),
        "loki_discover": (loki, query_loki),
        "loki_query_logs": (loki, query_loki),
        "loki_query_stats": (loki, query_loki),
    }
    observation_tools = {name: partial(executor, process=policy.process)
                         for name, (config, executor) in observation_bindings.items() if config is not None}
    observation_sources = {name: name.split("_", 1)[0] for name in observation_bindings} | READ_EVIDENCE_TOOLS
    saved_reads = {name: source for name, source in READ_EVIDENCE_TOOLS.items() if source in connections}
    observation_tools.update({name: partial(read_evidence, settings=settings, process=policy.process)
                              for name in saved_reads})
    capability = ConversationTools(
        registry, partial(read_context_message, pool, conversation_id), policy.process, observation_tools,
        submit_mapping=submit_turn_mapping if connections else None,
    )

    def bind_tool_context(selected_investigation_id: UUID | None) -> ToolContextFactory:
        nonlocal selected, observation
        selected = selected_investigation_id
        observation = PostgresTurnObservation(pool, conversation_id, turn_uuid, attempt_id,
                                              worker_run_id, selected_investigation_id)
        mapping = PostgresTurnServiceMapping(observation, retention_seconds)
        evidence = PostgresTurnEvidence(observation, retention_seconds)

        def context_for(call: ToolCall) -> AgentToolContext:
            if call.name == SUBMIT_SERVICE_MAPPING and connections:
                return AgentToolContext(connections, {}, {SUBMIT_SERVICE_MAPPING: TurnMappingAccess(mapping.settle)})
            source = saved_reads.get(call.name)
            if source is not None:
                return AgentToolContext({source: {"url": connections[source]}}, {}, {"read_saved_evidence": evidence.read})
            config, _ = observation_bindings.get(call.name, (None, None))
            if config is not None:
                return config.context(ObservationAccess(observation.admit, observation.save))
            return AgentToolContext({}, {}, {})

        return context_for

    async def service_mappings() -> list[dict[str, Any]]:
        return await asyncio.to_thread(load_verified_service_mappings, pool, connections)

    async def historical_topology() -> list[dict[str, Any]]:
        try:
            return await asyncio.to_thread(load_historical_turn_topology, pool, conversation_id, turn_uuid, connections["tempo"])
        except (PostgresError, PoolTimeout):
            logging.getLogger(__name__).warning("Historical topology unavailable", extra={
                "event": "historical_turn_topology_unavailable", "turn_id": turn_id,
            })
            return []

    preparer = ConversationContextPreparerAdapter(
        settings, policy, capability.schemas,
        load_service_mappings=service_mappings if connections else None,
        load_historical_topology=historical_topology if "tempo" in connections and settings.allow_egress else None,
    )

    async def execute_tool(call: dict[str, Any]) -> tuple[Any, int]:
        try:
            return await capability.execute(call)
        except SensitiveFailure:
            raise ModelFailure("sensitive_processing_failed") from None

    mapping_tools = frozenset({SUBMIT_SERVICE_MAPPING}) if connections else frozenset()

    def prepare_response(response: dict[str, Any], tools: list[dict[str, Any]] | None) -> tuple[dict[str, Any], int]:
        advertised = _advertised_names(tools)
        safe_response, count = prepare_turn_response(policy, response, defer_tool_arguments=advertised,
                                                     tools_allowed=tools != [])
        if advertised:
            capability.validate_batch(safe_response, advertised)
        return safe_response, count

    def live_evidence(refs: set[EvidenceRef]) -> set[EvidenceRef]:
        # Model task creation shares this transaction with cancellation and
        # availability. No external call runs while the locks are held.
        conn = gate.admission_connection
        if conn is None:
            raise ModelFailure("turn_execution_failed")
        conversation = conn.execute("SELECT active_investigation_id FROM conversations WHERE id=%s",
                                    (conversation_id,)).fetchone()
        if conversation is None or not observation_selection_matches(conn, conversation_id,
                                                                     conversation["active_investigation_id"], selected):
            return set()
        return available_evidence(conn, refs, connections, conversation_id=conversation_id, turn_id=turn_uuid,
                                  selected_investigation_id=selected, retention_seconds=retention_seconds)

    def admit_temporary_evidence() -> None:
        # Recheck even when no retained evidence IDs caused a lookup. Share
        # model admission's transaction; never hold its fences during I/O.
        conn = gate.admission_connection
        if conn is None or observation is None:
            raise ModelFailure("observation_not_allowed")
        try:
            observation.check_admission(conn)
        except ObservationDenied:
            raise ModelFailure("observation_not_allowed") from None

    def model_request(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> Coroutine[Any, Any, dict[str, Any]]:
        pending = temporary.take(admit_temporary_evidence)
        rendered = any(message["role"] == "system" for message in messages)
        request = project_available_evidence(messages, observation_sources, live_evidence, rendered=rendered)

        async def send() -> dict[str, Any]:
            # Fit optional redacted data after leaving SQL admission, just like
            # transport. Only the local claim/availability check fences task creation.
            view = project_evidence_request(settings, request, tools, pending)
            view = preparer.project_historical_topology(view, tools)
            return await complete(settings, project_conversation_dialogue(settings, view, tools), tools=tools)

        return send()

    if topology_refresh is not None and connections and settings.allow_egress and after_batch is None:
        after_batch = partial(topology_refresh.turn_observer, attempt_id=attempt_id, worker_run_id=worker_run_id,
                              connections=connections)

    def recovered_body_is_safe(body: Any) -> bool:
        try:
            return bool(policy.process(body)[0] == body)
        except SensitiveFailure:
            return False

    def reject_prometheus_arguments(arguments: dict[str, Any]) -> dict[str, Any] | None:
        rejection = prometheus_argument_rejection(registry, arguments)
        if rejection is not None and not recovered_body_is_safe(rejection):
            raise RecoveryRefused
        return rejection

    def reject_loki_stats_arguments(arguments: dict[str, Any]) -> dict[str, Any] | None:
        rejection = loki_stats_argument_rejection(registry, arguments)
        if rejection is not None and not recovered_body_is_safe(rejection):
            raise RecoveryRefused
        return rejection

    def reject_tempo_search_arguments(arguments: dict[str, Any]) -> dict[str, Any] | None:
        rejection = tempo_search_argument_rejection(registry, arguments, max_traces=settings.tempo_max_traces)
        if rejection is not None and not recovered_body_is_safe(rejection):
            raise RecoveryRefused
        return rejection

    def reject_tempo_trace_arguments(arguments: dict[str, Any]) -> dict[str, Any] | None:
        rejection = tempo_trace_argument_rejection(registry, arguments)
        if rejection is not None and not recovered_body_is_safe(rejection):
            raise RecoveryRefused
        return rejection

    loki_stats_admitted = (loki is not None and settings.allow_egress
                           and CONVERSATION_TOOLSET.contains("loki_query_stats")
                           and "loki_query_stats" in registry.names())
    tempo_available = tempo is not None and settings.allow_egress and 1 <= settings.tempo_max_traces <= MAX_SEARCH_TRACES
    tempo_search_admitted = (tempo_available and CONVERSATION_TOOLSET.contains("tempo_search")
                             and "tempo_search" in registry.names())
    tempo_trace_admitted = (tempo_available and CONVERSATION_TOOLSET.contains("tempo_read_trace")
                            and "tempo_read_trace" in registry.names())
    recovery = PostgresTurnRecovery(
        pool, conversation_id, turn_uuid, attempt_id, worker_run_id, evidence_retention_seconds=retention_seconds,
        prometheus_connection_id=(settings.prometheus_url
                                  if settings.prometheus_url is not None and settings.allow_egress else None),
        prometheus_argument_rejection=reject_prometheus_arguments if recovering else None,
        loki_stats_connection_id=settings.loki_url if loki_stats_admitted else None,
        loki_stats_argument_rejection=reject_loki_stats_arguments if recovering and loki_stats_admitted else None,
        tempo_search_connection_id=settings.tempo_url if tempo_search_admitted else None,
        tempo_search_argument_rejection=reject_tempo_search_arguments if recovering and tempo_search_admitted else None,
        tempo_trace_connection_id=settings.tempo_url if tempo_trace_admitted else None,
        tempo_trace_argument_rejection=reject_tempo_trace_arguments if recovering and tempo_trace_admitted else None,
    )

    async def replay_prometheus(call: ToolCall) -> tuple[Any, int]:
        # No legacy/global fallback and no generic dispatch of the saved tool.
        # The current tool pipeline validates the request and applies the
        # configured observation admission, limits and durable evidence save.
        if call.name != "prometheus_query" or prometheus is None or observation is None:
            raise RecoveryRefused
        context = prometheus.context(ObservationAccess(observation.admit, observation.save), retry_transport=False)
        return await execute_tool({"id": call.call_id, "name": "prometheus_query", "arguments": call.arguments,
                                   "identity": call.identity, "context": context})

    async def replay_loki_stats(call: ToolCall) -> tuple[Any, int]:
        if call.name != "loki_query_stats" or not loki_stats_admitted or loki is None or observation is None:
            raise RecoveryRefused
        context = loki.context(ObservationAccess(observation.admit, observation.save), retry_transport=False)
        return await execute_tool({"id": call.call_id, "name": "loki_query_stats", "arguments": call.arguments,
                                   "identity": call.identity, "context": context})

    async def replay_tempo(call: ToolCall) -> tuple[Any, int]:
        admitted = ((call.name == "tempo_search" and tempo_search_admitted)
                    or (call.name == "tempo_read_trace" and tempo_trace_admitted))
        if not admitted or tempo is None or observation is None:
            raise RecoveryRefused
        context = tempo.context(ObservationAccess(observation.admit, observation.save), retry_transport=False)
        return await execute_tool({"id": call.call_id, "name": call.name, "arguments": call.arguments,
                                   "identity": call.identity, "context": context})

    replays = {}
    if recovering:
        if recovery.prometheus_connection_id:
            replays["prometheus_query"] = replay_prometheus
        if loki_stats_admitted:
            replays["loki_query_stats"] = replay_loki_stats
        if tempo_search_admitted:
            replays["tempo_search"] = replay_tempo
        if tempo_trace_admitted:
            replays["tempo_read_trace"] = replay_tempo

    def check_recovered_material(snapshot: RecoverySnapshot) -> bool:
        # Refuse proofs whose saved model-visible material is no longer safe
        # under current deployment rules; rewriting could change call identity.
        assert snapshot.frontier is not None
        return all(recovered_body_is_safe(body) for body in (
            snapshot.frontier.messages, [receipt.result for receipt in (*snapshot.wal, *snapshot.domain_receipts)],
        ))

    def check_recovery_model_admission(snapshot: RecoverySnapshot) -> None:
        conn = gate.admission_connection
        if conn is None:
            raise RecoveryRefused
        recovery.check_model_admission(conn, snapshot)

    record_recovery = not recovering and (
        "prometheus_query" in observation_tools or loki_stats_admitted or tempo_search_admitted or tempo_trace_admitted
    )

    def record_progress(tool_name: str, result: Any = TURN_PROGRESS_PENDING) -> None:
        if isinstance(pool, ConnectionPool):
            persist_turn_progress(pool, turn_uuid, attempt_id, worker_run_id, tool_name, result)

    return ClaimedTurnInput(
        conversation_id=str(conversation_id),
        turn_id=turn_id,
        context=store,
        preparer=preparer,
        model=model_request,
        prepare_response=prepare_response,
        gate=gate,
        settle_cancel=partial(settle_cancel, turn_id, attempt_id),
        delivery=store,
        execute_tool=execute_tool,
        publish_validated=publish_validated,
        bind_tool_context=bind_tool_context,
        tool_wal=lambda event: asyncio.to_thread(record_tool_wal, pool, event, attempt_id=attempt_id),
        record_turn_progress=record_progress,
        worker_run_id=str(worker_run_id),
        recovery_count=recovery_count,
        tool_execution_mode=capability.execution_mode,
        tool_concurrency=getattr(settings, "conversation_concurrency", 4),
        non_investigative_tools=mapping_tools | {"ask_user"},
        recovery_frontier=recovery if record_recovery else None,
        recovery_source=recovery if recovering else None,
        replay_read_only=replays or None,
        check_recovered_material=check_recovered_material if recovering else None,
        check_recovery_model_admission=check_recovery_model_admission if recovering else None,
        bind_after_batch=after_batch,
        stage_temporary_result=temporary.stage,
        supplements=PostgresTurnSupplements(
            pool, conversation_id, turn_uuid, attempt_id, worker_run_id,
            lambda: gate.admission_connection,
        ) if not recovering else None,
        prepare_supplement_message=partial(supplement_message, policy),
    )
