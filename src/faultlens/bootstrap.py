"""Wire concrete adapters for one claimed conversation Turn."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine
from functools import partial
from typing import Any
from uuid import UUID

from psycopg import Error as PostgresError
from psycopg_pool import ConnectionPool, PoolTimeout

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS, Settings
from faultlens.context.evidence_request import (
    EvidenceRef, TemporaryEvidence, project_available_evidence, project_evidence_request,
)
from faultlens.context.manager import protocol_messages
from faultlens.context.observation_proof import matching_proofs, observation_proof, visible_proofs
from faultlens.context.report_request import project_no_tool_request
from faultlens.context.request import (
    ConversationContextPreparerAdapter, check_request, fit_optional_service_mappings, project_conversation_dialogue,
    render_session_summary, with_retry_continuation,
)
from faultlens.context.session_compaction import SessionCompaction
from faultlens.context.turn_trajectory import authorized_history, disambiguate_replay, observation_connection
from faultlens.conversations import read_context_message
from faultlens.harness import ClaimedTurnInput
from faultlens.llm.response import prepare_turn_response
from faultlens.model import ModelFailure, complete
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository
from faultlens.persistence.postgres.service_mapping_context import load_verified_service_mappings
from faultlens.persistence.postgres.tool_progress import record_locked_tool_progress, record_tool_progress
from faultlens.persistence.postgres.tool_wal import record_locked_tool_intent
from faultlens.persistence.postgres.turn_evidence import PostgresTurnEvidence, available_evidence
from faultlens.persistence.postgres.turn_gate import PostgresTurnGate, lock_live_turn_claim
from faultlens.persistence.postgres.turn_observation import PostgresTurnObservation
from faultlens.persistence.postgres.turn_service_mapping import PostgresTurnServiceMapping
from faultlens.persistence.postgres.turn_topology import load_historical_turn_topology
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.service_mappings import SUBMIT_SERVICE_MAPPING, TurnMappingAccess, submit_turn_mapping, trajectory_mapping_schema
from faultlens.tool_pipeline import (
    AfterBatch, AgentToolContext, PipelineResult, ToolBatchIdentity, ToolCall, ToolContextFactory, ToolWalIdentity,
    notify_tool_dispatch,
)
from faultlens.tool_registry import ToolRegistry
from faultlens.tools.conversation import ConversationTools
from faultlens.tools.loki import LokiToolConfig, query_loki
from faultlens.tools.observation import ObservationAccess, ObservationDenied, ObservationSnapshot
from faultlens.tools.prometheus import PrometheusToolConfig, query_prometheus
from faultlens.tools.prometheus_discovery import discover_prometheus
from faultlens.tools.saved_evidence import READ_EVIDENCE_TOOLS, read_evidence
from faultlens.tools.tempo import TempoToolConfig, observe_tempo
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
    after_batch: Callable[[UUID | None], AfterBatch] | None = None,
    topology_refresh: BackgroundTopologyRefresh | None = None,
    display_independent: bool = False,
    archive_tool_history: bool = False,
) -> ClaimedTurnInput:
    conversation_id = UUID(str(conversation_id))
    turn_uuid = UUID(turn_id)
    connections = {source: url for source, url in (
        ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
    ) if url is not None}
    retention_seconds = getattr(settings, "evidence_retention_seconds", DEFAULT_EVIDENCE_RETENTION_SECONDS)
    store = PostgresConversationRepository(pool, conversation_id, turn_uuid, attempt_id, worker_run_id,
                                           formal_results=display_independent)
    gate = PostgresTurnGate(pool, turn_id, attempt_id, worker_run_id, owned)
    observation: PostgresTurnObservation | None = None
    temporary = None if archive_tool_history else TemporaryEvidence()
    accepted: dict[tuple[str, str, int, str], ObservationSnapshot] = {}
    last_visible: tuple[dict[str, Any], ...] = ()

    def mapping_proof(call: ToolCall, content: str) -> dict[str, Any] | None:
        identity, execution = call.identity, call.execution_identity
        if identity is None or execution is None or (snapshot := accepted.get(identity.logical_key)) is None:
            return None
        return observation_proof(snapshot, turn_id=turn_id, model_turn=identity.model_turn,
                                 step_seq=execution.assistant_step_seq + execution.call_index + 1, body=content)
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

    def project_history(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return authorized_history(messages, sources=observation_sources,
                                  connections=connections if settings.allow_egress else {})

    observation_tags = {name: observation_connection(source, connections[source])
                        for name, source in observation_sources.items()
                        if name in observation_tools and source in connections and settings.allow_egress}
    saved_reads = {} if archive_tool_history else {
        name: source for name, source in READ_EVIDENCE_TOOLS.items() if source in connections
    }
    observation_tools.update({name: partial(read_evidence, settings=settings, process=policy.process)
                              for name in saved_reads})
    def check_local_dispatch(conn: Any) -> None:
        conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
        if lock_live_turn_claim(conn, conversation_id, turn_uuid, attempt_id, worker_run_id) != "running":
            raise ModelFailure("context_cancelled")

    def dispatch_locked(conn: Any, call: ToolCall) -> None:
        notify_tool_dispatch(partial(record_locked_tool_intent, conn), partial(record_locked_tool_progress, conn),
                             call, registry.get(call.name), policy)

    def dispatch_question(call: ToolCall) -> Any:
        with pool.connection() as conn:
            check_local_dispatch(conn)
            dispatch_locked(conn, call)
        return registry.get("ask_user").executor(call.arguments, call.call_id)

    def dispatch_message_read(call: ToolCall, message_id: UUID, offset: int) -> dict[str, Any]:
        def admitted(conn: Any) -> None:
            dispatch_locked(conn, call)

        return read_context_message(pool, conversation_id, message_id, offset,
                                    claim=check_local_dispatch, on_dispatch=admitted)

    capability = ConversationTools(
        registry, dispatch_message_read, policy.process, observation_tools,
        submit_mapping=submit_turn_mapping if connections else None, dispatch_question=dispatch_question,
    )

    def bind_tool_context(prior_scope: UUID | None) -> ToolContextFactory:
        nonlocal observation
        observation = PostgresTurnObservation(pool, conversation_id, turn_uuid, attempt_id,
                                              worker_run_id, None if archive_tool_history else prior_scope, display_independent=display_independent)
        mapping = PostgresTurnServiceMapping(
            observation, retention_seconds,
            (lambda source, connection, identifier: matching_proofs(last_visible, source, connection, identifier))
            if archive_tool_history else None,
        )
        evidence = PostgresTurnEvidence(observation, retention_seconds) if saved_reads else None

        def context_for(call: ToolCall) -> AgentToolContext:
            on_dispatch = lambda conn: dispatch_locked(conn, call)
            if call.name == SUBMIT_SERVICE_MAPPING and connections:
                settle = partial(mapping.settle, on_dispatch=on_dispatch)
                return AgentToolContext(connections, {}, {SUBMIT_SERVICE_MAPPING: TurnMappingAccess(settle)})
            source = saved_reads.get(call.name)
            if source is not None and evidence is not None:
                read = partial(evidence.read, on_dispatch=on_dispatch)
                return AgentToolContext({source: {"url": connections[source]}}, {}, {"read_saved_evidence": read})
            config, _ = observation_bindings.get(call.name, (None, None))
            if config is not None:
                attempted_intent = False

                def admit() -> None:
                    nonlocal attempted_intent
                    if attempted_intent:
                        observation.admit()
                    else:
                        attempted_intent = True
                        observation.admit(on_dispatch)

                def accept_live(identity: ToolWalIdentity, snapshot: ObservationSnapshot) -> None:
                    execution = call.execution_identity
                    if (execution is None or execution.attempt_id != str(attempt_id) or call.identity != identity
                            or connections.get(snapshot.source) != snapshot.connection_id
                            or observation_sources.get(call.name) != snapshot.source):
                        raise ObservationDenied("observation_not_allowed")
                    observation.accept_live(identity)
                    accepted[identity.logical_key] = snapshot

                return config.context(ObservationAccess(
                    admit, accept_live if archive_tool_history else observation.save, archive_only=archive_tool_history,
                ))
            return AgentToolContext({}, {}, {})

        return context_for

    async def service_mappings() -> list[dict[str, Any]]:
        return await asyncio.to_thread(load_verified_service_mappings, pool, connections, archive_only=archive_tool_history)

    async def historical_topology() -> list[dict[str, Any]]:
        try:
            return await asyncio.to_thread(
                load_historical_turn_topology, pool, conversation_id, turn_uuid, connections["tempo"],
                display_independent=display_independent,
            )
        except (PostgresError, PoolTimeout):
            logging.getLogger(__name__).warning("Historical topology unavailable", extra={
                "event": "historical_turn_topology_unavailable", "turn_id": turn_id,
            })
            raise ModelFailure("conversation_snapshot_unavailable") from None

    def tool_schemas() -> list[dict[str, Any]]:
        return [trajectory_mapping_schema(schema)
                if archive_tool_history and schema["function"]["name"] == SUBMIT_SERVICE_MAPPING else schema
                for schema in capability.schemas()]

    preparer = ConversationContextPreparerAdapter(
        settings, policy, tool_schemas,
        load_service_mappings=service_mappings if connections else None,
        load_historical_topology=historical_topology if "tempo" in connections and settings.allow_egress else None,
        archive_tool_history=archive_tool_history,
    )

    async def execute_tool(call: dict[str, Any]) -> tuple[Any, int]:
        try:
            result, count = await capability.execute(call)
            if archive_tool_history and call["name"] in observation_bindings and isinstance(result, dict):
                result = {key: value for key, value in result.items() if key != "evidence_ids"}
            return result, count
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
        if observation is None:
            return set()
        try:
            observation.check_admission(conn)
        except ObservationDenied:
            return set()
        return available_evidence(conn, refs, connections, conversation_id=conversation_id, turn_id=turn_uuid,
                                  selected_investigation_id=observation.prior_evidence_scope(conn),
                                  retention_seconds=retention_seconds)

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

    def archive_view(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
        messages = disambiguate_replay(messages)
        if tools == []:
            messages = project_no_tool_request(messages, distinguish_history=True)
        return fit_optional_service_mappings(settings, with_retry_continuation(messages), tools)

    async def compact_request(
        compaction: SessionCompaction, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
        summarize: Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any] | None]],
    ) -> list[dict[str, Any]]:
        return await compaction.prepare_request(
            messages, tools, render_summary=render_session_summary,
            check=lambda candidate, schemas: check_request(settings, archive_view(candidate, schemas), schemas),
            summarize=lambda prompt: preparer.summarize_session(prompt, summarize),
            tool_tokens=settings.token_counter.count_tool_body,
        )

    def model_request(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> Coroutine[Any, Any, dict[str, Any]]:
        if temporary is None:
            # Summarization has no conversation envelope, tools, or authority
            # to add model-visible proof. It uses the same fenced transport.
            if tools == [] and len(messages) == 1:
                return complete(settings, messages, tools=[])

            async def send_archive_request() -> dict[str, Any]:
                nonlocal last_visible
                view = preparer.project_historical_topology(archive_view(messages, tools), tools)
                visible = visible_proofs(view) if tools else ()
                response = await complete(settings, protocol_messages(project_conversation_dialogue(settings, view, tools)),
                                          tools=tools)
                last_visible = visible
                return response

            return send_archive_request()

        pending = temporary.take(admit_temporary_evidence)
        rendered = any(message["role"] == "system" for message in messages)
        request = project_available_evidence(messages, observation_sources, live_evidence, rendered=rendered)

        async def send() -> dict[str, Any]:
            # Fit optional redacted data after leaving SQL admission, just like
            # transport. Only the local claim/availability check fences task creation.
            view = project_evidence_request(settings, request, tools, pending)
            view = preparer.project_historical_topology(view, tools)
            view = protocol_messages(project_conversation_dialogue(settings, disambiguate_replay(view), tools))
            return await complete(settings, view, tools=tools)

        return send()

    if topology_refresh is not None and connections and settings.allow_egress and after_batch is None:
        after_batch = partial(topology_refresh.turn_observer, attempt_id=attempt_id, worker_run_id=worker_run_id,
                              connections=connections, display_independent=display_independent,
                              live_observations=accepted if archive_tool_history else None)

    def bind_batch(selected_id: UUID | None) -> AfterBatch:
        notify = after_batch(selected_id) if after_batch is not None else None

        def finish(identity: ToolBatchIdentity, batch: PipelineResult) -> None:
            try:
                if notify is not None:
                    notify(identity, batch)
            finally:
                # Keep the source payload only until its own batch is encoded
                # and bounded derivation has captured what it needs.
                for call in batch.calls:
                    if call.identity is not None:
                        accepted.pop(call.identity.logical_key, None)

        return finish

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
        tool_finished=lambda *args: asyncio.to_thread(record_tool_progress, pool, *args),
        worker_run_id=str(worker_run_id),
        attempt_id=str(attempt_id),
        tool_execution_mode=capability.execution_mode,
        tool_concurrency=getattr(settings, "conversation_concurrency", 4),
        non_investigative_tools=mapping_tools | {"ask_user"},
        bind_after_batch=bind_batch if archive_tool_history else after_batch,
        stage_temporary_result=temporary.stage if temporary is not None else None,
        session_source=store,
        snapshot_preparer=preparer,
        count_tool_body=settings.token_counter.count_tool_body if archive_tool_history else None,
        observation_proof=mapping_proof if archive_tool_history else None,
        observation_connections=observation_tags if archive_tool_history else {},
        project_history=project_history if archive_tool_history else None,
        compact_request=compact_request if archive_tool_history else None,
    )
