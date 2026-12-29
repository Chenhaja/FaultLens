"""Wire concrete adapters for one claimed conversation Turn."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.config import Settings
from faultlens.context.report_request import project_no_tool_request
from faultlens.context.request import ConversationContextPreparerAdapter, fit_optional_service_mappings
from faultlens.conversations import read_context_message
from faultlens.harness import ClaimedTurnInput
from faultlens.llm.response import prepare_turn_response
from faultlens.model import ModelFailure
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository
from faultlens.persistence.postgres.service_mapping_context import load_verified_service_mappings
from faultlens.persistence.postgres.turn_gate import PostgresTurnGate
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.tool_registry import ToolRegistry
from faultlens.tools.conversation import ConversationTools


def assemble_claimed_turn(
    *, pool: ConnectionPool[Any], settings: Settings, policy: SensitivePolicy, registry: ToolRegistry,
    conversation_id: UUID, turn_id: str, attempt_id: UUID, worker_run_id: UUID,
    complete: Callable[..., Coroutine[Any, Any, dict[str, Any]]],
    owned: Callable[[Any, str, UUID], dict[str, Any] | None],
    settle_cancel: Callable[[str, UUID], None],
    publish_validated: Callable[[str], None],
) -> ClaimedTurnInput:
    conversation_id = UUID(str(conversation_id))
    store = PostgresConversationRepository(pool, conversation_id, UUID(turn_id), attempt_id, worker_run_id)
    capability = ConversationTools(registry, partial(read_context_message, pool, conversation_id))
    connections = {source: url for source, url in (
        ("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url),
    ) if url is not None}

    async def service_mappings() -> list[dict[str, Any]]:
        return await asyncio.to_thread(load_verified_service_mappings, pool, connections)

    async def execute_tool(call: dict[str, Any]) -> tuple[Any, int]:
        result = await capability.execute(call)
        try:
            return policy.process(result)
        except SensitiveFailure:
            raise ModelFailure("sensitive_processing_failed") from None

    def prepare_response(response: dict[str, Any], tools: list[dict[str, Any]] | None) -> tuple[dict[str, Any], int]:
        safe_response, count = prepare_turn_response(policy, response)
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
    )
