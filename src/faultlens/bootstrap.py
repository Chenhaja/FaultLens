"""Wire the concrete adapters for the existing conversation Worker path."""
from __future__ import annotations

from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any
from uuid import UUID

from procrastinate.tasks import Task
from psycopg_pool import ConnectionPool

from faultlens.config import Settings
from faultlens.context.request import ConversationContextPreparerAdapter
from faultlens.harness import ClaimedTurnInput
from faultlens.llm.response import prepare_turn_response
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository
from faultlens.persistence.postgres.turn_gate import PostgresTurnGate
from faultlens.safety import SensitivePolicy
from faultlens.tool_registry import CHAT_TOOLSET, ToolRegistry
from faultlens.tools.legacy_handoff import LegacyInvestigationHandoff, validate_legacy_handoff_response


def assemble_claimed_turn(
    *, pool: ConnectionPool[Any], settings: Settings, policy: SensitivePolicy, registry: ToolRegistry,
    conversation_id: UUID, turn_id: str, attempt_id: UUID, worker_run_id: UUID,
    investigation_task: Task[Any, Any, Any],
    complete: Callable[..., Coroutine[Any, Any, dict[str, Any]]],
    owned: Callable[[Any, str, UUID], dict[str, Any] | None],
    settle_cancel: Callable[[str, UUID], None],
    publish_validated: Callable[[str], None],
) -> ClaimedTurnInput:
    conversation_id = UUID(str(conversation_id))
    turn_uuid = UUID(turn_id)
    store = PostgresConversationRepository(pool, conversation_id, turn_uuid, attempt_id, worker_run_id)

    def prepare_response(response: dict[str, Any]) -> tuple[dict[str, Any], int]:
        safe_response, count = prepare_turn_response(policy, response)
        validate_legacy_handoff_response(safe_response)
        return safe_response, count

    return ClaimedTurnInput(
        conversation_id=str(conversation_id),
        turn_id=turn_id,
        context=store,
        preparer=ConversationContextPreparerAdapter(settings, policy, partial(CHAT_TOOLSET.schemas, registry)),
        model=lambda messages, tools: complete(settings, messages, tools=tools),
        prepare_response=prepare_response,
        gate=PostgresTurnGate(pool, turn_id, attempt_id, worker_run_id, owned),
        settle_cancel=partial(settle_cancel, turn_id, attempt_id),
        delivery=store,
        handoff=LegacyInvestigationHandoff(pool, investigation_task, conversation_id, turn_uuid, attempt_id, worker_run_id, registry),
        publish_validated=publish_validated,
    )
