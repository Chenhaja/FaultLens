"""Ordinary conversation Turn Harness and narrow capability adapters.

Worker Runtime supplies claim identity and the small capabilities below.  This
module owns one ordinary ReAct Turn: context preparation, model cancellation,
capability assembly, handoff and result delivery.  It deliberately has no queue
or worker-process lifecycle responsibilities.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import json
from typing import Any, Awaitable, Callable, Protocol
from uuid import UUID

from psycopg.types.json import Jsonb

from faultlens.context import prepare_context, protocol_messages
from faultlens.harness import TurnInput, run_turn
from faultlens.investigation_view import deliver_turn
from faultlens.model import ModelFailure, validate_response
from faultlens.prompt import referenced_reports, render_production_request
from faultlens.react_loop import AgentRunInput, AgentRunResult
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.tool_registry import CHAT_TOOLSET, ToolRegistry, validate_tool_call


class ConversationContextSource(Protocol):
    async def load(self) -> "ConversationContext": ...


class ConversationContextPreparer(Protocol):
    async def prepare(
        self, context: "ConversationContext", summarize: Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any]]],
    ) -> "PreparedConversation": ...


class ConversationModelGateway(Protocol):
    async def complete(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any] | None: ...


class ConversationHandoff(Protocol):
    async def create(self, call: dict[str, Any], messages: list[dict[str, Any]], *, sensitive_processed: bool) -> Any: ...


class ConversationDelivery(Protocol):
    async def deliver(self, messages: list[dict[str, Any]], result: AgentRunResult) -> None: ...


@dataclass(slots=True)
class ConversationContext:
    conversation_id: str
    messages: list[dict[str, Any]]
    saved_summary: dict[str, Any] | None
    reference_data: list[dict[str, Any]]
    input_count: int


@dataclass(slots=True)
class PreparedConversation:
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    summary: dict[str, Any] | None
    sensitive_processed: bool


@dataclass(slots=True)
class ConversationTurnInput:
    conversation_id: str
    turn_id: str
    context: ConversationContextSource
    preparer: ConversationContextPreparer
    model: ConversationModelGateway
    delivery: ConversationDelivery
    handoff: ConversationHandoff


class ConversationTurnHarness:
    """Coordinate exactly one ordinary ReAct Turn from narrow capabilities."""

    async def run(self, turn: ConversationTurnInput) -> AgentRunResult:
        context = await turn.context.load()
        prepared = await turn.preparer.prepare(context, lambda messages: turn.model.complete(messages, []))
        run_messages = prepared.messages
        sensitive_processed = prepared.sensitive_processed
        set_summary = getattr(turn.delivery, "set_summary", None)
        if callable(set_summary):
            set_summary(prepared.summary)

        async def model_call(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any]:
            nonlocal sensitive_processed
            response = await turn.model.complete(messages, tools)
            if response is None:
                raise ModelFailure("context_cancelled")
            safe_response, output_count = getattr(turn.model, "process_response", lambda value: (value, 0))(response)
            sensitive_processed = sensitive_processed or output_count > 0
            return validate_response(safe_response)

        async def execute_tool(call: dict[str, Any]) -> Any:
            return await turn.handoff.create(call, run_messages, sensitive_processed=sensitive_processed)

        async def deliver(messages: list[dict[str, Any]], result: AgentRunResult) -> None:
            await turn.delivery.deliver(messages, result)

        return await run_turn(TurnInput(
            run=AgentRunInput(
                run_messages, model_call, tools=prepared.tools, execute_tool=execute_tool,
                conversation_id=turn.conversation_id, turn_id=turn.turn_id,
            ),
            deliver=deliver, turn_id=turn.turn_id,
        ))


class PostgresConversationContext:
    """Load ordinary conversation source records and apply sensitive policy."""

    def __init__(self, pool: Any, conversation_id: UUID, turn_id: str, policy: SensitivePolicy) -> None:
        self.pool, self.conversation_id, self.turn_id, self.policy = pool, conversation_id, turn_id, policy

    async def load(self) -> ConversationContext:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT id,role,content FROM messages WHERE conversation_id=%s ORDER BY seq",
                (self.conversation_id,),
            ).fetchall()
            summary = conn.execute(
                "SELECT context_summary FROM conversations WHERE id=%s", (self.conversation_id,),
            ).fetchone()
            if summary is None:
                raise RuntimeError("处理所属会话缺失")
            referenced = conn.execute(
                "SELECT m.id AS message_id,i.id AS investigation_id,i.status,r.id AS report_id,r.content AS report "
                "FROM turns t JOIN message_investigation_references x ON x.message_id=t.user_message_id "
                "JOIN messages m ON m.id=x.message_id JOIN investigations i ON i.id=x.investigation_id "
                "JOIN investigation_reports r ON r.investigation_id=i.id WHERE t.id=%s ORDER BY x.investigation_id",
                (self.turn_id,),
            ).fetchall()
        messages, input_count = self.policy.process([
            {"id": str(row["id"]), "role": row["role"], "content": row["content"]} for row in rows
        ])
        reference_data: list[dict[str, Any]] = []
        if referenced:
            safe_reports, reference_count = self.policy.process([{
                "message_id": str(row["message_id"]), "investigation_id": str(row["investigation_id"]),
                "status": row["status"], "report_id": str(row["report_id"]), "report": row["report"],
            } for row in referenced])
            reference_data.append(referenced_reports(safe_reports))
            input_count += reference_count
        return ConversationContext(
            str(self.conversation_id), messages, summary["context_summary"], reference_data, input_count,
        )


class PostgresConversationPreparer:
    """Adapt Context Manager policy to the Harness capability protocol."""

    def __init__(self, settings: Any, policy: SensitivePolicy, registry: ToolRegistry) -> None:
        self.settings, self.policy, self.registry = settings, policy, registry

    async def prepare(self, context: ConversationContext, summarize: Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any]]]) -> PreparedConversation:
        tools = CHAT_TOOLSET.schemas(self.registry)

        def request(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return render_production_request(messages, data=context.reference_data)

        async def summarize_context(prompt: list[dict[str, Any]]) -> dict[str, Any]:
            try:
                response = await summarize(prompt)
                safe_response, _ = self.policy.process(response)
                return validate_response(safe_response)
            except SensitiveFailure as exc:
                raise ModelFailure("sensitive_processing_failed") from exc

        safe_messages, summary = await prepare_context(
            context.messages, settings=self.settings, generate=summarize_context,
            saved_summary=context.saved_summary, tools=tools, render_request=request,
        )
        return PreparedConversation(
            protocol_messages(request(safe_messages)), tools, summary,
            context.input_count > 0,
        )


class PostgresConversationDelivery:
    """Adapt the domain Turn Result Delivery contract without exposing SQL."""

    def __init__(self, pool: Any, conversation_id: UUID, turn_id: UUID, summary: dict[str, Any] | None = None) -> None:
        self.pool, self.conversation_id, self.turn_id, self.summary = pool, conversation_id, turn_id, summary

    def set_summary(self, summary: dict[str, Any] | None) -> None:
        self.summary = summary

    async def deliver(self, messages: list[dict[str, Any]], result: AgentRunResult) -> None:
        if self.summary is not None:
            with self.pool.connection() as conn:
                conn.execute(
                    "UPDATE conversations SET context_summary=%s WHERE id=%s",
                    (Jsonb(self.summary), self.conversation_id),
                )
        await asyncio.to_thread(deliver_turn, self.pool, self.conversation_id, self.turn_id, messages, result)


class PostgresConversationHandoff:
    """Adapt the ordinary create-investigation capability only."""

    def __init__(self, pool: Any, task: Any, conversation_id: UUID, turn_id: UUID, attempt_id: UUID, worker_run_id: UUID, registry: ToolRegistry) -> None:
        self.pool, self.task, self.conversation_id = pool, task, conversation_id
        self.turn_id, self.attempt_id, self.worker_run_id, self.registry = turn_id, attempt_id, worker_run_id, registry

    async def create(self, call: dict[str, Any], messages: list[dict[str, Any]], *, sensitive_processed: bool) -> Any:
        name, arguments = call.get("name"), call.get("arguments")
        if name != "create_investigation" or not isinstance(arguments, dict):
            raise ValueError("unsupported ordinary conversation tool")
        validate_tool_call(self.registry, CHAT_TOOLSET, name, arguments)
        return await asyncio.to_thread(
            self._create, str(call.get("id", "")), arguments, [item for item in messages if item.get("role") != "system"], sensitive_processed,
        )

    def _create(self, call_id: str, arguments: dict[str, Any], messages: list[dict[str, Any]], sensitive_processed: bool) -> Any:
        return __import__("faultlens.investigations", fromlist=["handoff"]).handoff(
            self.pool, self.task, self.conversation_id, self.turn_id, self.attempt_id,
            self.worker_run_id, call_id, arguments["question"], arguments["scope"],
            messages, sensitive_processed,
        )


class PostgresTurnModel:
    """Cancellation/fencing-aware model gateway used by the ordinary Harness."""

    def __init__(self, pool: Any, settings: Any, turn_id: str, attempt_id: UUID, worker_run_id: UUID, complete: Callable[..., Awaitable[dict[str, Any]]], owned: Callable[[Any, str, UUID], Any], settle_cancel: Callable[[str, UUID], None], policy: SensitivePolicy) -> None:
        self.pool, self.settings = pool, settings
        self.turn_id, self.attempt_id, self.worker_run_id = turn_id, attempt_id, worker_run_id
        self.complete_fn, self.owned, self.settle_cancel, self.policy = complete, owned, settle_cancel, policy

    async def complete(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any] | None:
        calling: asyncio.Task[dict[str, Any]] | None = None
        try:
            with self.pool.connection() as conn:
                conn.execute(
                    "SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c",
                    (self.turn_id,),
                ).fetchone()
                turn = self.owned(conn, self.turn_id, self.attempt_id)
                if turn is None:
                    raise RuntimeError("处理记录缺失")
                if turn["status"] == "cancelling":
                    conn.execute(
                        "UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'",
                        (self.turn_id, self.attempt_id, self.worker_run_id),
                    )
                    return None
                if turn["status"] != "running":
                    raise RuntimeError("处理不再允许模型调用")
                calling = asyncio.create_task(self.complete_fn(self.settings, messages, tools=tools))
            while True:
                done, _ = await asyncio.wait({calling}, timeout=0.05)
                with self.pool.connection() as conn:
                    turn = self.owned(conn, self.turn_id, self.attempt_id)
                if turn is None:
                    raise RuntimeError("处理记录缺失")
                if turn["status"] == "cancelling":
                    calling.cancel()
                    with suppress(asyncio.CancelledError):
                        await calling
                    self.settle_cancel(self.turn_id, self.attempt_id)
                    raise ModelFailure("context_cancelled")
                if done:
                    return await calling
        finally:
            if calling is not None and not calling.done():
                calling.cancel()
                with suppress(asyncio.CancelledError):
                    await calling

    def process_response(self, response: dict[str, Any]) -> tuple[dict[str, Any], int]:
        try:
            return self.policy.process(response)
        except SensitiveFailure as exc:
            raise ModelFailure("sensitive_processing_failed") from exc


async def run_conversation_turn(turn: ConversationTurnInput) -> AgentRunResult:
    """Named seam for Worker Runtime; no queue or claim logic enters Harness."""
    return await ConversationTurnHarness().run(turn)
