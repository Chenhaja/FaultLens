"""Harness-owned ReAct Turn execution and result delivery seam."""
from __future__ import annotations

from dataclasses import dataclass
import copy
import json
from typing import Any, Awaitable, Callable, Coroutine, Mapping, Sequence

from faultlens.context.request import ConversationContextPreparer
from faultlens.model import ModelFailure
from faultlens.persistence.contracts.conversation_repository import ConversationContextSource, ConversationDelivery
from faultlens.recovery import RecoveryCall, RecoveryDecision, reconcile_checkpoint, reconcile_call
from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus, react_loop

from .cancellation import ModelExecutionGate, call_until_stopped


DeliverResult = Callable[[list[dict[str, Any]], AgentRunResult], Awaitable[None]]
CheckpointLoader = Callable[[], Awaitable["Checkpoint"]]


@dataclass(frozen=True, slots=True)
class Checkpoint:
    """Durable session/turn material loaded only at recovery entry."""

    session_id: str
    turn_id: str
    messages: list[dict[str, Any]]
    model_turn: int


@dataclass(slots=True)
class TurnInput:
    """Capabilities required to run and durably deliver one ReAct Turn."""

    run: AgentRunInput
    deliver: DeliverResult
    turn_id: str = ""
    recovery_count: int = 0
    worker_run_id: str | None = None


ModelRequest = Callable[[list[dict[str, Any]], list[dict[str, Any]] | None], Coroutine[Any, Any, dict[str, Any]]]
ResponsePreparation = Callable[[dict[str, Any]], tuple[dict[str, Any], int]]
LegacyHandoff = Callable[[dict[str, Any], list[dict[str, Any]], bool], Awaitable[Any]]


@dataclass(slots=True)
class ClaimedTurnInput:
    """Capabilities for assembling an already claimed production Turn."""

    conversation_id: str
    turn_id: str
    context: ConversationContextSource
    preparer: ConversationContextPreparer
    model: ModelRequest
    prepare_response: ResponsePreparation
    gate: ModelExecutionGate
    settle_cancel: Callable[[], None]
    delivery: ConversationDelivery
    handoff: LegacyHandoff
    publish_validated: Callable[[str], None] | None = None


async def _assemble_turn(turn: ClaimedTurnInput) -> TurnInput:
    async def complete(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any] | None:
        return await call_until_stopped(turn.gate, lambda: turn.model(messages, tools), turn.settle_cancel)

    history = await turn.context.load()
    running = history.running_investigation
    selected_investigation_id = running.investigation_id if running is not None else None
    prepared = await turn.preparer.prepare(history, lambda messages: complete(messages, []))
    messages = prepared.messages
    sensitive_processed = prepared.sensitive_processed

    async def model_call(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any]:
        nonlocal sensitive_processed
        response = await complete(messages, tools)
        if response is None:
            raise ModelFailure("context_cancelled")
        response, output_count = turn.prepare_response(response)
        sensitive_processed = sensitive_processed or output_count > 0
        return response

    async def execute_tool(call: dict[str, Any]) -> Any:
        # Keep stable source IDs and local context records for the independent
        # investigation, with only this Turn's tool request added to that history.
        return await turn.handoff(call, [*prepared.handoff_context, messages[-1]], sensitive_processed)

    async def deliver(messages: list[dict[str, Any]], result: AgentRunResult) -> None:
        if result.status is AgentRunStatus.NONE and turn.publish_validated is not None:
            # Temporary SSE fragments are only emitted after full validation and
            # redaction; they are not a recovery checkpoint or formal answer.
            turn.publish_validated(result.assistant_content)
        await turn.delivery.deliver(
            messages, result, summary=prepared.summary, sensitive_processed=sensitive_processed,
            selected_investigation_id=selected_investigation_id,
        )

    return TurnInput(
        run=AgentRunInput(
            messages, model_call, tools=prepared.tools, execute_tool=execute_tool,
            conversation_id=turn.conversation_id, turn_id=turn.turn_id,
        ),
        deliver=deliver, turn_id=turn.turn_id,
    )


async def run_turn(turn: TurnInput | ClaimedTurnInput) -> AgentRunResult:
    """Run one Turn, append its formal assistant result, and deliver it.

    A failed result describes this Turn's undelivered outcome only. Persistence
    owns any Investigation transition and may reject delivery without implying
    a domain-level Investigation failure.
    """
    claimed = isinstance(turn, ClaimedTurnInput)
    prepared_turn = await _assemble_turn(turn) if isinstance(turn, ClaimedTurnInput) else turn
    return await _run_and_deliver(prepared_turn, propagate_delivery_error=claimed)


async def _run_and_deliver(turn: TurnInput, *, propagate_delivery_error: bool = False) -> AgentRunResult:
    result = await react_loop(turn.run)
    if result.assistant_content and result.status is not AgentRunStatus.FAILED:
        turn.run.messages.append({"role": "assistant", "content": result.assistant_content})
    try:
        await turn.deliver(turn.run.messages, result)
    except Exception as exc:
        if propagate_delivery_error:
            # The owning Worker must keep the established fenced failure and
            # queue semantics when the formal transaction did not commit.
            raise
        import logging
        logging.getLogger("faultlens.harness").exception("Turn delivery failed", exc_info=exc)
        return AgentRunResult(
            AgentRunStatus.FAILED, error_code="turn_delivery_failed",
            model_turn=result.model_turn,
        )
    return result


async def recover_turn(
    turn: TurnInput,
    load_checkpoint: CheckpointLoader,
    *,
    recovery_calls: Sequence[RecoveryCall] = (),
    saved_results: Mapping[tuple[str, str], Any] | None = None,
    wal_states: Mapping[str, str] | None = None,
    readonly_tools: set[str] | frozenset[str] = frozenset(),
    probe_tools: set[str] | frozenset[str] = frozenset(),
) -> AgentRunResult:
    """Resume the same Turn from its latest checkpoint and use normal delivery.

    ``worker_run_id`` is intentionally not part of recovery identity. It fences
    execution in persistence; ``turn_id`` and ``recovery_count`` identify the
    ReAct execution generation.
    """
    checkpoint = await load_checkpoint()
    if turn.turn_id and checkpoint.turn_id != turn.turn_id:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_checkpoint_mismatch")
    turn.turn_id = checkpoint.turn_id
    turn.recovery_count += 1
    turn.run.turn_id = checkpoint.turn_id
    turn.run.recovery_count = turn.recovery_count
    turn.run.model_turn_start = checkpoint.model_turn
    turn.run.messages[:] = copy.deepcopy(checkpoint.messages)
    results = saved_results or {}
    decisions = list(reconcile_checkpoint(
        turn.run.messages,
        wal_states=wal_states,
        domain_results=results,
        readonly_tools=readonly_tools,
        probe_tools=probe_tools,
    )) if not recovery_calls else []
    if recovery_calls:
        from faultlens.recovery import reconcile_call
        rereads = 0
        decisions = []
        for call in recovery_calls:
            decision = reconcile_call(call, wal_states=wal_states, domain_results=results, rereads_used=rereads)
            if decision.action is RecoveryDecision.REREAD:
                rereads += 1
            decisions.append((call, decision))
    for call, decision in decisions:
        if decision.action is RecoveryDecision.REREAD:
            if turn.run.execute_tool is None:
                decision = type(decision)(RecoveryDecision.UNKNOWN, {"status": "unknown", "error_code": "tool_execution_unavailable"})
            else:
                try:
                    reread_result = await turn.run.execute_tool({
                        "id": call.call_id,
                        "name": call.tool_name,
                        "arguments": call.arguments,
                    })
                except Exception:
                    reread_result = {"status": "unknown", "error_code": "tool_reread_failed"}
                decision = type(decision)(RecoveryDecision.REREAD, reread_result)
        turn.run.messages.append({
            "role": "tool",
            "tool_call_id": call.call_id,
            "content": json.dumps(decision.result, ensure_ascii=False),
        })
    return await _run_and_deliver(turn)
