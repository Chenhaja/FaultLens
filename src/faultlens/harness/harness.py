"""Harness-owned ReAct Turn execution and result delivery seam."""
from __future__ import annotations

import asyncio
import copy
import inspect
import logging
from dataclasses import dataclass, replace
from typing import Any, Awaitable, Callable, Coroutine, Mapping
from uuid import UUID

from faultlens.context.request import ConversationContextPreparer
from faultlens.model import ModelFailure
from faultlens.persistence.contracts.conversation_repository import ConversationContextSource, ConversationDelivery
from faultlens.persistence.contracts.turn_supplements import TurnSupplements
from faultlens.recovery import (
    ReadOnlyReplay, RecoveryCall, RecoveryDecision, RecoveryFenceLost, RecoveryFrontierWriter, RecoveryRefused,
    RecoverySnapshot, RecoverySource, encode_result, plan_recovery,
)
from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus, NormalModelDirective, react_loop
from faultlens.safety import SensitiveFailure
from faultlens.tool_pipeline import (
    AfterBatch, TemporaryToolResult, ToolCall, ToolContextFactory, ToolWalIdentity, ToolWalRecorder,
)
from faultlens.tool_registry import ExecutionMode

from .cancellation import ModelExecutionGate, call_until_stopped
from .supplements import SupplementWindow


_NO_PROGRESS_RESULT = object()
_JOIN_ON_CANCEL_TOOLS = frozenset({
    "prometheus_discover", "prometheus_query", "loki_discover", "loki_query_logs", "loki_query_stats",
    "tempo_discover", "tempo_search", "tempo_read_trace",
})


DeliverResult = Callable[[list[dict[str, Any]], AgentRunResult], Awaitable[None]]


@dataclass(slots=True)
class TurnInput:
    """Capabilities required to run and durably deliver one ReAct Turn."""

    run: AgentRunInput
    deliver: DeliverResult
    turn_id: str = ""
    recovery_count: int = 0
    worker_run_id: str | None = None
    selected_investigation_id: UUID | None = None
    check_recovery: Callable[[RecoverySnapshot], bool] | None = None
    replay_read_only: Mapping[str, ReadOnlyReplay] | None = None


ModelRequest = Callable[[list[dict[str, Any]], list[dict[str, Any]] | None], Coroutine[Any, Any, dict[str, Any]]]
ResponsePreparation = Callable[[dict[str, Any], list[dict[str, Any]] | None], tuple[dict[str, Any], int]]
PreparedToolExecutor = Callable[[dict[str, Any]], Coroutine[Any, Any, tuple[Any, int]]]
RecoveryToolExecutor = Callable[[ToolCall], Coroutine[Any, Any, tuple[Any, int]]]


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
    execute_tool: PreparedToolExecutor
    publish_validated: Callable[[str], None] | None = None
    bind_tool_context: Callable[[UUID | None], ToolContextFactory] | None = None
    tool_wal: ToolWalRecorder | None = None
    worker_run_id: str | None = None
    recovery_count: int = 0
    tool_execution_mode: Callable[[str], ExecutionMode] | None = None
    tool_concurrency: int = 4
    recovery_frontier: RecoveryFrontierWriter | None = None
    non_investigative_tools: frozenset[str] = frozenset()
    recovery_source: RecoverySource | None = None
    replay_read_only: Mapping[str, RecoveryToolExecutor] | None = None
    check_recovered_material: Callable[[RecoverySnapshot], bool] | None = None
    check_recovery_model_admission: Callable[[RecoverySnapshot], None] | None = None
    bind_after_batch: Callable[[UUID | None], AfterBatch] | None = None
    record_turn_progress: Callable[[str, Any], None] | None = None
    stage_temporary_result: Callable[[dict[str, Any], TemporaryToolResult], None] | None = None
    supplements: TurnSupplements | None = None
    prepare_supplement_message: Callable[[str], tuple[dict[str, Any], int]] | None = None


async def _assemble_turn(turn: ClaimedTurnInput) -> TurnInput:
    frontier = turn.recovery_frontier
    history = await turn.context.load()
    # Reuse the initial context read's claim-scoped absence proof; an adapter
    # that cannot prove absence still has to invalidate before any model work.
    frontier_may_exist = frontier is not None and not history.recovery_frontier_absent
    recovering = turn.recovery_source is not None
    accepted_snapshot: RecoverySnapshot | None = None
    if recovering:
        # The recovery source, not a normal model/compression request, consumes
        # the old proof. Never create another proof for this bounded takeover.
        frontier_may_exist = False
        frontier = None

    async def complete(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, *,
                       model_turn: int | None = None, final_round: bool = False) -> dict[str, Any] | None:
        nonlocal frontier_may_exist
        if frontier is not None and frontier_may_exist:
            try:
                await frontier.invalidate()
            except RecoveryFenceLost:
                # Let the regular admission gate settle cancellation or reject
                # a lost claim. It must not start a call after failed invalidation.
                with turn.gate.admit_model() as admitted:
                    if not admitted:
                        return None
                raise
            frontier_may_exist = False
        def request() -> Coroutine[Any, Any, dict[str, Any]]:
            if accepted_snapshot is not None and turn.check_recovery_model_admission is not None:
                turn.check_recovery_model_admission(accepted_snapshot)
            request_messages = (supplements.request(model_turn, messages, final_round=final_round)
                                if model_turn is not None and supplements is not None else messages)
            return turn.model(request_messages, tools)

        return await call_until_stopped(turn.gate, request, turn.settle_cancel)

    running = history.running_investigation
    selected_investigation_id = running.investigation_id if running is not None else None
    supplements = (
        SupplementWindow(turn.supplements, selected_investigation_id, turn.prepare_supplement_message)
        if (not recovering and turn.recovery_count == 0 and selected_investigation_id is not None
            and turn.supplements is not None and turn.prepare_supplement_message is not None) else None
    )
    tool_context = turn.bind_tool_context(selected_investigation_id) if turn.bind_tool_context is not None else None
    async def no_recovery_summary(_messages: list[dict[str, Any]]) -> None:
        raise ModelFailure("turn_recovery_unproven")

    if recovering:
        # No external request (including context compaction) is legal until
        # the interrupted batch has been proved and reconciled.
        try:
            prepared = await turn.preparer.prepare(history, no_recovery_summary)
        except (ModelFailure, SensitiveFailure):
            prepared = None
    else:
        prepared = await turn.preparer.prepare(history, lambda messages: complete(messages, []))
    messages = prepared.messages if prepared is not None else []
    sensitive_processed = prepared is not None and prepared.sensitive_processed
    # Historical topology is a request-only overlay with separate retention.
    # This bounded proof cannot establish which overlay the model already saw.
    has_historical_topology = prepared is not None and prepared.has_historical_topology

    async def prepared_response(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, *,
                                model_turn: int | None = None, final_round: bool = False) -> dict[str, Any]:
        nonlocal sensitive_processed
        response = await complete(messages, tools, model_turn=model_turn, final_round=final_round)
        if response is None:
            raise ModelFailure("context_cancelled")
        response, output_count = turn.prepare_response(response, tools)
        sensitive_processed = sensitive_processed or output_count > 0
        return response

    async def model_call(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any]:
        return await prepared_response(messages, tools)

    async def normal_model_call(model_turn: int, request: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
                                final_round: bool) -> dict[str, Any] | NormalModelDirective:
        nonlocal sensitive_processed
        assert supplements is not None
        response = await supplements.validate_normal_response(
            prepared_response(request, tools, model_turn=model_turn, final_round=final_round),
            messages, final_round=final_round,
        )
        sensitive_processed = sensitive_processed or supplements.sensitive_processed
        return response

    async def compensation_model_call(request: list[dict[str, Any]],
                                      tools: list[dict[str, Any]] | None) -> dict[str, Any]:
        assert supplements is not None
        await supplements.before_handoff()
        return await model_call(request, tools)

    async def record_frontier(model_turn: int, messages: list[dict[str, Any]]) -> None:
        nonlocal frontier_may_exist
        if frontier is not None:
            frontier_may_exist = await frontier.record(model_turn, messages, selected_investigation_id, sensitive_processed)

    async def execute_tool(call: dict[str, Any]) -> Any:
        nonlocal sensitive_processed
        result = await call_until_stopped(
            turn.gate, lambda: turn.execute_tool(call), turn.settle_cancel,
            join_on_cancel=call.get("name") in _JOIN_ON_CANCEL_TOOLS,
        )
        if result is None:
            raise ModelFailure("context_cancelled")
        value, count = result
        sensitive_processed = sensitive_processed or count > 0
        return value

    async def deliver(messages: list[dict[str, Any]], result: AgentRunResult) -> None:
        if result.status is AgentRunStatus.NONE and turn.publish_validated is not None:
            # Temporary SSE fragments are only emitted after full validation and
            # redaction; they are not a recovery checkpoint or formal answer.
            turn.publish_validated(result.assistant_content)
        await turn.delivery.deliver(
            messages, result, summary=prepared.summary if prepared is not None else None,
            sensitive_processed=sensitive_processed, selected_investigation_id=selected_investigation_id,
        )

    async def resume_observation(call: RecoveryCall) -> Any:
        nonlocal sensitive_processed
        assert turn.replay_read_only is not None
        replay = turn.replay_read_only[call.tool_name]
        spec = ToolCall(call.call_id, call.tool_name, call.arguments, identity=ToolWalIdentity(
            turn.conversation_id, turn.turn_id, call.model_turn, call.call_id, turn.worker_run_id, call.call_index,
        ))
        if tool_context is not None:
            context = tool_context(spec)
            spec.context = await context if inspect.isawaitable(context) else context
        dispatched = await call_until_stopped(turn.gate, lambda: replay(spec), turn.settle_cancel)
        if dispatched is None:
            raise ModelFailure("context_cancelled")
        value, count = dispatched
        sensitive_processed = sensitive_processed or count > 0
        return value

    def check_recovery(snapshot: RecoverySnapshot) -> bool:
        nonlocal sensitive_processed, accepted_snapshot
        frontier = snapshot.frontier
        if (prepared is None or has_historical_topology or frontier is None
                or frontier.messages[:frontier.turn_start] != prepared.messages
                or (turn.check_recovered_material is not None and not turn.check_recovered_material(snapshot))):
            return False
        sensitive_processed = sensitive_processed or frontier.sensitive_processed
        accepted_snapshot = snapshot
        return True

    def record_progress(tool_name: str, result: Any) -> None:
        if turn.record_turn_progress is None:
            return
        try:
            turn.record_turn_progress(tool_name, result)
        except Exception:
            logging.getLogger(__name__).warning("turn progress persistence failed", extra={
                "event": "turn_progress_persistence_failed", "turn_id": turn.turn_id,
            })

    def progress_batch(_model_turn: int, calls: list[ToolCall]) -> None:
        for call in calls:
            record_progress(call.name, _NO_PROGRESS_RESULT)

    def progress_after_batch(_model_turn: int, calls: list[ToolCall]) -> None:
        for call in calls:
            record_progress(call.name, call.result)

    return TurnInput(
        run=AgentRunInput(
            messages, compensation_model_call if supplements is not None else model_call,
            tools=prepared.tools if prepared is not None else [], execute_tool=execute_tool,
            normal_model_call=normal_model_call if supplements is not None else None,
            conversation_id=turn.conversation_id, turn_id=turn.turn_id, worker_run_id=turn.worker_run_id,
            recovery_count=turn.recovery_count,
            tool_context_factory=tool_context, tool_wal=turn.tool_wal,
            execution_mode=turn.tool_execution_mode, tool_concurrency=turn.tool_concurrency,
            before_tool_batch=record_frontier if frontier is not None and not has_historical_topology else None,
            before_tool_progress=progress_batch if turn.record_turn_progress is not None else None,
            after_tool_progress=progress_after_batch if turn.record_turn_progress is not None else None,
            non_investigative_tools=turn.non_investigative_tools,
            after_batch=turn.bind_after_batch(selected_investigation_id) if turn.bind_after_batch else None,
            stage_temporary_result=turn.stage_temporary_result,
        ),
        deliver=deliver, turn_id=turn.turn_id, worker_run_id=turn.worker_run_id, recovery_count=turn.recovery_count,
        selected_investigation_id=selected_investigation_id,
        check_recovery=check_recovery if recovering else None,
        replay_read_only=dict.fromkeys(turn.replay_read_only or (), resume_observation) if recovering else None,
    )


async def run_claimed_attempt(
    assemble: Callable[[], ClaimedTurnInput], *,
    current_status: Callable[[], str | None],
    settle_cancel: Callable[[], None],
    settle_failure: Callable[[str], None],
) -> tuple[bool, str | None]:
    """Coordinate fallback settlement for one owned production attempt.

    The durable delivery interface owns formal results. The supplied fenced
    settlement callbacks handle attempts that cannot reach normal delivery.
    Return whether to observe the durable outcome and the safe log code.
    """
    try:
        result = await run_turn(assemble())
        if result.status is AgentRunStatus.FAILED and result.error_code in {
            "turn_execution_failed", "turn_recovery_owner_lost",
        }:
            status = current_status()
            if status is None or status == "cancelling":
                settle_cancel()
                return False, None
            if result.error_code == "turn_recovery_owner_lost" and status == "running":
                settle_failure(result.error_code)
        return True, result.error_code
    except ModelFailure as exc:
        if exc.code == "context_cancelled":
            settle_cancel()
            return False, None
        settle_failure(exc.code)
        return True, exc.code
    except SensitiveFailure:
        settle_failure("sensitive_processing_failed")
        return True, "sensitive_processing_failed"
    except Exception:
        settle_failure("internal_error")
        raise


async def run_turn(turn: TurnInput | ClaimedTurnInput) -> AgentRunResult:
    """Run one Turn, append any delivered assistant message, and persist the result.

    A failed result may deliver a server-authored notice, but not a report.
    Persistence owns any Investigation transition and may reject delivery
    without implying a domain-level Investigation failure.
    """
    if isinstance(turn, ClaimedTurnInput):
        prepared_turn = await _assemble_turn(turn)
        if turn.recovery_source is not None:
            return await recover_turn(prepared_turn, turn.recovery_source, replay_read_only=prepared_turn.replay_read_only)
        return await _run_and_deliver(prepared_turn, propagate_delivery_error=True)
    return await _run_and_deliver(turn)


async def _run_and_deliver(turn: TurnInput, *, propagate_delivery_error: bool = False) -> AgentRunResult:
    result = await react_loop(turn.run)
    assistant_content = result.failure_notice if result.status is AgentRunStatus.FAILED else result.assistant_content
    if assistant_content:
        turn.run.messages.append({"role": "assistant", "content": assistant_content})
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
    source: RecoverySource,
    *,
    replay_read_only: Mapping[str, ReadOnlyReplay] | None = None,
) -> AgentRunResult:
    """Resume only at an independently bounded frontier under the current claim."""
    replay = dict(replay_read_only or {})
    try:
        snapshot = await source.load()
    except RecoveryFenceLost:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_recovery_owner_lost")
    claim = snapshot.claim
    if ((turn.run.conversation_id, turn.turn_id, turn.worker_run_id) != (
            claim.conversation_id, claim.turn_id, claim.worker_run_id,
        ) or (turn.run.turn_id and turn.run.turn_id != claim.turn_id)
        or (turn.run.worker_run_id and turn.run.worker_run_id != claim.worker_run_id)
        or claim.recovery_count <= 0):
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_recovery_owner_lost")

    turn.recovery_count = turn.run.recovery_count = claim.recovery_count
    turn.run.turn_id = claim.turn_id
    turn.run.worker_run_id = claim.worker_run_id

    def owner_lost() -> AgentRunResult:
        return AgentRunResult(AgentRunStatus.FAILED, error_code="turn_recovery_owner_lost")

    async def deliver(messages: list[dict[str, Any]], result: AgentRunResult) -> None:
        with source.admit(claim):
            pass
        # Terminal delivery has its own transactional owner fence, including
        # any race between this preflight and the persistence call itself.
        await turn.deliver(messages, result)

    async def refuse() -> AgentRunResult:
        result = AgentRunResult(
            AgentRunStatus.FAILED, error_code="turn_recovery_unproven", preserve_checkpoint=True,
        )
        try:
            await deliver([], result)
        except RecoveryFenceLost:
            return owner_lost()
        return result

    execution_started = False

    async def admit(operation: Callable[[], Awaitable[Any]], *, model: bool = False) -> Any:
        nonlocal execution_started

        async def invoke() -> Any:
            return await operation()

        # Task creation shares the owner/cancel check's short lock scope. The
        # coroutine does not execute external I/O until after that scope exits.
        task = None
        try:
            proof = snapshot.frontier is not None and snapshot.frontier.proof_id is not None
            if proof and not execution_started:
                boundary = source.begin_continuation(snapshot)
            elif proof and model:
                boundary = source.admit_model(snapshot)
            else:
                boundary = source.admit(claim)
            with boundary:
                task = asyncio.create_task(invoke())
            execution_started = True
            result = await task
            # A late result must not drive another model round or formal delivery.
            with source.admit(claim):
                return result
        finally:
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    try:
        messages, decisions = plan_recovery(snapshot, replay)
    except (RecoveryRefused, TypeError, ValueError):
        return await refuse()
    if any(decision is RecoveryDecision.CANNOT_CONTINUE for _, decision, _ in decisions):
        return await refuse()

    assert snapshot.frontier is not None  # plan_recovery requires verified frontier material
    if (snapshot.frontier.model_turn >= turn.run.max_model_turns
            or (turn.check_recovery is not None and not turn.check_recovery(snapshot))
            or (snapshot.frontier.proof_id is not None
                and snapshot.frontier.selected_investigation_id != turn.selected_investigation_id)):
        return await refuse()
    recovered = copy.deepcopy(messages)
    try:
        for call, decision, saved in decisions:
            if decision is RecoveryDecision.REREAD:
                try:
                    saved = await admit(lambda: replay[call.tool_name](call))
                    # Recovery consumes only the metadata if a permitted reread
                    # cannot be saved; never put its payload in a reconstructed transcript.
                    if isinstance(saved, TemporaryToolResult):
                        saved = saved.metadata
                    # Do not let a reread masquerade as the original observation.
                    saved = {**saved, "recovery_observation": "new"} if isinstance(saved, dict) else {
                        "recovery_observation": "new", "result": saved,
                    }
                    encode_result(saved)
                except (RecoveryRefused, ModelFailure):
                    raise
                except Exception:
                    saved = {"status": "unknown", "error_code": "tool_reread_failed"}
            recovered.append({"role": "tool", "tool_call_id": call.call_id, "content": encode_result(saved)})

        prepared = turn.run

        async def complete(messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> Any:
            return await admit(lambda: prepared.model_call(messages, tools), model=True)

        async def execute(call: dict[str, Any]) -> Any:
            executor = prepared.execute_tool
            assert executor is not None
            return await admit(lambda: executor(call))

        turn.run.messages[:] = recovered
        turn.run.model_turn_start = snapshot.frontier.model_turn
        turn.run.recovered_tool_work = True
        resumed = replace(turn, deliver=deliver, run=replace(
            prepared, model_call=complete, execute_tool=execute if prepared.execute_tool is not None else None,
        ))
        return await _run_and_deliver(resumed, propagate_delivery_error=True)
    except RecoveryFenceLost:
        return owner_lost()
    except RecoveryRefused:
        return await refuse()
