"""Reconcile an interrupted Tool batch without treating the WAL as a frontier."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
from contextlib import AbstractContextManager
from typing import Any, Awaitable, Callable, Mapping, Protocol
from uuid import UUID


UNKNOWN_PROBE_MESSAGE = "探测结果未知。无法确认此前的探测是否已执行，因此为避免重复副作用，本次未重新发出探测。"
_ACTIVE_PROBES = frozenset({"tcp_tls_check", "http_health_check"})
_READ_ONLY_OBSERVATIONS = frozenset({
    "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
    "loki_discover", "loki_query_logs", "loki_query_stats", "loki_read_evidence",
    "tempo_discover", "tempo_search", "tempo_read_trace", "tempo_read_evidence",
})


class RecoveryRefused(Exception):
    """The interrupted Turn has no safe continuation at the recovery seam."""


class RecoveryFenceLost(RecoveryRefused):
    """The source or runtime no longer holds the recovered Turn's claim."""


@dataclass(frozen=True, slots=True)
class RecoveryClaim:
    conversation_id: str
    turn_id: str
    attempt_id: str
    worker_run_id: str
    recovery_count: int


@dataclass(frozen=True, slots=True)
class RecoveryFrontier:
    """Independent proof of the last model turn under the checked recovery claim.

    Only a trusted recovery source may supply this after verifying same-Turn
    durable execution state that rules out later unseen work. Neither terminal
    delivery checkpoints, prior Session history nor a contiguous WAL prefix can
    supply this proof. ``messages`` is the model transcript at that frontier;
    ``turn_start`` separates imported context from this Turn's own messages.
    """

    claim: RecoveryClaim
    model_turn: int
    messages: list[dict[str, Any]]
    turn_start: int
    proof_id: UUID | None = None
    selected_investigation_id: UUID | None = None
    sensitive_processed: bool = False
    session_turn_id: UUID | None = None
    prior_batch_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class RecoveryCall:
    conversation_id: str
    turn_id: str
    model_turn: int
    call_id: str
    tool_name: str
    arguments: dict[str, Any]
    call_index: int | None = None

    @property
    def key(self) -> tuple[str, str, int, str]:
        return self.conversation_id, self.turn_id, self.model_turn, self.call_id


@dataclass(frozen=True, slots=True)
class ToolReceipt:
    call: RecoveryCall
    state: str
    result: Any
    call_index: int | None = None


@dataclass(frozen=True, slots=True)
class RecoverySnapshot:
    claim: RecoveryClaim
    session_checkpoint: list[dict[str, Any]] | None
    turn_checkpoint: list[dict[str, Any]] | None
    wal: tuple[ToolReceipt, ...] = ()
    domain_receipts: tuple[ToolReceipt, ...] = ()
    frontier: RecoveryFrontier | None = None
    # An adapter may classify an already-proved request without dispatch. This
    # is not an execution receipt and supplies no authority to replay anything.
    reject_replay: Callable[[RecoveryCall], dict[str, Any] | None] | None = None


class RecoveryFrontierWriter(Protocol):
    """Optional authority for normal execution, independent of Tool WAL.

    Recording failure can leave a batch unrecoverable. Before any new model
    request, invalidation of an existing proof must commit or work must stop.
    """

    async def record(self, model_turn: int, messages: list[dict[str, Any]],
                     selected_investigation_id: UUID | None, sensitive_processed: bool) -> bool: ...

    async def invalidate(self) -> None: ...


class RecoverySource(Protocol):
    async def load(self) -> RecoverySnapshot: ...

    def admit(self, claim: RecoveryClaim) -> AbstractContextManager[None]: ...

    def begin_continuation(self, snapshot: RecoverySnapshot) -> AbstractContextManager[None]: ...

    def admit_model(self, snapshot: RecoverySnapshot) -> AbstractContextManager[None]: ...


# This is an integration's authorized one-shot recovery operation, not the
# normal executor. It must apply the current Tool Set, authorization, cancel,
# ownership, timeout and limit rules, and report a newly acquired observation.
ReadOnlyReplay = Callable[[RecoveryCall], Awaitable[Any]]


class RecoveryDecision(Enum):
    REUSE = "reuse"
    REJECT = "reject"
    REREAD = "reread"
    UNKNOWN = "unknown"
    CANNOT_CONTINUE = "cannot_continue"


def encode_result(result: Any) -> str:
    return json.dumps(result, ensure_ascii=False, allow_nan=False)


def _arguments(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _frontier_calls(frontier: RecoveryFrontier) -> tuple[int, list[RecoveryCall], dict[str, Any]]:
    messages = frontier.messages
    if (type(frontier.model_turn) is not int or frontier.model_turn < 1
            or type(frontier.turn_start) is not int or not 0 <= frontier.turn_start < len(messages)
            or not all(isinstance(message, dict) for message in messages)):
        raise RecoveryRefused
    # Only a complete or pending tool batch at the independently bounded
    # boundary can be resumed here. Imported tool calls never enter this search.
    index = len(messages) - 1
    while index >= frontier.turn_start and messages[index].get("role") == "tool":
        index -= 1
    if index < frontier.turn_start or messages[index].get("role") != "assistant":
        raise RecoveryRefused
    raw_calls = messages[index].get("tool_calls")
    if not isinstance(raw_calls, list) or not raw_calls:
        raise RecoveryRefused
    calls: list[RecoveryCall] = []
    ids: set[str] = set()
    for raw in raw_calls:
        function = raw.get("function") if isinstance(raw, dict) else None
        if not isinstance(function, dict):
            raise RecoveryRefused
        call_id, tool_name = raw.get("id"), function.get("name")
        if (not isinstance(call_id, str) or not call_id or call_id in ids
                or not isinstance(tool_name, str) or not tool_name):
            raise RecoveryRefused
        arguments = json.loads(function.get("arguments", "{}"))
        if not isinstance(arguments, dict):
            raise RecoveryRefused
        _arguments(arguments)
        calls.append(RecoveryCall(frontier.claim.conversation_id, frontier.claim.turn_id,
                                  frontier.model_turn, call_id, tool_name, arguments, len(calls)))
        ids.add(call_id)
    # Some ordered results can already be durable in the trusted checkpoint.
    # Preserve their exact content and rebuild only one result per call.
    saved: dict[str, Any] = {}
    for message in messages[index + 1:]:
        call_id, content = message.get("tool_call_id"), message.get("content")
        if (len(saved) >= len(calls) or call_id != calls[len(saved)].call_id or not isinstance(content, str)):
            raise RecoveryRefused
        saved[call_id] = json.loads(content)
        encode_result(saved[call_id])
    return index, calls, saved


def _frontier_receipts(
    receipts: tuple[ToolReceipt, ...], frontier: RecoveryFrontier, calls: list[RecoveryCall], *, wal: bool,
) -> dict[str, ToolReceipt]:
    expected = {call.call_id: (index, call) for index, call in enumerate(calls)}
    matched = {}
    for receipt in receipts:
        call = receipt.call
        if (call.conversation_id, call.turn_id) != (frontier.claim.conversation_id, frontier.claim.turn_id):
            raise RecoveryRefused
        if call.model_turn < frontier.model_turn:
            continue
        if call.model_turn > frontier.model_turn or call.call_id in matched or call.call_id not in expected:
            raise RecoveryRefused
        index, requested = expected[call.call_id]
        if (((wal or receipt.call_index is not None) and index != receipt.call_index)
                or requested.tool_name != call.tool_name
                or _arguments(requested.arguments) != _arguments(call.arguments)):
            raise RecoveryRefused
        if receipt.state not in {"pending", "running", "completed", "failed", "unknown"}:
            raise RecoveryRefused
        matched[call.call_id] = receipt
    return matched


def plan_recovery(
    snapshot: RecoverySnapshot, replay: Mapping[str, ReadOnlyReplay],
) -> tuple[list[dict[str, Any]], list[tuple[RecoveryCall, RecoveryDecision, Any]]]:
    frontier = snapshot.frontier
    if frontier is None or frontier.claim != snapshot.claim:
        raise RecoveryRefused
    index, calls, checkpoint = _frontier_calls(frontier)
    wal = _frontier_receipts(snapshot.wal, frontier, calls, wal=True)
    domain = _frontier_receipts(snapshot.domain_receipts, frontier, calls, wal=False)
    decisions = []
    reread_available = True
    for call in calls:
        # These actions may terminate the Turn through a separate business
        # transaction. Its reconciliation needs a tool-specific contract.
        if call.tool_name in {"ask_user", "create_investigation"}:
            raise RecoveryRefused
        probe = call.tool_name in _ACTIVE_PROBES
        wal_receipt = wal.get(call.call_id)
        if frontier.proof_id is not None:
            if wal_receipt is not None and isinstance(wal_receipt.result, dict):
                if (wal_receipt.state == "failed" and wal_receipt.result ==
                        {"status": "failed", "error_code": "tool_execution_failed"}):
                    # The execution path aborts the Turn on this infrastructure
                    # failure; it is not a domain error the model can act on.
                    raise RecoveryRefused
                if (wal_receipt.state == "completed" and wal_receipt.result.get("status") == "success"
                        and call.call_id not in domain):
                    # A dangling WAL result must not supply a retained observation.
                    raise RecoveryRefused
        terminal = [receipt for table in (domain, wal)
                    if (receipt := table.get(call.call_id)) is not None
                    and receipt.state in {"completed", "failed", "unknown"}
                    and receipt.result is not None]
        candidates = ([checkpoint[call.call_id]] if call.call_id in checkpoint else []) + [
            receipt.result for receipt in terminal if receipt.state != "unknown"
        ]
        if probe:
            candidates = [result for result in candidates if not (
                isinstance(result, dict) and result.get("status") in ("unknown", "cancelled")
            )]
        if candidates:
            if any(_arguments(result) != _arguments(candidates[0]) for result in candidates[1:]):
                raise RecoveryRefused
            decision, result = RecoveryDecision.REUSE, candidates[0]
        elif probe:
            decision, result = RecoveryDecision.UNKNOWN, {"status": "unknown", "message": UNKNOWN_PROBE_MESSAGE}
        elif terminal:
            decision, result = RecoveryDecision.REUSE, terminal[0].result
        elif call.tool_name in _READ_ONLY_OBSERVATIONS:
            decision, result = RecoveryDecision.UNKNOWN, {"status": "unknown", "error_code": "tool_outcome_unknown"}
            if call.tool_name in replay:
                rejection = (snapshot.reject_replay(call) if (
                    frontier.proof_id is not None and snapshot.reject_replay is not None
                    and (wal_receipt is None or wal_receipt.state in {"pending", "running"})
                ) else None)
                if rejection is not None:
                    decision, result = RecoveryDecision.REJECT, rejection
                elif reread_available:
                    decision, result = RecoveryDecision.REREAD, None
                    reread_available = False
        else:
            decision, result = RecoveryDecision.CANNOT_CONTINUE, None
        encode_result(result)
        decisions.append((call, decision, result))
    return frontier.messages[:index + 1], decisions
