from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
from typing import Any, Mapping, Sequence


UNKNOWN_PROBE_MESSAGE = "探测结果未知。无法确认此前的探测是否已执行，因此为避免重复副作用，本次未重新发出探测。"


class RecoveryDecision(str, Enum):
    REUSE = "reuse"
    REREAD = "reread"
    UNKNOWN = "unknown"
    CANNOT_CONTINUE = "cannot_continue"


@dataclass(frozen=True, slots=True)
class RecoveryCall:
    call_id: str
    tool_name: str
    arguments: Any
    readonly: bool = False
    probe: bool = False


@dataclass(frozen=True, slots=True)
class RecoveryResult:
    action: RecoveryDecision
    result: Any = None


def logical_call_key(tool_name: str, arguments: Any) -> tuple[str, str]:
    """Stable logical identity; it deliberately excludes worker identity."""
    return tool_name, json.dumps(arguments, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _unknown_probe() -> dict[str, str]:
    return {"status": "unknown", "message": UNKNOWN_PROBE_MESSAGE}


def reconcile_call(
    call: RecoveryCall,
    *,
    wal_states: Mapping[str, str] | None = None,
    domain_results: Mapping[tuple[str, str], Any] | None = None,
    rereads_used: int = 0,
    max_rereads: int = 1,
) -> RecoveryResult:
    """Classify a checkpoint call from best-effort WAL and domain records.

    A WAL gap never proves that the external operation did not happen. A
    terminal domain record is authoritative for replay, while only explicitly
    read-only tools can be re-observed and only within the supplied bound.
    """
    records = domain_results or {}
    saved = records.get(logical_call_key(call.tool_name, call.arguments))
    if saved is not None:
        return RecoveryResult(RecoveryDecision.REUSE, saved)
    if call.probe:
        return RecoveryResult(RecoveryDecision.UNKNOWN, _unknown_probe())
    if not call.readonly:
        return RecoveryResult(RecoveryDecision.CANNOT_CONTINUE, {
            "status": "unknown", "error_code": "tool_outcome_unknown",
        })
    if rereads_used < max_rereads:
        return RecoveryResult(RecoveryDecision.REREAD)
    return RecoveryResult(RecoveryDecision.UNKNOWN, {
        "status": "unknown", "error_code": "tool_outcome_unknown",
    })


def checkpoint_tool_calls(messages: Sequence[Mapping[str, Any]]) -> list[RecoveryCall]:
    """Extract the latest assistant tool batch from checkpoint messages."""
    for message in reversed(messages):
        if message.get("role") != "assistant":
            continue
        raw_calls = message.get("tool_calls")
        if not isinstance(raw_calls, list):
            return []
        calls: list[RecoveryCall] = []
        for raw in raw_calls:
            if not isinstance(raw, Mapping):
                continue
            function = raw.get("function")
            if not isinstance(function, Mapping):
                continue
            raw_args = function.get("arguments", "{}")
            try:
                arguments = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
            except (TypeError, ValueError, json.JSONDecodeError):
                arguments = {}
            calls.append(RecoveryCall(
                str(raw.get("id", "")), str(function.get("name", "")), arguments,
            ))
        return calls
    return []


def reconcile_checkpoint(
    messages: Sequence[Mapping[str, Any]],
    *,
    wal_states: Mapping[str, str] | None = None,
    domain_results: Mapping[tuple[str, str], Any] | None = None,
    readonly_tools: set[str] | frozenset[str] = frozenset(),
    probe_tools: set[str] | frozenset[str] = frozenset(),
    max_rereads: int = 1,
) -> list[tuple[RecoveryCall, RecoveryResult]]:
    """Reconcile a checkpoint's latest model-turn batch in model order."""
    calls = [RecoveryCall(c.call_id, c.tool_name, c.arguments,
                          c.tool_name in readonly_tools, c.tool_name in probe_tools)
             for c in checkpoint_tool_calls(messages)]
    rereads = 0
    decisions: list[tuple[RecoveryCall, RecoveryResult]] = []
    for call in calls:
        decision = reconcile_call(call, wal_states=wal_states,
                                  domain_results=domain_results,
                                  rereads_used=rereads, max_rereads=max_rereads)
        if decision.action is RecoveryDecision.REREAD:
            rereads += 1
        decisions.append((call, decision))
    return decisions
