"""Pure evaluator-local policy; execution and persistence stay in the Worker."""
from __future__ import annotations

import hashlib
from typing import Any, AbstractSet, Mapping

MAX_DECISION_ROUNDS = 30
MAX_MODEL_CALLS = 31
CASE_TIMEOUT_SECONDS = 900
DATA_REVISION = "3c3e25f3f50a511beb777117b63ead4acb8fdf5a"
REPORT_ONLY_MESSAGE = "Decision-round budget reached. Make exactly one final report submission now; do not call observation tools."


def initial_metrics(*, case_id: str, condition: str, model: str,
                    report_instructions: str, code_revision: str) -> dict[str, Any]:
    return {
        "case_id": case_id, "topology_condition": condition,
        "decision_rounds": 0, "submit_calls": 0, "compaction_calls": 0,
        "budget_model_calls": 0, "context_summary_calls": 0,
        "model_calls": 0, "total_api_calls": 0, "total_model_api_calls": 0,
        "model_call_events": [],
        "tool_calls": 0, "tool_failures": 0, "evidence_count": 0,
        "evidence_complete_count": 0, "evidence_partial_count": 0,
        "evidence_failed_count": 0, "elapsed_seconds": 0.0,
        "estimated_input_tokens_total": 0, "peak_input_tokens": 0,
        "peak_context_pressure": 0.0,
        "tokens_before_compaction": None, "tokens_after_compaction": None,
        "estimated_cost_usd": None, "cost_status": "unknown",
        "estimated_cost_limit_usd": 2.0, "cost_limit_is_advisory": True,
        "max_decision_rounds": MAX_DECISION_ROUNDS,
        "case_timeout_seconds": CASE_TIMEOUT_SECONDS,
        "budget_trigger": None, "outcome": "undelivered", "model": model,
        "prompt_sha256": hashlib.sha256(report_instructions.encode()).hexdigest(),
        "code_revision": code_revision,
    }


def model_call_limit_reached(metrics: Mapping[str, Any], *, compaction: bool) -> bool:
    return not compaction and metrics["budget_model_calls"] >= MAX_MODEL_CALLS


def report_only(metrics: Mapping[str, Any]) -> bool:
    return metrics["decision_rounds"] >= MAX_DECISION_ROUNDS


def decision_budget_exceeded(metrics: Mapping[str, Any]) -> bool:
    return metrics["decision_rounds"] > MAX_DECISION_ROUNDS


def response_denial(calls: list[dict[str, Any]],
                    benchmark_names: AbstractSet[str]) -> dict[str, Any] | None:
    """Return existing denial diagnostics, without mutation or reader imports."""
    allowed = [call for call in calls
               if call["function"]["name"] in benchmark_names | {"submit_report"}]
    denied = [call for call in calls if call not in allowed]
    if denied:
        return {
            "termination_reason": "evaluator_tool_denied",
            "denied_tool_call_count": len(calls),
            "denied_tool_call_reason": "tool_not_allowed",
            "denied_allowed_tool_names": [call["function"]["name"] for call in allowed],
            "denied_tool_name_diagnostics": [
                {"sha256": hashlib.sha256(call["function"]["name"].encode("utf-8")).hexdigest(),
                 "length": len(call["function"]["name"])} for call in denied],
        }
    if len(calls) > 1 and any(call["function"]["name"] == "submit_report" for call in calls):
        return {
            "termination_reason": "evaluator_tool_denied",
            "denied_tool_call_count": len(calls),
            "denied_tool_call_reason": "mixed_submission_batch",
            "denied_allowed_tool_names": [call["function"]["name"] for call in calls],
        }
    return None
