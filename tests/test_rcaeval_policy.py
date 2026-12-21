"""Evaluator policy tests: no server, database, tokenizer, or model calls."""
import hashlib
from itertools import product

import pytest

from faultlens import rcaeval_policy as policy
from faultlens.rcaeval_run import classify_result


@pytest.mark.parametrize(("status", "partial", "truncated", "warnings", "error"), list(product(
    [None, "ok", "partial", "failed", "unavailable"],
    [None, False, True, 1, "yes"],
    [None, False, True, 1, "yes"],
    [None, [], ["limited"]],
    [False, True],
)))
def test_classification_preserves_both_legacy_rules(status, partial, truncated, warnings, error):
    result = {"status": status, "partial": partial, "truncated": truncated, "warnings": warnings}
    if error:
        result["error"] = None  # Presence, not truthiness, denotes failure.
    failed = status in {"failed", "unavailable"} or error
    persisted_partial = partial is True or truncated is True or bool(warnings)
    metrics_partial = bool(partial or truncated or warnings)
    before = dict(result)
    assert classify_result(result) == ("failed" if failed else "partial" if persisted_partial else "complete")
    assert classify_result(result, metrics=True) == ("failed" if failed else "partial" if metrics_partial else "complete")
    assert result == before


def test_empty_result_is_complete():
    assert classify_result({}) == classify_result({}, metrics=True) == "complete"


def test_initial_metrics_are_fresh_and_preserve_metadata():
    kwargs = dict(case_id="case", condition="warm", model="stub",
                  report_instructions="instructions", code_revision="revision")
    metrics = policy.initial_metrics(**kwargs)
    assert metrics["case_id"] == "case"
    assert metrics["topology_condition"] == "warm"
    assert metrics["model"] == "stub"
    assert metrics["code_revision"] == "revision"
    assert metrics["prompt_sha256"] == hashlib.sha256(b"instructions").hexdigest()
    assert metrics["max_decision_rounds"] == 30
    assert metrics["case_timeout_seconds"] == 900
    assert metrics["estimated_cost_limit_usd"] == 2.0
    assert metrics["cost_limit_is_advisory"] is True
    assert metrics["outcome"] == "undelivered"
    assert metrics["budget_trigger"] is None
    assert metrics["cost_status"] == "unknown"
    for key in ("estimated_cost_usd", "tokens_before_compaction", "tokens_after_compaction"):
        assert metrics[key] is None
    for key in ("decision_rounds", "submit_calls", "compaction_calls", "budget_model_calls",
                "context_summary_calls", "model_calls", "total_api_calls", "total_model_api_calls",
                "tool_calls", "tool_failures", "evidence_count", "evidence_complete_count",
                "evidence_partial_count", "evidence_failed_count", "elapsed_seconds",
                "estimated_input_tokens_total", "peak_input_tokens", "peak_context_pressure"):
        assert metrics[key] == 0
    metrics["model_call_events"].append({"call_index": 1})
    assert policy.initial_metrics(**kwargs)["model_call_events"] == []


@pytest.mark.parametrize("rounds", [0, 29, 30, 31])
@pytest.mark.parametrize("calls", [0, 30, 31, 32])
@pytest.mark.parametrize("compaction", [False, True])
def test_budget_boundaries(rounds, calls, compaction):
    metrics = {"decision_rounds": rounds, "budget_model_calls": calls}
    assert policy.report_only(metrics) == (rounds >= 30)
    assert policy.decision_budget_exceeded(metrics) == (rounds > 30)
    assert policy.model_call_limit_reached(metrics, compaction=compaction) == (not compaction and calls >= 31)
    assert metrics == {"decision_rounds": rounds, "budget_model_calls": calls}


def tool(name):
    return {"function": {"name": name}}


@pytest.mark.parametrize("names", [[], ["read"], ["read", "read"], ["submit_report"]])
def test_allowed_responses(names):
    assert policy.response_denial([tool(name) for name in names], frozenset({"read"})) is None


@pytest.mark.parametrize("names", [
    ["read", "submit_report"], ["submit_report", "read"], ["submit_report", "submit_report"],
])
def test_mixed_submission_denial(names):
    assert policy.response_denial([tool(name) for name in names], {"read"}) == {
        "termination_reason": "evaluator_tool_denied",
        "denied_tool_call_count": len(names),
        "denied_tool_call_reason": "mixed_submission_batch",
        "denied_allowed_tool_names": names,
    }


def test_unknown_tools_take_precedence_and_names_are_hashed():
    calls = [tool(name) for name in ["read", "submit_report", "private-name", "private-name"]]
    before = repr(calls)
    denial = policy.response_denial(calls, {"read"})
    assert denial == {
        "termination_reason": "evaluator_tool_denied",
        "denied_tool_call_count": 4,
        "denied_tool_call_reason": "tool_not_allowed",
        "denied_allowed_tool_names": ["read", "submit_report"],
        "denied_tool_name_diagnostics": [
            {"sha256": hashlib.sha256(b"private-name").hexdigest(), "length": 12},
            {"sha256": hashlib.sha256(b"private-name").hexdigest(), "length": 12},
        ],
    }
    assert repr(calls) == before
