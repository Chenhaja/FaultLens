import json
from pathlib import Path

import pytest

from faultlens.rcaeval_data import _select_smoke
from faultlens.rcaeval_baseline import aggregate_baseline, anonymous_report


def test_smoke_selects_broad_fault_coverage_only_from_development():
    dev = [
        {"case_id": f"re2-ob-{index:032x}", "fault": fault}
        for index, fault in enumerate(("cpu", "cpu", "disk", "disk", "mem", "delay", "loss", "socket"))
    ]
    selected = _select_smoke(dev)
    assert len(selected) == 6
    assert {case["fault"] for case in selected} == {"cpu", "disk", "mem", "delay", "loss", "socket"}
    assert all(case in dev for case in selected)


def test_report_keeps_misses_in_official_denominator_and_omits_private_details():
    selected = [f"re2-ob-{index:032x}" for index in range(6)]
    records = [
        {"case_id": selected[0], "prediction": {"case_id": selected[0], "ranks": ["frontend"]},
         "result": {"delivery_status": "delivered", "decision_rounds": 2, "model_calls": 3,
                    "total_api_calls": 3, "submit_calls": 1, "compaction_calls": 1,
                    "estimated_cost_usd": None, "cost_status": "unknown", "elapsed_seconds": 12,
                    "evidence_pages_read": 2, "evidence_pages_failed": 0,
                    "tool_calls": 2, "tool_failures": 0, "evidence_count": 2,
                    "evidence_complete_count": 2, "evidence_partial_count": 0, "evidence_failed_count": 0,
                    "tokens_before_compaction": 1200, "tokens_after_compaction": 600}},
    ]
    score = {"n_cases": 6, "n_predicted": 1, "service": {"n": 6, "AC@1": 1 / 6, "AC@3": 1 / 6}}
    report = aggregate_baseline(selected, records, score, metadata={"model": "stub", "tokenizer_path": "PRIVATE_PATH"})
    assert report["official_scores"] == {"n_cases": 6, "n_predicted": 1, "service": {"n": 6, "AC@1": 1 / 6, "AC@3": 1 / 6}}
    assert report["delivery"]["delivered"] == 1
    assert report["delivery"]["delivery_rate"] == 1 / 6
    assert report["delivery"]["undelivered"] == 5
    assert report["delivery"]["missing_results"] == 5
    assert report["delivery"]["missing_predictions"] == 5
    assert report["process"]["tool_calls"] == 2
    assert report["process"]["total_api_calls"] == 3
    assert report["process"]["model_calls"] == 3
    assert report["process"]["submit_calls"] == 1
    assert report["evidence"]["complete"] == 2
    assert report["context"]["tokens_before_compaction"] == 1200
    text = anonymous_report(report)
    for private in ("checkoutservice_cpu", "PRIVATE_PATH", "inventory.private", "source_case"):
        assert private not in text


def test_paired_baseline_reports_conditions_and_per_case_deltas_separately():
    from faultlens.rcaeval_baseline import aggregate_paired_baseline

    selected = [f"re2-ob-{index:032x}" for index in range(6)]
    cold = [
        {"case_id": case_id, "result": {
            "discovery_calls": 2, "tool_calls": 6, "scope_expansion_count": 1,
            "delivery_status": "delivered", "elapsed_seconds": 20,
            "peak_context_pressure": 0.2,
        }}
        for case_id in selected
    ]
    warm = [
        {"case_id": case_id, "result": {
            "discovery_calls": 1, "tool_calls": 4, "scope_expansion_count": 1,
            "delivery_status": "delivered", "elapsed_seconds": 15,
            "peak_context_pressure": 0.15,
        }}
        for case_id in selected
    ]
    cold_score = {"n_cases": 6, "n_predicted": 6, "service": {"n": 6, "AC@1": 0.5, "AC@3": 2 / 3}}
    warm_score = {"n_cases": 6, "n_predicted": 5, "service": {"n": 6, "AC@1": 1 / 3, "AC@3": 0.5}}

    report = aggregate_paired_baseline(
        selected, cold, cold_score, warm, warm_score, metadata={"model": "stub"},
    )

    assert report["conditions"]["cold"]["official_scores"]["service"]["AC@1"] == 0.5
    assert report["conditions"]["warm"]["official_scores"]["service"]["AC@3"] == 0.5
    assert report["conditions"]["cold"]["process"]["discovery_calls"] == 12
    assert report["conditions"]["warm"]["delivery"]["missing_predictions"] == 1
    assert report["paired_deltas"]["discovery_calls"]["warm_minus_cold"] == -6
    assert report["paired_deltas"]["tool_calls"]["warm_minus_cold"] == -12
    assert report["paired_deltas"]["scope_expansion_count"]["warm_minus_cold"] == 0
    assert report["paired_deltas"]["elapsed_seconds"]["warm_minus_cold"] == -30
    assert report["paired_deltas"]["peak_context_pressure"]["warm_minus_cold"] == pytest.approx(-0.05)
    assert "composite_score" not in report


def test_paired_baseline_rejects_unmatched_or_duplicate_case_records():
    from faultlens.rcaeval_baseline import aggregate_paired_baseline

    selected = [f"re2-ob-{index:032x}" for index in range(6)]
    record = {"case_id": selected[0], "result": {}}
    with pytest.raises(ValueError, match="complete six-case pairs"):
        aggregate_paired_baseline(selected, [record], {}, [record], {}, metadata={})


def test_baseline_refuses_duplicate_results_for_a_case():
    selected = [f"re2-ob-{index:032x}" for index in range(6)]
    duplicate = {"case_id": selected[0], "result": {"delivery_status": "failed"}}
    with pytest.raises(ValueError, match="duplicate case result"):
        aggregate_baseline(selected, [duplicate, duplicate], {}, metadata={})


def test_baseline_refuses_non_six_and_non_development_selection():
    with pytest.raises(ValueError):
        aggregate_baseline(["one"], [], {}, metadata={})
