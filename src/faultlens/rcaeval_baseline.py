"""Aggregate an evaluator-private six-case Worker run without exposing annotations."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import tempfile
from datetime import datetime, timezone
from typing import Any, Iterable

from faultlens.rcaeval_data import REFERENCE_REVISION, SPLIT_VERSION
from faultlens.rcaeval_paths import ensure_eval_directories, rcaeval_root, tracked_split_path

OFFICIAL_TOOLS = ["describe_case", "list_metrics", "get_metric", "search_logs",
                  "trace_summary", "call_graph", "submit_report"]


def _sum(records: list[dict[str, Any]], key: str) -> float | int | None:
    values = [value for record in records
              if isinstance((value := record.get(key)), (int, float))
              and not isinstance(value, bool)]
    return sum(values) if values else None


def aggregate_baseline(case_ids: list[str], records: Iterable[dict[str, Any]],
                        official_score: dict[str, Any], *, metadata: dict[str, Any]) -> dict[str, Any]:
    """Build separate official, delivery, evidence, process, time and cost metrics."""
    if (len(case_ids) != 6 or len(set(case_ids)) != 6
            or any(not isinstance(case_id, str)
                   or re.fullmatch(r"re2-ob-[0-9a-f]{32}", case_id) is None for case_id in case_ids)):
        raise ValueError("baseline requires exactly six distinct anonymous development case IDs")
    selected_cases = set(case_ids)
    by_case: dict[str, dict[str, Any]] = {}
    for record in records:
        case_id = record.get("case_id")
        if case_id in selected_cases:
            if case_id in by_case:
                raise ValueError("duplicate case result")
            by_case[case_id] = record
    rows = [by_case.get(case_id, {"case_id": case_id, "result": {}}) for case_id in case_ids]
    results: list[dict[str, Any]] = [
        result if isinstance((result := row.get("result")), dict) else {} for row in rows
    ]
    delivered = sum(result.get("delivery_status") == "delivered" for result in results)
    missing_results = sum(not result for result in results)
    reasons: dict[str, int] = {}
    for result in results:
        if result.get("delivery_status") != "delivered":
            reason = str(result.get("termination_reason") or "result_missing")
            reasons[reason] = reasons.get(reason, 0) + 1
    known_cost = [result["estimated_cost_usd"] for result in results
                  if isinstance(result.get("estimated_cost_usd"), (int, float))]
    # Only publish scorer aggregates; never serialize private answer labels or per-case rows.
    service = official_score.get("service") or {}
    scores = {"n_cases": 6, "n_predicted": official_score.get("n_predicted", 0),
              "service": {key: service.get(key) for key in ("n", "AC@1", "AC@3")}}
    context_metrics = {"tokens_before_compaction": "tokens_before_compaction",
                       "tokens_after_compaction": "tokens_after_compaction",
                       "peak_context_pressure": "peak_context_pressure"}
    unavailable_context = [name for name, key in context_metrics.items()
                          if not any(isinstance(result.get(key), (int, float)) for result in results)]
    public_metadata = {key: value for key, value in metadata.items()
                       if key in {"code_revision", "model", "prompt_sha256", "environment",
                                  "runtime_python", "tokenizer_sha256", "run_kind"}}
    return {
        "schema_version": 1,
        "case_ids": list(case_ids),
        "official_scores": scores,
        "delivery": {"delivered": delivered, "undelivered": 6 - delivered,
                      "delivery_rate": delivered / 6,
                      "missing_results": missing_results,
                      "missing_predictions": 6 - int(official_score.get("n_predicted", 0)),
                      "undelivered_reasons": reasons},
        "evidence": {"cases_with_tool_evidence": sum(bool(result.get("evidence_count", 0)) for result in results),
                     "evidence_count": _sum(results, "evidence_count"),
                     "complete": _sum(results, "evidence_complete_count"),
                     "partial": _sum(results, "evidence_partial_count"),
                     "failed": _sum(results, "evidence_failed_count"),
                     "pages_read": _sum(results, "evidence_pages_read"),
                     "pages_failed": _sum(results, "evidence_pages_failed")},
        "process": {"tool_calls": _sum(results, "tool_calls"),
                    "tool_failures": _sum(results, "tool_failures"),
                    "discovery_calls": _sum(results, "discovery_calls"),
                    "scope_expansion_count": _sum(results, "scope_expansion_count"),
                    "decision_rounds": _sum(results, "decision_rounds"),
                    "model_calls": _sum(results, "model_calls"),
                    "total_api_calls": _sum(results, "total_api_calls"),
                    "submit_calls": _sum(results, "submit_calls"),
                    "termination_reasons": {reason: sum(r.get("termination_reason") == reason for r in results)
                                             for reason in sorted({str(r.get("termination_reason")) for r in results
                                                                   if r.get("termination_reason")})}},
        "time": {"total_seconds": _sum(results, "elapsed_seconds"),
                 "observed_cases": sum(isinstance(r.get("elapsed_seconds"), (int, float)) for r in results)},
        "context": {"compaction_calls": _sum(results, "compaction_calls"),
                    "estimated_input_tokens_total": _sum(results, "estimated_input_tokens_total"),
                    "peak_input_tokens": max((r["peak_input_tokens"] for r in results
                                               if isinstance(r.get("peak_input_tokens"), (int, float))), default=None),
                    "tokens_before_compaction": _sum(results, "tokens_before_compaction"),
                    "tokens_after_compaction": _sum(results, "tokens_after_compaction"),
                    "peak_context_pressure": max((r["peak_context_pressure"] for r in results
                                                   if isinstance(r.get("peak_context_pressure"), (int, float))), default=None),
                    "unavailable_measurements": unavailable_context},
        "cost": {"known_total_usd": sum(known_cost) if known_cost else None,
                 "known_cases": len(known_cost), "unknown_cases": 6 - len(known_cost),
                 "advisory_limit_usd_per_case": 2.0, "hard_provider_cap": False},
        "metadata": {**public_metadata, "data_revision": REFERENCE_REVISION,
                     "split_version": SPLIT_VERSION, "tools": OFFICIAL_TOOLS,
                     "case_timeout_seconds": 900, "max_decision_rounds": 30,
                     "final_submit_round": 1, "auto_extend_cases": False},
    }


def aggregate_paired_baseline(
    case_ids: list[str], cold_records: Iterable[dict[str, Any]], cold_score: dict[str, Any],
    warm_records: Iterable[dict[str, Any]], warm_score: dict[str, Any], *, metadata: dict[str, Any],
) -> dict[str, Any]:
    """Report matched cold/warm evaluator outcomes without a composite score."""
    def index(records: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        by_case: dict[str, dict[str, Any]] = {}
        for record in records:
            case_id = record.get("case_id")
            if case_id in case_ids:
                if case_id in by_case:
                    raise ValueError("duplicate case result")
                by_case[case_id] = record
        if set(by_case) != set(case_ids):
            raise ValueError("paired baseline requires complete six-case pairs")
        return by_case

    cold_by_case, warm_by_case = index(cold_records), index(warm_records)
    cold = aggregate_baseline(case_ids, cold_by_case.values(), cold_score, metadata=metadata)
    warm = aggregate_baseline(case_ids, warm_by_case.values(), warm_score, metadata=metadata)
    metric_keys = ("discovery_calls", "tool_calls", "scope_expansion_count", "elapsed_seconds")
    deltas: dict[str, Any] = {}
    for key in metric_keys:
        cold_values = [cold_by_case[case_id]["result"].get(key) for case_id in case_ids]
        warm_values = [warm_by_case[case_id]["result"].get(key) for case_id in case_ids]
        if all(isinstance(value, (int, float)) and not isinstance(value, bool)
               for value in (*cold_values, *warm_values)):
            deltas[key] = {
                "cold_total": sum(cold_values), "warm_total": sum(warm_values),
                "warm_minus_cold": sum(warm_values) - sum(cold_values),
            }
        else:
            deltas[key] = None
    cold_pressure = cold["context"]["peak_context_pressure"]
    warm_pressure = warm["context"]["peak_context_pressure"]
    deltas["peak_context_pressure"] = (
        {"cold_max": cold_pressure, "warm_max": warm_pressure,
         "warm_minus_cold": warm_pressure - cold_pressure}
        if isinstance(cold_pressure, (int, float)) and isinstance(warm_pressure, (int, float))
        else None
    )
    deltas["report_delivery_rate"] = {
        "cold": cold["delivery"]["delivery_rate"],
        "warm": warm["delivery"]["delivery_rate"],
        "warm_minus_cold": warm["delivery"]["delivery_rate"] - cold["delivery"]["delivery_rate"],
    }
    return {"schema_version": 1, "case_ids": list(case_ids),
            "conditions": {"cold": cold, "warm": warm}, "paired_deltas": deltas,
            "metric_boundary": {
                "inject_time_is_evaluator_only": True,
                "historical_topology_is_not_current_evidence": True,
                "composite_score": None,
            }}


def anonymous_report(report: dict[str, Any]) -> str:
    """Stable JSON rendering with anonymous IDs and no answer-derived case detail."""
    return json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _load_official_score(answers_path: Path, prediction_rows: list[dict[str, Any]], case_ids: list[str], *, temporary_dir: Path) -> dict[str, Any]:
    answers = [json.loads(line) for line in answers_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    selected = [answer for answer in answers if answer.get("case_id") in set(case_ids)]
    if len(selected) != 6 or {row.get("case_id") for row in selected} != set(case_ids):
        raise ValueError("official answer set does not match the fixed smoke selection")
    import importlib
    import sys
    scorer_root = rcaeval_root()
    if str(scorer_root) not in sys.path:
        sys.path.insert(0, str(scorer_root))
    try:
        scorer = importlib.import_module("RCAEval.agent.predictions")
    except ImportError as exc:
        raise RuntimeError(
            "pinned RCAEval scorer is unavailable; configure RCAEVAL_ROOT or install it in this interpreter"
        ) from exc
    with tempfile.TemporaryDirectory(prefix="faultlens-rcaeval-", dir=temporary_dir) as temporary:
        predictions_path = Path(temporary) / "predictions.jsonl"
        predictions_path.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n"
                                                for row in prediction_rows), encoding="utf-8")
        validated = scorer.load_predictions(str(predictions_path), case_ids)
    score, _private_rows = scorer.evaluate(selected, validated)
    if not isinstance(score, dict):
        raise ValueError("official scorer returned an invalid score")
    return score


def _tokenizer_digest() -> str | None:
    path = os.environ.get("FAULTLENS_TOKENIZER_PATH")
    if not path:
        return None
    tokenizer_file = Path(path) / "tokenizer.json" if Path(path).is_dir() else Path(path)
    try:
        return hashlib.sha256(tokenizer_file.read_bytes()).hexdigest()
    except OSError:
        return None


def run_baseline(*, dsn: str, split_path: Path, answers_path: Path, output_path: Path,
                 metadata: dict[str, Any]) -> dict[str, Any]:
    """Read persisted Worker results, score the frozen six, and write aggregate JSON."""
    split = json.loads(split_path.read_text(encoding="utf-8"))
    case_ids = split.get("smoke")
    if (not isinstance(case_ids, list) or len(case_ids) != 6
            or not set(case_ids) <= set(split.get("splits", {}).get("development", []))):
        raise ValueError("frozen split does not contain six development smoke cases")
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        prediction_rows = conn.execute(
            "SELECT case_id,prediction FROM rcaeval_predictions "
            "WHERE case_id=ANY(%s)", (case_ids,)).fetchall()
        result_rows = conn.execute(
            "SELECT result->>'case_id' AS case_id,result FROM rcaeval_case_results "
            "WHERE result->>'case_id'=ANY(%s)", (case_ids,)).fetchall()
    records: dict[str, dict[str, Any]] = {}
    predictions = []
    seen_predictions: set[str] = set()
    for row in prediction_rows:
        cid = row["case_id"]
        if cid in seen_predictions:
            raise ValueError("multiple predictions exist for a smoke case")
        seen_predictions.add(cid)
        prediction = row["prediction"]
        if isinstance(prediction, dict) and isinstance(prediction.get("ranks"), list):
            predictions.append({"case_id": cid, "ranks": prediction["ranks"]})
    for row in result_rows:
        cid = row["case_id"]
        if cid:
            if cid in records:
                raise ValueError("multiple case results exist for a smoke case")
            records[cid] = {"case_id": cid, "result": row["result"]}
    score = _load_official_score(answers_path, predictions, case_ids, temporary_dir=output_path.parent)
    sample_result: dict[str, Any] = next((row["result"] for row in records.values()), {})
    report = aggregate_baseline(case_ids, records.values(), score, metadata={
        "code_revision": metadata.get("code_revision", sample_result.get("code_revision", os.environ.get("FAULTLENS_SOURCE_REVISION", "unknown"))),
        "model": metadata.get("model", sample_result.get("model", "unknown")),
        "prompt_sha256": metadata.get("prompt_sha256", sample_result.get("prompt_sha256", "unknown")),
        "environment": metadata.get("environment", platform.platform()),
        "runtime_python": metadata.get("runtime_python", platform.python_version()),
        "tokenizer_sha256": metadata.get("tokenizer_sha256", _tokenizer_digest()),
        "run_kind": metadata.get("run_kind", "persisted_worker_results"),
    })
    output_path.write_text(anonymous_report(report), encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", default=os.environ.get("FAULTLENS_DATABASE_DSN"))
    parser.add_argument("--split", type=Path, default=tracked_split_path())
    parser.add_argument("--answers", type=Path, default=None,
                        help="evaluator-private official answers JSONL")
    parser.add_argument("--output", type=Path, default=None,
                        help="new baseline result JSON path")
    parser.add_argument("--model", default=os.environ.get("FAULTLENS_MODEL", "unknown"))
    parser.add_argument("--prompt-sha256", default="unknown")
    parser.add_argument("--code-revision", default=os.environ.get("FAULTLENS_SOURCE_REVISION", "unknown"))
    args = parser.parse_args(argv)
    if not args.dsn:
        parser.error("--dsn or FAULTLENS_DATABASE_DSN is required")
    ensure_eval_directories()
    answers_path = args.answers or (
        ensure_eval_directories()[0] / "re2-ob-v3" / "answers.smoke.private.jsonl"
    )
    output_path = args.output or (
        ensure_eval_directories()[1] / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        / "baseline.json"
    )
    if not answers_path.is_file():
        parser.error("evaluator-private answers file is unavailable")
    if output_path.exists():
        parser.error("baseline output already exists; choose a fresh run path")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    run_baseline(dsn=args.dsn, split_path=args.split, answers_path=answers_path,
                 output_path=output_path, metadata={"model": args.model,
                 "prompt_sha256": args.prompt_sha256, "code_revision": args.code_revision})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
