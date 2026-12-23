from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections import Counter
from pathlib import Path
import sys

SCRIPT_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = SCRIPT_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from faultlens.rcaeval_paths import eval_runs_root  # noqa: E402


PRECHECK_CODES = {
    "input_token_limit", "context_limit", "invalid_model_request", "egress_denied",
    "rcaeval_budget_exceeded",
}
SAFE_DIAGNOSTIC_KEYS = {
    "stage", "failure_code", "durable_message_count", "request_message_count",
    "estimated_input_tokens", "max_input_tokens", "token_reserve",
    "model_context_tokens", "tool_names", "compaction_completed", "summary_present",
}
ALLOWED_TOOLS = {
    "describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary",
    "call_graph", "submit_report",
}


def _validated_run_dir(value: Path, allowed_root: Path) -> Path:
    candidate = value.expanduser()
    if candidate.is_symlink():
        raise ValueError("run directory must not be a symlink")
    run_dir = candidate.resolve()
    root = allowed_root.resolve()
    if run_dir.parent != root or run_dir.name in {"", ".", ".."}:
        raise ValueError("run directory must be a direct child of the configured RCAEval runs root")
    summary_path = run_dir / "run-summary.json"
    if summary_path.is_symlink():
        raise ValueError("run summary must not be a symlink")
    for name in ("overflow-response.sse", "overflow-response.sse.json"):
        if (run_dir / name).is_symlink():
            raise ValueError("run capture files must not be symlinks")
    return run_dir


def _write_summary(summary_path: Path, summary: dict[str, object]) -> None:
    temporary_path = summary_path.with_name(summary_path.name + ".tmp")
    if temporary_path.exists() or temporary_path.is_symlink():
        raise ValueError("summary temporary path already exists")
    try:
        with temporary_path.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(summary, ensure_ascii=False, indent=2) + "\\n")
        temporary_path.replace(summary_path)
    finally:
        temporary_path.unlink(missing_ok=True)


def _dsn_from_args_or_env(value: str | None) -> str:
    dsn = value or os.environ.get("FAULTLENS_EVAL_DATABASE_DSN")
    if not dsn:
        raise ValueError("a DSN is required via --dsn or FAULTLENS_EVAL_DATABASE_DSN")
    return dsn


def summarize_run(summary_path: Path, dsn: str) -> dict[str, object]:
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    result = summary["result"]
    events = result.get("model_call_events", [])
    for event in events:
        error_code = event.get("error_code")
        if error_code in PRECHECK_CODES:
            event["request_sent"] = False
            event["request_stage"] = "local_preflight"
        elif error_code == "response_limit" and type(event.get("response_bytes_observed")) is int:
            event["request_sent"] = True
            event["request_stage"] = "response_body_limit"
        elif error_code:
            event["request_sent"] = None
            event["request_stage"] = "transport_or_response_failure"
        else:
            event["request_sent"] = True
            event["request_stage"] = "response_received"
    summary["model_request_attempts"] = len(events)
    summary["model_http_requests_with_response"] = sum(event["request_sent"] is True for event in events)
    summary["local_preflight_rejections"] = {
        code: sum(event.get("error_code") == code for event in events)
        for code in sorted(PRECHECK_CODES)
        if any(event.get("error_code") == code for event in events)
    }

    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        failure_row = conn.execute(
            "SELECT result->'failure_context_snapshot' AS snapshot FROM rcaeval_case_results "
            "WHERE investigation_id=%s",
            (result["investigation_id"],),
        ).fetchone()
        failure_snapshot = failure_row["snapshot"] if failure_row is not None else None
        raw_tool_rows = conn.execute(
            "SELECT tool_name,arguments,result,status FROM investigation_tool_calls "
            "WHERE investigation_id=%s ORDER BY model_round,id",
            (result["investigation_id"],),
        ).fetchall()
    seen_arguments: set[str] = set()
    tool_trace = []
    for row in raw_tool_rows:
        arguments = row["arguments"]
        canonical_arguments = json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        signature = hashlib.sha256((row["tool_name"] + "\\0" + canonical_arguments).encode()).hexdigest()
        payload = row["result"] or {}
        tool_trace.append({
            "tool_name": row["tool_name"] if row["tool_name"] in ALLOWED_TOOLS else "unknown",
            "execution_status": row["status"],
            "argument_keys": sorted(arguments) if isinstance(arguments, dict) else [],
            "argument_signature_sha256": signature,
            "same_tool_arguments_seen_before": signature in seen_arguments,
            "result_status": payload.get("status"),
            "result_bytes": len(json.dumps(payload, ensure_ascii=False).encode()),
            "evidence_count": len(payload.get("evidence_ids", [])),
            "partial": bool(payload.get("partial") or payload.get("truncated") or payload.get("warnings")),
        })
        seen_arguments.add(signature)
    summary["agent_path"] = {
        "model_turns": [
            {
                "call_index": event.get("call_index"),
                "decision_round": event.get("decision_round"),
                "advertised_tool_names": [name if name in ALLOWED_TOOLS else "unknown"
                                          for name in event.get("advertised_tool_names", [])],
                "tool_choice": event.get("tool_choice"),
                "response_finish_reason": event.get("response_finish_reason"),
                "response_tool_names": [name if name in ALLOWED_TOOLS else "unknown"
                                        for name in event.get("response_tool_names", [])],
                "tool_call_count": event.get("tool_call_count", 0),
                "estimated_input_tokens": event.get("estimated_input_tokens"),
                "request_stage": event.get("request_stage"),
                "error_code": event.get("error_code"),
                "response_bytes_observed": event.get("response_bytes_observed"),
                "response_limit_bytes": event.get("response_limit_bytes"),
                "response_chunks_observed": event.get("response_chunks_observed"),
                "failure_stage": event.get("failure_stage"),
            }
            for event in events
        ],
        "tool_executions": [
            {key: value for key, value in item.items()
             if key in {"tool_name", "status", "result_status", "evidence_ids"}}
            for item in result.get("tool_execution_summary", [])
        ],
        "tool_argument_trace": tool_trace,
        "evidence_completeness": result.get("evidence_summary", []),
        "context_message_count": result.get("context_message_count"),
        "context_roles": result.get("context_roles", []),
    }
    if isinstance(failure_snapshot, dict):
        durable_messages = failure_snapshot.get("durable_messages") or []
        request_messages = failure_snapshot.get("model_request_messages") or []
        raw_diagnostics = failure_snapshot.get("diagnostics") or {}
        summary["agent_path"]["failure_context"] = {
            "diagnostics": {key: value for key, value in raw_diagnostics.items() if key in SAFE_DIAGNOSTIC_KEYS},
            "durable_message_roles": dict(Counter(item.get("role") for item in durable_messages)),
            "model_request_message_roles": dict(Counter(item.get("role") for item in request_messages)),
            "durable_messages_json_bytes": len(json.dumps(durable_messages, ensure_ascii=False).encode()),
            "model_request_messages_json_bytes": len(json.dumps(request_messages, ensure_ascii=False).encode()),
        }

    capture_path = summary_path.parent / "overflow-response.sse"
    capture_metadata_path = capture_path.with_name(capture_path.name + ".json")
    if capture_path.is_file() and capture_metadata_path.is_file():
        metadata = json.loads(capture_metadata_path.read_text(encoding="utf-8"))
        raw = capture_path.read_bytes()
        totals: Counter[str] = Counter()
        tool_names: Counter[str] = Counter()
        invalid_frames = 0
        frames = raw.split(b"\n\n")
        complete_frames = frames[:-1] if frames[-1] == b"" else frames[:-1]
        for frame in complete_frames:
            if not frame:
                continue
            try:
                data = b"\n".join(line[5:].removeprefix(b" ") for line in frame.splitlines() if line.startswith(b"data:"))
                if not data or data == b"[DONE]":
                    continue
                chunk = json.loads(data)
                delta = chunk["choices"][0].get("delta", {})
                for field in ("reasoning_content", "content"):
                    value = delta.get(field)
                    if isinstance(value, str):
                        totals[field + "_bytes"] += len(value.encode("utf-8"))
                for call in delta.get("tool_calls", []):
                    function = call.get("function", {})
                    name = function.get("name")
                    if isinstance(name, str):
                        key = name if name in ALLOWED_TOOLS else "unknown:" + hashlib.sha256(name.encode()).hexdigest()[:12]
                        tool_names[key] += 1
                    arguments = function.get("arguments")
                    if isinstance(arguments, str):
                        totals["tool_argument_bytes"] += len(arguments.encode("utf-8"))
            except (ValueError, KeyError, TypeError, IndexError):
                invalid_frames += 1
        summary["raw_response_capture_analysis"] = {
            "metadata": {key: value for key, value in metadata.items()
                          if key in {"capture_reason", "response_limit_bytes", "response_bytes_observed", "response_chunks_observed"}},
            "complete_sse_frames": len(complete_frames),
            "invalid_or_unparseable_frames": invalid_frames,
            "field_payload_bytes": dict(totals),
            "tool_name_counts": dict(tool_names),
            "raw_body_bytes_examined": len(raw),
        }
    summary["budgeted_model_calls"] = result.get("budget_model_calls")
    summary["context_summary_calls"] = result.get("context_summary_calls")
    summary["response_body_limit_failures"] = sum(event.get("error_code") == "response_limit" for event in events)
    summary["model_http_requests"] = summary["model_http_requests_with_response"]
    result["total_model_http_requests"] = summary["model_http_requests_with_response"]
    result["model_request_attempts"] = summary["model_request_attempts"]
    summary["input_budget_diagnostic"] = {
        "run_max_input_tokens": 800000,
        "run_max_output_tokens": 16384,
        "run_model_context_tokens": 1000000,
        "run_token_reserve": 32768,
        "run_max_response_bytes": 1048576,
        "configured_max_context_bytes": 4096,
        "run_max_context_bytes": 262144,
        "run_used_configured_token_budget": True,
        "run_used_temporary_context_byte_override": True,
    }
    _write_summary(summary_path, summary)
    return {
        "model_request_attempts": summary["model_request_attempts"],
        "model_http_requests_with_response": summary["model_http_requests_with_response"],
        "local_preflight_rejections": summary["local_preflight_rejections"],
        "tool_call_batches": [turn["response_tool_names"] for turn in summary["agent_path"]["model_turns"]
                              if turn["response_tool_names"]],
        "tool_execution_count": len(result.get("tool_execution_summary", [])),
        "delivered": result.get("report_present"),
        "failure_code": result.get("failure_code"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Safely aggregate one RCAEval diagnostic run.")
    parser.add_argument("run_dir", type=Path, help="directory containing run-summary.json")
    parser.add_argument("--dsn", help="evaluation database DSN; defaults to FAULTLENS_EVAL_DATABASE_DSN")
    args = parser.parse_args(argv)
    run_dir = Path(args.run_dir).expanduser()
    try:
        run_dir = _validated_run_dir(run_dir, eval_runs_root())
    except ValueError:
        parser.error("run directory must be a non-symlink direct child of the configured RCAEval runs root")
    summary_path = run_dir / "run-summary.json"
    try:
        output = summarize_run(summary_path, _dsn_from_args_or_env(args.dsn))
    except (OSError, ValueError, KeyError, json.JSONDecodeError):
        parser.error("run summary or evaluator database input is unavailable or invalid")
    print(json.dumps(output, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
