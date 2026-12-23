from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from typing import Any

SCRIPT_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = SCRIPT_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from faultlens.rcaeval_paths import (  # noqa: E402
    canonical_root,
    eval_data_root,
    eval_runs_root,
    rcaeval_root,
    tracked_split_path,
)

CASE_TIMEOUT_SECONDS = 900
MAX_BUDGETED_MODEL_CALLS = 31
MODEL_LIMIT_KEYS = (
    "FAULTLENS_MAX_INPUT_TOKENS", "FAULTLENS_MAX_OUTPUT_TOKENS",
    "FAULTLENS_MODEL_CONTEXT_TOKENS", "FAULTLENS_TOKEN_RESERVE",
    "FAULTLENS_MODEL_TIMEOUT_SECONDS", "FAULTLENS_MAX_INPUT_BYTES",
    "FAULTLENS_MAX_CONTEXT_BYTES", "FAULTLENS_MAX_RESPONSE_BYTES",
)


def read_model_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key.strip() in {
            "FAULTLENS_MODEL_URL", "FAULTLENS_MODEL_NAME", "FAULTLENS_MODEL_API_KEY",
            "FAULTLENS_MODEL_THINKING", *MODEL_LIMIT_KEYS,
        }:
            values[key.strip()] = value
    return values


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def main() -> None:
    from faultlens.rcaeval_execute import execute_cases, validate_inputs

    parser = argparse.ArgumentParser()
    parser.add_argument("--case-id", required=True)
    parser.add_argument("--run-name", required=True)
    parser.add_argument("--condition", choices=("cold", "warm"), default="cold")
    parser.add_argument("--topology-artifact", type=Path)
    parser.add_argument(
        "--run-live-model", action="store_true",
        help="explicitly authorize the bounded live model calls for this one diagnostic case",
    )
    args = parser.parse_args()
    if not args.run_live_model:
        parser.error("--run-live-model is required before any model/API activity")
    if (args.condition == "warm") != (args.topology_artifact is not None):
        raise RuntimeError("warm runs require exactly one topology artifact")

    dsn = os.environ.get("FAULTLENS_EVAL_DATABASE_DSN")
    if not dsn:
        raise RuntimeError("FAULTLENS_EVAL_DATABASE_DSN is required")
    canonical_root_path = canonical_root()
    model_env_file = Path(os.environ.get(
        "FAULTLENS_MODEL_ENV_FILE", str(canonical_root_path / ".env.real-model")
    )).expanduser().resolve()
    tokenizer = Path(os.environ.get(
        "FAULTLENS_TOKENIZER_PATH", str(canonical_root_path / ".local" / "deepseek-v41")
    )).expanduser().resolve()
    scorer_root = rcaeval_root()
    scorer_deps_value = os.environ.get("RCAEVAL_DEPS")
    scorer_deps = Path(scorer_deps_value).expanduser().resolve() if scorer_deps_value else None
    if not model_env_file.is_file() or not (tokenizer / "tokenizer.json").is_file():
        raise RuntimeError("configured model environment or fixed tokenizer is unavailable")
    model = read_model_env(model_env_file)
    if not all(model.get(key) for key in (
        "FAULTLENS_MODEL_URL", "FAULTLENS_MODEL_NAME", "FAULTLENS_MODEL_API_KEY",
        "FAULTLENS_MODEL_THINKING",
    )):
        raise RuntimeError("configured model settings are incomplete")

    for key in MODEL_LIMIT_KEYS:
        if key in model:
            if key == "FAULTLENS_MAX_RESPONSE_BYTES" and model[key] == "256*1024":
                model[key] = str(256 * 1024)
            elif not model[key].isdigit():
                raise RuntimeError("configured model limit is not an integer")
    if Path(args.run_name).name != args.run_name or not args.run_name.startswith("rcaeval-"):
        raise RuntimeError("run name must be a fresh rcaeval-* directory name")
    if not any(key in model for key in MODEL_LIMIT_KEYS):
        raise RuntimeError("configured model limits are missing")
    expected_model = {
        "FAULTLENS_MODEL_NAME": "deepseek-flash",
        "FAULTLENS_MODEL_THINKING": "disabled",
    }
    if any(model.get(key) != value for key, value in expected_model.items()):
        raise RuntimeError("configured model profile differs from the verified profile")

    runs_root = eval_runs_root()
    runs_root.mkdir(parents=True, exist_ok=True)
    run_dir = runs_root / args.run_name
    if run_dir.exists():
        raise RuntimeError("diagnostic run directory already exists; refusing to reuse or overwrite it")
    run_dir.mkdir()
    api_log = run_dir / "api.log"
    finished_path = run_dir / "run-summary.json"

    import secrets

    port = free_port()
    api_url = f"http://127.0.0.1:{port}"
    username, password = secrets.token_hex(12), secrets.token_urlsafe(32)
    diff = subprocess.check_output(["git", "diff", "--binary", "HEAD"], cwd=SCRIPT_ROOT)
    source_revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=SCRIPT_ROOT, text=True).strip()
    source_revision += "+dirty-" + hashlib.sha256(diff).hexdigest()[:16]

    python_path = [str(SRC_ROOT)]
    if scorer_deps is not None:
        python_path.append(str(scorer_deps))
    python_path.append(str(scorer_root))
    env = {key: value for key, value in os.environ.items() if not key.startswith("FAULTLENS_")}
    env.update(model)
    env.update({
        "PYTHONPATH": os.pathsep.join(python_path),
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "FAULTLENS_DATABASE_DSN": dsn,
        "FAULTLENS_AUTH_USER": username,
        "FAULTLENS_AUTH_PASSWORD": password,
        "FAULTLENS_API_USERNAME": username,
        "FAULTLENS_API_PASSWORD": password,
        "FAULTLENS_PUBLIC_ORIGINS": json.dumps([api_url]),
        "FAULTLENS_TOKENIZER_PATH": str(tokenizer),
        "FAULTLENS_MODEL_ALLOW_EGRESS": "true",
        "FAULTLENS_MAX_CONTEXT_BYTES": "262144",
        "FAULTLENS_MODEL_RESPONSE_CAPTURE_PATH": str(run_dir / "overflow-response.sse"),
        "FAULTLENS_SOURCE_REVISION": source_revision,
    })
    for prefix in ("PROMETHEUS", "LOKI", "TEMPO"):
        for suffix in ("URL", "USERNAME", "PASSWORD", "BEARER_TOKEN"):
            env.pop(f"FAULTLENS_{prefix}_{suffix}", None)

    migration_log_path = run_dir / "migration.log"
    with migration_log_path.open("ab") as migration_log:
        migrated = subprocess.run(
            [sys.executable, "-s", "-m", "faultlens.migrate"], cwd=SCRIPT_ROOT, env=env,
            stdout=subprocess.DEVNULL, stderr=migration_log, timeout=60,
        )
    if migrated.returncode != 0:
        raise RuntimeError("isolated evaluator database migration failed; inspect local migration.log")

    split_path = tracked_split_path()
    exports = eval_data_root() / "re2-ob-v3" / "exports"
    cases = validate_inputs(split_path, exports, env)
    if len(cases) != 6:
        raise RuntimeError("frozen development smoke input is not exactly six cases")
    selected = {case_id: case_dir for case_id, case_dir in cases}
    if args.case_id not in selected:
        raise RuntimeError("requested case is not in the frozen six-case development smoke set")
    selected_case_id, selected_case = args.case_id, selected[args.case_id]
    import psycopg
    with psycopg.connect(dsn) as conn:
        prior_investigation_ids = [str(row[0]) for row in conn.execute(
            "SELECT investigation_id FROM rcaeval_case_results WHERE result->>'case_id'=%s",
            (selected_case_id,),
        ).fetchall()]

    api_log_stream = api_log.open("xb")
    try:
        api = subprocess.Popen(
            [sys.executable, "-s", "-m", "uvicorn", "faultlens.api:create_app", "--factory",
             "--host", "127.0.0.1", "--port", str(port)],
            cwd=SCRIPT_ROOT, env=env, stdin=subprocess.DEVNULL,
            stdout=api_log_stream, stderr=subprocess.STDOUT,
        )
    except Exception:
        api_log_stream.close()
        raise
    result_record: dict[str, Any] | None = None
    execution: dict[str, Any] | None = None
    run_error: str | None = None
    try:
        ready_by = time.monotonic() + 30
        while time.monotonic() < ready_by:
            if api.poll() is not None:
                raise RuntimeError("isolated evaluator API exited during startup")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("isolated evaluator API startup timed out")
        executions = execute_cases(
            api_url=api_url, cases=[(selected_case_id, selected_case)],
            split_path=split_path, env=env, timeout=CASE_TIMEOUT_SECONDS + 30,
            condition=args.condition, topology_artifact=args.topology_artifact,
        )
        execution = executions[0] if executions else None
    except Exception as exc:
        run_error = type(exc).__name__
    finally:
        if api.poll() is None:
            api.terminate()
            try:
                api.wait(timeout=15)
            except subprocess.TimeoutExpired:
                api.kill()
                api.wait()
        api_log_stream.close()

    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        if execution is None:
            recovered = conn.execute(
                "SELECT i.id,i.status,i.failure_code,r.result FROM investigations i "
                "JOIN rcaeval_case_results r ON r.investigation_id=i.id "
                "WHERE r.result->>'case_id'=%s AND NOT (i.id=ANY(%s::uuid[])) "
                "ORDER BY i.created_at DESC LIMIT 1",
                (selected_case_id, prior_investigation_ids),
            ).fetchone()
            if recovered is not None and recovered["status"] in {
                "completed_conclusive", "completed_inconclusive", "failed", "cancelled",
            }:
                execution = {
                    "case_id": selected_case_id,
                    "investigation_id": str(recovered["id"]),
                    "status": recovered["status"],
                    "failure_code": recovered["failure_code"],
                    "worker_exit_code": None,
                    "recovered_from_persisted_terminal_state": True,
                }
        results = conn.execute(
            "SELECT i.id AS investigation_id,i.status,i.failure_code,i.model_context,"
            "r.result FROM investigations i LEFT JOIN rcaeval_case_results r ON r.investigation_id=i.id "
            "WHERE i.id=%s",
            (execution["investigation_id"],) if execution is not None else ("00000000-0000-0000-0000-000000000000",),
        ).fetchall()
        if results:
            row = results[0]
            tool_rows = conn.execute(
                "SELECT tool_name,status,result->>'status' AS result_status,"
                "result->'evidence_ids' AS evidence_ids FROM investigation_tool_calls "
                "WHERE investigation_id=%s ORDER BY model_round,id",
                (row["investigation_id"],),
            ).fetchall()
            evidence_rows = conn.execute(
                "SELECT source,completeness,count(*) AS count FROM investigation_evidence "
                "WHERE investigation_id=%s GROUP BY source,completeness ORDER BY source,completeness",
                (row["investigation_id"],),
            ).fetchall()
            model_context = row["model_context"] or []
            call_result = row["result"] or {}
            result_record = {
                "investigation_id": str(row["investigation_id"]),
                "case_id": selected_case_id,
                "status": row["status"],
                "failure_code": row["failure_code"],
                "worker_exit_code": execution.get("worker_exit_code") if execution is not None else None,
                "summary_recovered_from_persisted_terminal_state": bool(execution and execution.get("recovered_from_persisted_terminal_state")),
                "delivery_status": call_result.get("delivery_status"),
                "termination_reason": call_result.get("termination_reason"),
                "decision_rounds": call_result.get("decision_rounds"),
                "total_model_http_requests": call_result.get("total_api_calls"),
                "budget_model_calls": call_result.get("budget_model_calls"),
                "context_summary_calls": call_result.get("context_summary_calls"),
                "submit_calls": call_result.get("submit_calls"),
                "estimated_input_tokens_total": call_result.get("estimated_input_tokens_total"),
                "peak_input_tokens": call_result.get("peak_input_tokens"),
                "cost_status": call_result.get("cost_status"),
                "model_call_events": call_result.get("model_call_events", []),
                "tool_execution_summary": [dict(tool) for tool in tool_rows],
                "evidence_summary": [dict(item) for item in evidence_rows],
                "context_message_count": len(model_context),
                "context_roles": [item.get("role") for item in model_context],
                "report_present": call_result.get("delivery_status") == "delivered",
            }
    if result_record is None:
        result_record = {"case_id": selected_case_id, "run_error_type": run_error or "no_case_result"}
    elif run_error:
        result_record["runner_error_type"] = run_error

    summary = {
        "run_kind": "single_model_rcaeval_diagnostic",
        "source_revision": source_revision,
        "model": model["FAULTLENS_MODEL_NAME"],
        "case_id": selected_case_id,
        "condition": args.condition,
        "topology_artifact": str(args.topology_artifact) if args.topology_artifact else None,
        "case_timeout_seconds": CASE_TIMEOUT_SECONDS,
        "max_budgeted_model_calls": MAX_BUDGETED_MODEL_CALLS,
        "retry_policy": "none",
        "live_telemetry_queries": 0,
        "model_http_requests": (result_record.get("total_model_http_requests") or 0),
        "result": result_record,
        "database": "configured evaluator database; credentials omitted",
        "api_log": "api.log (local protocol/status diagnostics; never publish credentials)",
    }
    finished_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "summary": str(finished_path),
        "case_id": selected_case_id,
        "status": result_record.get("status"),
        "termination_reason": result_record.get("termination_reason"),
        "model_http_requests": summary["model_http_requests"],
        "delivered": result_record.get("delivery_status") == "delivered",
        "cost_status": result_record.get("cost_status"),
    }, ensure_ascii=False))
    if (result_record.get("budget_model_calls") or 0) > MAX_BUDGETED_MODEL_CALLS:
        raise RuntimeError("budgeted model call limit invariant was exceeded")
    if execution is None:
        raise RuntimeError("case runner failed without a persisted terminal evaluator result")


if __name__ == "__main__":
    main()
