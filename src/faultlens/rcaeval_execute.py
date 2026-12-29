"""Queue the frozen evaluator cases locally and read their outcomes through the authenticated API."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, TypedDict
from uuid import uuid4

import httpx

from faultlens.config import Settings
from faultlens.rcaeval_paths import eval_data_root, tracked_split_path


_CASE_QUESTION = "请仅基于当前提供的匿名案例遥测进行调查；按证据提交报告。"


_REQUIRED_ENV = (
    "FAULTLENS_DATABASE_DSN", "FAULTLENS_MODEL_URL", "FAULTLENS_MODEL_NAME",
    "FAULTLENS_MODEL_API_KEY", "FAULTLENS_TOKENIZER_PATH",
    "FAULTLENS_API_USERNAME", "FAULTLENS_API_PASSWORD",
)
_TERMINAL = {"completed", "completed_conclusive", "completed_inconclusive", "failed", "cancelled"}


class CaseExecutionResult(TypedDict):
    case_id: str
    investigation_id: str
    status: str
    failure_code: str | None
    worker_exit_code: int


def validate_inputs(split_path: Path, export_dir: Path, env: dict[str, str]) -> list[tuple[str, Path]]:
    """Validate only the exact frozen smoke exports and required runtime configuration."""
    missing = [name for name in _REQUIRED_ENV if not env.get(name)]
    if missing:
        raise ValueError("required evaluator environment configuration is missing")
    tokenizer_path = Path(env["FAULTLENS_TOKENIZER_PATH"])
    tokenizer_file = tokenizer_path / "tokenizer.json" if tokenizer_path.is_dir() else tokenizer_path
    if not tokenizer_file.is_file():
        raise ValueError("explicit tokenizer path must identify tokenizer.json")
    model_url = env["FAULTLENS_MODEL_URL"]
    from urllib.parse import urlsplit
    parsed_model = urlsplit(model_url)
    if parsed_model.scheme not in {"http", "https"} or not parsed_model.hostname:
        raise ValueError("model endpoint configuration is invalid")
    if not env["FAULTLENS_MODEL_NAME"].strip() or not env["FAULTLENS_MODEL_API_KEY"]:
        raise ValueError("model configuration is incomplete")
    if not env["FAULTLENS_DATABASE_DSN"].strip():
        raise ValueError("database configuration is incomplete")
    split = json.loads(split_path.read_text(encoding="utf-8"))
    smoke = split.get("smoke")
    development = split.get("splits", {}).get("development", [])
    if (not isinstance(smoke, list) or len(smoke) != 6 or len(set(smoke)) != 6
            or not set(smoke) <= set(development)):
        raise ValueError("frozen split must contain six development smoke cases")
    found: dict[str, Path] = {}
    for case_dir in export_dir.glob("case-*"):
        if not case_dir.is_dir() or case_dir.is_symlink():
            continue
        try:
            task = json.loads((case_dir / "task.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raise ValueError("each smoke export must contain valid task metadata") from None
        case_id = task.get("case_id")
        if task.get("dataset") != "re2-ob" or case_id not in smoke or case_id in found:
            raise ValueError("smoke exports must map uniquely to the frozen anonymous selection")
        if not any((case_dir / name).is_file() and not (case_dir / name).is_symlink()
                   for name in ("metrics.csv", "metrics.parquet")):
            raise ValueError("smoke export is missing its metrics input")
        found[case_id] = case_dir.resolve(strict=True)
    if set(found) != set(smoke):
        raise ValueError("exports must contain exactly the six frozen smoke cases")
    return [(case_id, found[case_id]) for case_id in smoke]


def _safe_url(value: str) -> str:
    from urllib.parse import urlsplit, urlunsplit
    parsed = urlsplit(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("API URL must be an http(s) origin/path without embedded credentials")
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", ""))


def _assert_exclusive_case(dsn: str, investigation_id: str | None) -> None:
    """Fail closed unless the database is idle or owns only this queued case."""
    import psycopg
    with psycopg.connect(dsn) as conn:
        investigations = conn.execute(
            "SELECT id FROM investigations WHERE status IN ('queued','running','recovering')"
        ).fetchall()
        conversations = conn.execute(
            "SELECT id FROM turns WHERE status IN ('queued','running','cancelling')"
        ).fetchall()
        workers = conn.execute(
            "SELECT id FROM worker_runs WHERE exited_at IS NULL AND reconciled_at IS NULL"
        ).fetchall()
    expected = [] if investigation_id is None else [investigation_id]
    found = [str(row[0]) for row in investigations]
    if found != expected or conversations or workers:
        raise RuntimeError("database is not isolated to this single evaluator case and one supervised Worker")


def execute_cases(*, api_url: str, cases: list[tuple[str, Path]], split_path: Path,
                  env: dict[str, str], condition: str = "cold",
                  topology_artifact: Path | None = None,
                  timeout: float = 930.0) -> list[CaseExecutionResult]:
    """Run anonymous cases against an isolated deployment sharing the supplied DB and policy."""
    if condition not in {"cold", "warm"} or (condition == "warm") != (topology_artifact is not None):
        raise ValueError("invalid evaluator topology condition")
    if topology_artifact is not None:
        from faultlens.rcaeval_topology import load_topology_artifact
        topology_artifact = topology_artifact.resolve(strict=True)
        artifact = load_topology_artifact(topology_artifact)
        if artifact["provenance"].get("split_sha256") != hashlib.sha256(split_path.read_bytes()).hexdigest():
            raise ValueError("topology artifact does not match evaluator freeze")
    url = _safe_url(api_url)
    if not cases:
        return []

    from faultlens import investigations
    from faultlens.db import create_pool
    from faultlens.queue import create_queue
    from faultlens.safety import SensitiveFailure, SensitivePolicy

    settings = Settings.load(env)
    if not settings.allow_egress:
        raise ValueError("evaluator deployment does not permit model egress")
    if len(_CASE_QUESTION.encode("utf-8")) > settings.max_input:
        raise ValueError("evaluator question exceeds the deployed input byte limit")
    try:
        safe_question, _ = SensitivePolicy(settings).process(_CASE_QUESTION)
    except SensitiveFailure:
        raise ValueError("evaluator question cannot be safely processed") from None
    fingerprint = hashlib.sha256((_CASE_QUESTION + "\0").encode("utf-8")).hexdigest()
    auth = (env["FAULTLENS_API_USERNAME"], env["FAULTLENS_API_PASSWORD"])
    results: list[CaseExecutionResult] = []
    origin = url.split("/", 3)[0] + "//" + url.split("/", 3)[2]
    with ExitStack() as stack:
        client = stack.enter_context(httpx.Client(base_url=url, auth=auth, headers={"Origin": origin}, timeout=20.0))
        # Keep the existing Basic/Origin gate before local writes. The status
        # API must be deployed on the same schema and with the same policy.
        preflight = client.get("/api/investigations/references")
        preflight.raise_for_status()
        queue, _, task = create_queue(settings)
        stack.callback(queue.close)
        pool = stack.enter_context(create_pool(settings))
        for case_id, case_dir in cases:
            _assert_exclusive_case(settings.dsn, None)
            submitted = investigations.create_independent(pool, task, uuid4(), fingerprint, safe_question)
            investigation_id = str(submitted["id"])
            try:
                response = client.get(f"/api/investigations/{investigation_id}")
                response.raise_for_status()
                visible = response.json()
            except (httpx.HTTPError, ValueError):
                visible = None
            if not isinstance(visible, dict) or visible.get("id") != investigation_id or visible.get("status") != "queued":
                # A committed job may be present in a mismatched DSN; report
                # its identity without launching a child or retrying creation.
                raise RuntimeError(
                    "status API cannot verify queued evaluator investigation " + investigation_id
                )
            _assert_exclusive_case(settings.dsn, investigation_id)
            worker_env = dict(env)
            worker_env.update({
                "FAULTLENS_RCAEVAL_INVESTIGATION": investigation_id,
                "FAULTLENS_RCAEVAL_CASE": str(case_dir),
                "FAULTLENS_RCAEVAL_ID": case_id,
                "FAULTLENS_RCAEVAL_SPLIT": str(split_path.resolve(strict=True)),
                "FAULTLENS_RCAEVAL_TOPOLOGY_CONDITION": condition,
                **({"FAULTLENS_RCAEVAL_TOPOLOGY_ARTIFACT": str(topology_artifact)}
                   if topology_artifact is not None else {}),
            })
            process = subprocess.Popen(
                [sys.executable, "-s", "-m", "faultlens.rcaeval_supervisor"],
                cwd=Path(__file__).resolve().parents[2], env=worker_env,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            deadline = time.monotonic() + timeout
            terminal = False
            while time.monotonic() < deadline:
                response = client.get(f"/api/investigations/{investigation_id}")
                response.raise_for_status()
                detail: dict[str, Any] = response.json()
                if detail.get("status") in _TERMINAL:
                    terminal = True
                    break
                if process.poll() is not None:
                    raise RuntimeError("supervised native Worker exited before the case reached a terminal state")
                time.sleep(0.25)
            if not terminal:
                raise TimeoutError("case execution exceeded its evaluator deadline; supervised Worker left running safely")
            try:
                exit_code = process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                raise TimeoutError("terminal case was saved but supervised Worker did not finish cleanly") from None
            if exit_code != 0 and detail.get("status") not in _TERMINAL:
                raise RuntimeError("supervised native Worker exited without a terminal investigation")
            results.append({
                "case_id": case_id,
                "investigation_id": investigation_id,
                "status": str(detail.get("status")),
                "failure_code": detail.get("failure_code") if isinstance(detail.get("failure_code"), str) else None,
                "worker_exit_code": exit_code,
            })
            if detail.get("failure_code") == "evaluator_tool_denied":
                raise RuntimeError("evaluator_tool_denied: stopping before launching further cases")
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default=os.environ.get("FAULTLENS_API_URL"), required=os.environ.get("FAULTLENS_API_URL") is None)
    parser.add_argument("--split", type=Path, default=tracked_split_path())
    parser.add_argument("--exports", type=Path,
                        default=eval_data_root() / "re2-ob-v3" / "exports")
    parser.add_argument("--condition", choices=("cold", "warm"), default="cold")
    parser.add_argument("--topology-artifact", type=Path)
    parser.add_argument("--run-workers", action="store_true", help="submit cases and run native Workers; may call the configured model")
    parser.add_argument("--exclusive-worker-confirmed", action="store_true",
                        help="confirm all other Worker consumers of this database are stopped")
    args = parser.parse_args(argv)
    try:
        cases = validate_inputs(args.split, args.exports, dict(os.environ))
        url = _safe_url(args.api_url)
        if (args.condition == "warm") != (args.topology_artifact is not None):
            raise ValueError("warm condition requires exactly one topology artifact")
        if args.topology_artifact is not None:
            from faultlens.rcaeval_topology import load_topology_payload
            load_topology_payload(args.topology_artifact)
    except OSError:
        parser.error("evaluator input path could not be read")
    except (ValueError, json.JSONDecodeError) as exc:
        parser.error(str(exc))
    if not args.run_workers:
        print("Validated six frozen anonymous smoke exports; no API or model calls made. Use --run-workers to execute.")
        return 0
    if not args.exclusive_worker_confirmed:
        parser.error("--exclusive-worker-confirmed is required before starting evaluator Workers")
    execute_cases(api_url=url, cases=cases, split_path=args.split, env=dict(os.environ),
                  condition=args.condition, topology_artifact=args.topology_artifact)
    print("Six frozen smoke cases reached terminal states; inspect persisted anonymous records before separate aggregation.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
