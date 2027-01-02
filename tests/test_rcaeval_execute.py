"""Evaluator submission and supervised execution through authenticated status reads."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from types import SimpleNamespace
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
import httpx
import psycopg
from psycopg import sql
import pytest

from test_conversation_http import Harness, app
from test_rcaeval_worker import decision_limit_replies, reply
from faultlens import investigations, migrate, rcaeval_execute
from faultlens.api import create_app
from faultlens.config import Settings
from faultlens.investigations import SUBMIT_REPORT_TOOL
from faultlens.queue import create_queue
from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES
from faultlens.rcaeval_run import EvaluatorRun, record_result
from faultlens.supervisor import register_worker


ORIGIN = "http://127.0.0.1:8000"
CASE_ID = "re2-ob-" + "a" * 32
TOKENIZER = Path("D:/Repo/FaultLens/.local/deepseek-v41")
DSN = "host=127.0.0.1 port=55441 dbname=faultlens_rcaeval_real user=chen connect_timeout=3"


@pytest.fixture
def evaluator_site(monkeypatch, tmp_path):
    tokenizer = Path(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", TOKENIZER))
    if not (tokenizer / "tokenizer.json" if tokenizer.is_dir() else tokenizer).is_file():
        pytest.skip("fixed tokenizer is not installed")
    try:
        admin = psycopg.connect(DSN, autocommit=True)
    except psycopg.OperationalError:
        pytest.skip("loopback PostgreSQL evaluator test database is unavailable")
    schema = "eval_submission_" + uuid4().hex
    with admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            for key in list(os.environ):
                if key.startswith("FAULTLENS_"):
                    monkeypatch.delenv(key)
            for key, value in {
                "DATABASE_DSN": DSN + f" options='-c search_path={schema}'",
                "AUTH_USER": "runner-test-user", "AUTH_PASSWORD": "runner-test-password",
                "API_USERNAME": "runner-test-user", "API_PASSWORD": "runner-test-password",
                "MODEL_URL": "http://127.0.0.1:1/v1/chat/completions", "MODEL_NAME": "deepseek-flash",
                "MODEL_API_KEY": "runner-test-model-key", "MODEL_THINKING": "disabled",
                "MODEL_ALLOW_EGRESS": "true", "TOKENIZER_PATH": str(tokenizer),
                "PUBLIC_ORIGINS": '["' + ORIGIN + '"]',
                "MAX_INPUT_TOKENS": "1024", "MAX_OUTPUT_TOKENS": "128",
                "MODEL_CONTEXT_TOKENS": "2048", "TOKEN_RESERVE": "32",
                "SENSITIVE_PATTERNS": '["匿名案例"]',
            }.items():
                monkeypatch.setenv("FAULTLENS_" + key, value)
            migrate.main()
            env = dict(os.environ)
            settings = Settings.load()
            split_path = tmp_path / "split.json"
            split_path.write_text(
                '{"splits":{"development":["' + CASE_ID + '"],"validation":[],"test":[]}}',
                encoding="utf-8",
            )
            case_dir = tmp_path / "case-01"
            case_dir.mkdir()
            (case_dir / "task.json").write_text(
                '{"dataset":"re2-ob","case_id":"' + CASE_ID + '"}', encoding="utf-8",
            )
            api_env = dict(env)
            api_env["FAULTLENS_DATABASE_DSN"] = settings.dsn
            with TestClient(create_app(), base_url=ORIGIN, follow_redirects=False) as site:
                yield site, settings, api_env, split_path, case_dir
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _status_only(monkeypatch, site, *, unavailable=False, missing_case=False):
    """Transport for an API deployment with no legacy create route."""
    real_client = httpx.Client

    def dispatch(request: httpx.Request) -> httpx.Response:
        if request.method != "GET":
            return httpx.Response(405)
        if unavailable:
            raise httpx.ConnectError("test status API unavailable", request=request)
        if missing_case and request.url.path != "/api/investigations/references":
            return httpx.Response(404)
        response = site.get(request.url.path, headers=request.headers)
        return httpx.Response(response.status_code, content=response.content, headers=response.headers)

    monkeypatch.setattr(httpx, "Client", lambda **kwargs: real_client(
        **kwargs, transport=httpx.MockTransport(dispatch),
    ))


@pytest.mark.parametrize("certainty", ["inconclusive", "conclusive"])
def test_runner_creates_and_delivers_case_with_only_authenticated_status_reads(evaluator_site, monkeypatch, certainty):
    site, settings, env, split_path, case_dir = evaluator_site
    _status_only(monkeypatch, site)
    queue, _, _ = create_queue(settings)
    report = {
        "certainty": certainty, "coverage": "test coverage", "conclusion": "stub report",
        "evidence": [], "alternatives": ["not evaluated"], "gaps": ["no native Worker"],
        "recommendations": ["recheck"], "risks": ["not a live assessment"],
        "recovery_status": "unknown", "service_ranking": ["frontend"],
    }
    def child(command, *, env, **_):
        assert command[-2:] == ["-m", "faultlens.rcaeval_supervisor"]
        run = EvaluatorRun.load(env)
        assert run is not None and run.case_id == CASE_ID and run.case_dir == case_dir
        path = f"/api/investigations/{run.investigation_id}"
        assert site.get(path).status_code == 401
        queued = site.get(path, auth=(settings.auth_user, settings.auth_password)).json()
        assert queued["status"] == "queued" and queued["conversation_id"] is None
        with queue.open():
            job, = queue.job_manager.list_jobs(queue="investigations", status="todo")
        assert job.task_name == "faultlens.investigate"
        assert job.task_kwargs == {"investigation_id": str(run.investigation_id)}
        pool = site.app.state.pool
        worker_id = register_worker(pool)
        assert investigations.claim(pool, run.investigation_id, job.id + 1, worker_id) is None
        claimed = investigations.claim(pool, run.investigation_id, job.id, worker_id)
        assert claimed["model_context"] == [{
            "role": "user", "content": "请仅基于当前提供的[REDACTED]遥测进行调查；按证据提交报告。",
        }]
        material_ids = set()
        if certainty == "conclusive":
            observed = record_result(
                pool, run.investigation_id, job.id, worker_id, "case-evidence", "describe_case", {},
                {"status": "ok"}, 1, CASE_ID,
            )
            report["evidence"] = observed["evidence_ids"]
            material_ids.update(observed["evidence_ids"])
        prediction = {"case_id": CASE_ID, "ranks": ["frontend"]}
        assert investigations.complete(
            pool, run.investigation_id, job.id, report, material_ids, worker_run_id=worker_id,
            evaluation_prediction=(CASE_ID, prediction),
            evaluation_result={"case_id": CASE_ID, "delivery_status": "delivered"},
        ) is not None
        return SimpleNamespace(wait=lambda *, timeout: 0)

    monkeypatch.setattr(rcaeval_execute.subprocess, "Popen", child)
    result, = rcaeval_execute.execute_cases(
        api_url=ORIGIN, cases=[(CASE_ID, case_dir)], split_path=split_path, env=env,
    )
    assert result == {
        "case_id": CASE_ID, "investigation_id": str(UUID(result["investigation_id"])),
        "status": f"completed_{certainty}", "failure_code": None, "worker_exit_code": 0,
    }
    assert site.get(f"/api/investigations/{result['investigation_id']}", auth=(
        settings.auth_user, settings.auth_password,
    )).json()["report"] == report
    with psycopg.connect(settings.dsn) as conn:
        assert conn.execute("SELECT investigation_id, prediction FROM rcaeval_predictions").fetchone() == (
            UUID(result["investigation_id"]), {"case_id": CASE_ID, "ranks": ["frontend"]},
        )
        assert conn.execute("SELECT result FROM rcaeval_case_results").fetchone() == (
            {"case_id": CASE_ID, "delivery_status": "delivered"},
        )


@pytest.mark.parametrize("override, status", [
    ({"FAULTLENS_API_PASSWORD": "wrong-password"}, 401),
    ({}, 403),
])
def test_runner_preflights_authentication_and_origin_before_enqueue(evaluator_site, monkeypatch, override, status):
    site, settings, env, split_path, case_dir = evaluator_site
    _status_only(monkeypatch, site)
    # Use an unapproved API origin in the 403 scenario, keeping the status handler real.
    api_url = ORIGIN if status == 401 else "http://127.0.0.1:8001"
    monkeypatch.setattr(rcaeval_execute.subprocess, "Popen", lambda *a, **k: pytest.fail("started Worker"))
    with pytest.raises(httpx.HTTPStatusError) as exc:
        rcaeval_execute.execute_cases(
            api_url=api_url, cases=[(CASE_ID, case_dir)], split_path=split_path, env=env | override,
        )
    assert exc.value.response.status_code == status
    _assert_no_submission(settings)


@pytest.mark.parametrize("override, message", [
    ({"FAULTLENS_MODEL_ALLOW_EGRESS": "false"}, "does not permit model egress"),
    ({"FAULTLENS_MAX_INPUT_BYTES": "1"}, "input byte limit"),
])
def test_runner_checks_child_deployment_policy_before_enqueue(evaluator_site, monkeypatch, override, message):
    site, settings, env, split_path, case_dir = evaluator_site
    _status_only(monkeypatch, site)
    monkeypatch.setattr(rcaeval_execute.subprocess, "Popen", lambda *a, **k: pytest.fail("started Worker"))
    with pytest.raises(ValueError, match=message):
        rcaeval_execute.execute_cases(
            api_url=ORIGIN, cases=[(CASE_ID, case_dir)], split_path=split_path, env=env | override,
        )
    _assert_no_submission(settings)


def test_runner_does_not_enqueue_with_unreachable_status_api(evaluator_site, monkeypatch):
    site, settings, env, split_path, case_dir = evaluator_site
    _status_only(monkeypatch, site, unavailable=True)
    monkeypatch.setattr(rcaeval_execute.subprocess, "Popen", lambda *a, **k: pytest.fail("started Worker"))
    with pytest.raises(httpx.ConnectError):
        rcaeval_execute.execute_cases(
            api_url=ORIGIN, cases=[(CASE_ID, case_dir)], split_path=split_path, env=env,
        )
    _assert_no_submission(settings)


def test_runner_does_not_start_when_status_api_cannot_see_the_queued_case(evaluator_site, monkeypatch):
    site, settings, env, split_path, case_dir = evaluator_site
    _status_only(monkeypatch, site, missing_case=True)
    monkeypatch.setattr(rcaeval_execute.subprocess, "Popen", lambda *a, **k: pytest.fail("started Worker"))
    with pytest.raises(RuntimeError, match="status API cannot verify queued evaluator investigation") as exc:
        rcaeval_execute.execute_cases(
            api_url=ORIGIN, cases=[(CASE_ID, case_dir)], split_path=split_path, env=env,
        )
    with psycopg.connect(settings.dsn) as conn:
        investigation_id, = conn.execute("SELECT id FROM investigations WHERE status='queued'").fetchone()
    assert str(investigation_id) in str(exc.value)


def test_native_cli_queues_case_without_post_and_persists_budgeted_report(app: Harness, tmp_path):
    """One actual CLI invocation with a real status API, queue, and supervised Worker."""
    exports = tmp_path / "exports"
    split_path = tmp_path / "split.json"
    smoke = [CASE_ID, *(f"re2-ob-{index:032x}" for index in range(5))]
    split_path.write_text(json.dumps({
        "smoke": smoke, "splits": {"development": smoke, "validation": [], "test": []},
    }), encoding="utf-8")
    for index, case_id in enumerate(smoke, 1):
        case_dir = exports / f"case-{index:02}"
        case_dir.mkdir(parents=True)
        (case_dir / "task.json").write_text(json.dumps({
            "dataset": "re2-ob", "case_id": case_id, "schema_version": 1,
            "system": "Online Boutique", "inject_time": 1700000000,
            "standard_window": {"start": 1699999400, "end": 1700000600},
        }), encoding="utf-8")
        (case_dir / "metrics.csv").write_text("time,frontend_cpu\n1700000000,1.0\n", encoding="utf-8")
    app.env.update(
        FAULTLENS_API_USERNAME=app.env["FAULTLENS_AUTH_USER"],
        FAULTLENS_API_PASSWORD=app.env["FAULTLENS_AUTH_PASSWORD"],
        FAULTLENS_MAX_INPUT_TOKENS="16384", FAULTLENS_MODEL_CONTEXT_TOKENS="16512",
        FAULTLENS_MAX_CONTEXT_BYTES="262144", FAULTLENS_MAX_RESPONSE_BYTES="32768",
        NO_PROXY="127.0.0.1,localhost",
    )
    # Fail closed on a wrong tool surface; never give a production Worker
    # further scripted observations, even in a regression.
    observations = BENCHMARK_TOOL_NAMES | {"submit_report"}
    unexpected: list[list[str]] = []
    report = {
        "coverage": "stub observation", "certainty": "inconclusive", "conclusion": "stub report",
        "evidence": [], "alternatives": ["not evaluated"], "gaps": ["synthetic telemetry"],
        "recommendations": ["recheck"], "risks": ["not a live assessment"],
        "recovery_status": "unknown", "service_ranking": ["frontend"],
    }
    counts = decision_limit_replies(app, reply("submit_report", **report))
    respond = app.reply

    def bounded_reply(body):
        tools = [tool["function"]["name"] for tool in body.get("tools", [])]
        if (set(tools) == observations and counts["observations"] < 30
                or body.get("tools") == [SUBMIT_REPORT_TOOL] and counts["reports"] == 0
                and counts["observations"] == 30):
            return respond(body)
        unexpected.append(tools)
        return None

    app.reply = bounded_reply
    app.start()
    # Keep real validation and execution. Select one already-validated case at
    # the CLI's dispatch seam rather than changing the supported six-case CLI.
    cli_source = """
import os
import signal
import subprocess
import sys
from faultlens import rcaeval_execute as runner

processes = []
class TrackedProcess(subprocess.Popen):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        processes.append(self)

execute = runner.execute_cases
runner.execute_cases = lambda **kwargs: execute(**(kwargs | {'cases': kwargs['cases'][:1]}))
runner.subprocess.Popen = TrackedProcess
try:
    raise SystemExit(runner.main())
finally:
    for child in list(processes):
        if child.poll() is not None:
            continue
        if sys.platform == 'win32':
            subprocess.run(['taskkill', '/F', '/T', '/PID', str(child.pid)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        else:
            os.killpg(os.getpgrp(), signal.SIGKILL)
        child.wait(timeout=10)
"""
    # Launch a separate process group so failure cleanup is restricted to this
    # CLI and its descendants. No monkeypatch of native Supervisor or Worker.
    with subprocess.Popen([
        sys.executable, "-s", "-c", cli_source, "--api-url", app.origin,
        "--split", str(split_path), "--exports", str(exports), "--run-workers",
        "--exclusive-worker-confirmed",
    ], cwd=app.tmp, env=app.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, **(
            {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if sys.platform == "win32"
            else {"start_new_session": True}
        ),
    ) as cli:
        try:
            _, stderr = cli.communicate(timeout=70)
        finally:
            if cli.poll() is None:
                if sys.platform == "win32":
                    subprocess.run(["taskkill", "/F", "/T", "/PID", str(cli.pid)],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
                else:
                    os.killpg(cli.pid, signal.SIGKILL)
    assert cli.returncode == 0 and not unexpected, {
        "cli_returncode": cli.returncode, "timed_out_waiting_for_worker": "did not finish cleanly" in stderr,
        "unexpected_tool_names": unexpected, "model_http_calls": len(app.calls), "stub_counts": counts,
    }
    assert counts == {"observations": 30, "summaries": 0, "reports": 1}
    assert len(app.calls) == 31 and not app.reply_overflow
    assert app.calls[-1]["body"]["tool_choice"] == {"type": "function", "function": {"name": "submit_report"}}
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        (iid, job_id, status, conversation_id, worker_id), = conn.execute(
            "SELECT id,job_id,status,conversation_id,worker_run_id FROM investigations",
        ).fetchall()
        assert (status, conversation_id) == ("completed_inconclusive", None)
        assert conn.execute(
            "SELECT id,queue_name,task_name,status,args FROM procrastinate_jobs",
        ).fetchall() == [(job_id, "investigations", "faultlens.investigate", "succeeded", {"investigation_id": str(iid)})]
        assert conn.execute(
            "SELECT id,supervisor_id IS NOT NULL,child_started,exit_code,exited_at IS NOT NULL,"
            "reconciled_at IS NOT NULL FROM worker_runs",
        ).fetchall() == [(worker_id, True, True, 0, True, True)]
        assert conn.execute("SELECT 1 FROM turns").fetchall() == []
        assert conn.execute("SELECT investigation_id,case_id,prediction FROM rcaeval_predictions").fetchall() == [
            (iid, CASE_ID, {"case_id": CASE_ID, "ranks": ["frontend"]}),
        ]
        (result_iid, result), = conn.execute("SELECT investigation_id,result FROM rcaeval_case_results").fetchall()
    assert result_iid == iid and result["case_id"] == CASE_ID
    assert {key: result[key] for key in (
        "decision_rounds", "budget_model_calls", "total_api_calls", "compaction_calls", "submit_calls",
        "budget_trigger", "termination_reason", "delivery_status", "cost_status",
    )} == {
        "decision_rounds": 30, "budget_model_calls": 31, "total_api_calls": 31, "compaction_calls": 0,
        "submit_calls": 1, "budget_trigger": "decision_round_limit", "termination_reason": "report_submitted",
        "delivery_status": "delivered", "cost_status": "unknown",
    }
    assert result["model_call_events"][-1]["final_submission"] is True
    response = app.client.get(f"/api/investigations/{iid}")
    assert response.status_code == 200 and response.json()["report"] == report
    # The real API's safe audit events include the method on every request
    # (even before auth) and the route template/status on successful replies.
    events = [json.loads(line) for line in (app.tmp / "api-0.log").read_text(encoding="utf-8").splitlines()]
    starts = [event for event in events if event["event"] == "http_started"]
    completed = [(event["path"], event["status_code"]) for event in events if event["event"] == "http_completed"]
    assert ("/api/investigations/references", 200) in completed
    assert completed.count(("/api/investigations/{investigation_id}", 200)) >= 3
    assert starts and all(event["method"] == "GET" for event in starts)
    print("Native evaluator audit: " + json.dumps({
        "api_gets": len(starts), "api_posts": 0, "loopback_model_requests": len(app.calls),
        "decision_rounds": result["decision_rounds"], "submit_calls": result["submit_calls"],
        "compaction_calls": result["compaction_calls"], "worker_exit_code": 0,
    }, sort_keys=True))


def _assert_no_submission(settings):
    with psycopg.connect(settings.dsn) as conn:
        assert conn.execute("SELECT 1 FROM investigations").fetchone() is None
    queue, _, _ = create_queue(settings)
    with queue.open():
        assert not queue.job_manager.list_jobs(queue="investigations")
