"""Evaluator runner seam: migrated PostgreSQL, in-process authenticated reads, no native child."""
from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
import httpx
import psycopg
from psycopg import sql
import pytest

from faultlens import investigations, migrate, rcaeval_execute
from faultlens.api import create_app
from faultlens.config import Settings
from faultlens.queue import create_queue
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
        assert command[-2:] == ["-m", "faultlens.supervisor"]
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


def _assert_no_submission(settings):
    with psycopg.connect(settings.dsn) as conn:
        assert conn.execute("SELECT 1 FROM investigations").fetchone() is None
    queue, _, _ = create_queue(settings)
    with queue.open():
        assert not queue.job_manager.list_jobs(queue="investigations")
