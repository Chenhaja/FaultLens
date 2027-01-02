"""Lifecycle acceptance through isolated PostgreSQL, HTTP and native workers."""
from __future__ import annotations

import json
from typing import Any
from uuid import uuid4

import psycopg
import pytest

from test_conversation_http import Harness, ROOT, app
from test_prometheus_http import PrometheusFixture
from test_recovery_http import ONCE
from faultlens.tool_pipeline import user_progress


def test_user_progress_contract_silences_mechanical_calls_and_exposes_safe_meaningful_steps() -> None:
    before = user_progress("prometheus_query")
    after = user_progress("prometheus_query", {"status": "success", "evidence_ids": ["one", "two"]})
    assert before is not None and before.rationale and before.next_step
    assert after is not None and after.observation == "已取得 2 份观测材料。"
    assert after.next_step
    assert user_progress("prometheus_read_evidence") is None
    assert user_progress("submit_report") is None


def response(*calls: tuple[str, str, Any]) -> dict[str, Any]:
    return {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [
            {"id": identifier, "type": "function", "function": {
                "name": name, "arguments": arguments if isinstance(arguments, str) else json.dumps(arguments),
            }} for identifier, name, arguments in calls
        ],
    }}]}


def report() -> dict[str, Any]:
    return {
        "coverage": "Local substitute observation", "certainty": "inconclusive",
        "conclusion": "Insufficient observations to identify a cause", "evidence": [],
        "alternatives": ["Other causes remain possible"], "gaps": ["No trend evidence"],
        "recommendations": ["Collect a longer observation window"],
        "risks": ["A snapshot cannot establish causation"], "recovery_status": "Not verified",
    }


def configure(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="16384", FAULTLENS_MODEL_CONTEXT_TOKENS="32768",
                   FAULTLENS_MAX_CONTEXT_BYTES="65536", FAULTLENS_MAX_RESPONSE_BYTES="32768")


def enqueue(app: Harness) -> str:
    result = app.client.post("/api/investigations", json={
        "question": "Investigate the local observation", "submission_id": str(uuid4()),
    })
    assert result.status_code == 202, result.text
    return result.json()["id"]


def drain(app: Harness) -> None:
    app.worker(ONCE + "\nworker.main()\n")
    assert app.processes[-1].wait(timeout=45) == 0, app.log_text()


def test_latest_schema_starts_http_and_drains_worker_without_model(app: Harness) -> None:
    app.start()
    assert app.client.get("/api/conversations").status_code == 200
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        latest_version = max(int(path.name.split("_", 1)[0]) for path in (ROOT / "migrations").glob("*.sql"))
        assert conn.execute("SELECT version FROM faultlens_schema_version").fetchall() == [(latest_version,)]
    drain(app)
    assert app.calls == []


@pytest.mark.parametrize("invalid_index", [0, 1, 2])
def test_worker_batch_preserves_model_order_and_independent_successes(app: Harness, invalid_index: int) -> None:
    fixture = PrometheusFixture()
    configure(app)
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    calls = [(f"query-{index}", "prometheus_query",
              {"query": "up", "mode": "instant"} if index != invalid_index else {"query": 17})
             for index in range(3)]
    app.replies = [response(*calls), response(("report", "submit_report", report()))]
    try:
        app.start()
        identifier = enqueue(app)
        drain(app)
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        assert detail["status"] == "completed_inconclusive", detail
        assert len(fixture.calls) == 2
        assert len(app.calls) == 2 and not app.reply_overflow
        delivered = [item for item in app.calls[1]["body"]["messages"] if item["role"] == "tool"]
        assert [item["tool_call_id"] for item in delivered] == ["query-0", "query-1", "query-2"]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            states = dict(conn.execute(
                "SELECT call_id,state FROM investigation_tool_lifecycle WHERE investigation_id=%s", (identifier,),
            ).fetchall())
        assert states == {**{f"query-{index}": "failed" if index == invalid_index else "completed"
                              for index in range(3)}, "report": "completed"}
        assert len(detail["evidence"]) == 2
    finally:
        fixture.close()


@pytest.mark.parametrize("terminal", ["completed", "failed"])
def test_terminal_report_does_not_relabel_unrelated_unknown_outcome(app: Harness, terminal: str) -> None:
    configure(app)
    app.replies = [response(("report", "submit_report", report()))] if terminal == "completed" else [response(("report", "submit_report", "{"))]
    app.start()
    identifier = enqueue(app)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(
            "INSERT INTO investigation_tool_lifecycle(investigation_id,model_round,call_id,tool_name,arguments,state) "
            "VALUES (%s,1,'unrelated-unknown','prometheus_query','{}','unknown')", (identifier,),
        )
    drain(app)
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == ("completed_inconclusive" if terminal == "completed" else "failed"), detail
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute(
            "SELECT state FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id='unrelated-unknown'",
            (identifier,),
        ).fetchone() == ("unknown",)
    assert len(app.calls) == 1 and not app.reply_overflow


def test_worker_commits_each_lifecycle_before_next_independent_call(app: Harness) -> None:
    fixture = PrometheusFixture()
    configure(app)
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.replies = [response(("first", "prometheus_query", {"query": "up", "mode": "instant"}),
                            ("second", "prometheus_query", {"query": "up", "mode": "instant"})),
                   response(("report", "submit_report", report()))]
    seen = []
    try:
        app.start()
        identifier = enqueue(app)
        def observe(path: str) -> None:
            if len(fixture.calls) == 2:
                with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                    seen.append(conn.execute(
                        "SELECT state FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id='first'",
                        (identifier,),
                    ).fetchone()[0])
        fixture.on_request = observe
        drain(app)
        assert seen == ["completed"]
        assert app.client.get(f"/api/investigations/{identifier}").json()["status"] == "completed_inconclusive"
        assert len(fixture.calls) == 2 and len(app.calls) == 2 and not app.reply_overflow
    finally:
        fixture.close()


@pytest.mark.parametrize("arguments", ["{", "[]", "null", '{"extra":NaN}', '{"extra":[{"value":1e999}]}'])
def test_report_admission_rejects_malformed_or_nonfinite_without_repair_call(app: Harness, arguments: str) -> None:
    configure(app)
    app.replies = [response(("unsafe-report", "submit_report", arguments))]
    app.start()
    identifier = enqueue(app)
    drain(app)
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == "failed", detail
    assert detail["report"] is None
    assert len(app.calls) == 1 and not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        row = conn.execute(
            "SELECT state FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id='unsafe-report'",
            (identifier,),
        ).fetchone()
        # Malformed/non-object inputs fail the model protocol before checkpointing.
        assert row == (("failed",) if arguments.startswith('{"extra"') else None)


def test_report_business_invalid_dictionary_reaches_one_domain_repair(app: Harness) -> None:
    configure(app)
    app.replies = [response(("invalid-report", "submit_report", {"certainty": "invalid"})),
                   response(("repaired-report", "submit_report", report()))]
    app.start()
    identifier = enqueue(app)
    drain(app)
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == "completed_inconclusive", detail
    assert len(app.calls) == 2 and not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert dict(conn.execute(
            "SELECT call_id,state FROM investigation_tool_lifecycle WHERE investigation_id=%s", (identifier,),
        ).fetchall()) == {"invalid-report": "failed", "repaired-report": "completed"}



def test_stale_worker_cannot_settle_lifecycle_or_fail_replacement(app: Harness) -> None:
    fixture = PrometheusFixture()
    configure(app)
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.replies = [response(("owned-query", "prometheus_query", {"query": "up", "mode": "instant"}))]
    replacement_id = uuid4()
    try:
        app.start()
        identifier = enqueue(app)
        def transfer_owner(path: str) -> None:
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now() WHERE reconciled_at IS NULL")
                conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (replacement_id,))
                conn.execute("UPDATE investigations SET worker_run_id=%s WHERE id=%s", (replacement_id, identifier))
        fixture.on_request = transfer_owner
        app.worker(ONCE + "\nworker.main()\n")
        assert app.processes[-1].wait(timeout=45) == 0, app.log_text()
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        assert detail["status"] in {"running", "failed"}, detail
        assert detail["report"] is None
        assert len(app.calls) == 1 and not app.reply_overflow
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT state FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id='owned-query'",
                (identifier,),
            ).fetchone()[0] in {"running", "unknown"}
    finally:
        fixture.close()


@pytest.mark.parametrize("requested", ["prometheus_query", "new_domain_tool", "describe_case"])
def test_configured_live_worker_uses_declarations_without_exposing_registration(app: Harness, requested: str) -> None:
    """Exercise advertisements, admission, actual domain execution and persistence."""
    fixture = PrometheusFixture()
    configure(app)
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.replies = [response(("domain-query", requested, {"query": "up", "mode": "instant"}))]
    if requested == "prometheus_query":
        app.replies.append(response(("domain-report", "submit_report", report())))
    try:
        app.start()
        identifier = enqueue(app)
        audit = app.tmp / "domain-entries.txt"
        # Replace declaration entries, not the public execution symbols: a
        # worker-local dispatcher would silently bypass these wrappers.
        source = ONCE + f'''
from dataclasses import replace
from pathlib import Path
from faultlens import investigations
from faultlens.tool_registry import AgentTool
original_declarations = investigations.tool_declarations
audit = Path({str(audit)!r})
def declarations():
    result = []
    for declaration in original_declarations():
        if declaration.name in {{"prometheus_query", "submit_report"}}:
            def audited(*args, _entry=declaration.executor, _name=declaration.name, **kwargs):
                with audit.open("a", encoding="utf-8") as stream:
                    stream.write(_name + "\\n")
                return _entry(*args, **kwargs)
            declaration = replace(declaration, executor=audited)
        result.append(declaration)
    result.append(AgentTool("new_domain_tool", {{"type": "function", "function": {{
        "name": "new_domain_tool", "parameters": {{"type": "object"}}
    }}}}, lambda **_: audit.write_text("unexpected execution", encoding="utf-8")))
    return tuple(result)
investigations.tool_declarations = declarations
worker.main()
'''
        app.worker(source)
        assert app.processes[-1].wait(timeout=45) == 0, app.log_text()
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        names = {item["function"]["name"] for item in app.calls[0]["body"]["tools"]}
        assert "prometheus_query" in names
        assert not names & {"new_domain_tool", "describe_case", "create_investigation"}
        if requested == "prometheus_query":
            assert detail["status"] == "completed_inconclusive", detail
            assert audit.read_text(encoding="utf-8").splitlines() == ["prometheus_query", "submit_report"]
            assert len(fixture.calls) == 1
            assert len(detail["evidence"]) == 1
            assert len(app.calls) == 2
        else:
            assert detail["status"] == "failed", detail
            assert not audit.exists()
            assert fixture.calls == []
            assert detail["evidence"] == []
            assert len(app.calls) == 1
        assert not app.reply_overflow
    finally:
        fixture.close()


@pytest.mark.parametrize("action", ["cancel", "replace"])
@pytest.mark.parametrize("phase", ["rationale", "observation"])
def test_telemetry_progress_rejects_cancelled_or_stale_owner(app: Harness, action: str, phase: str) -> None:
    """Lose ownership immediately before a user-visible progress write."""
    fixture = PrometheusFixture()
    configure(app)
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.replies = [response(("telemetry-fence", "prometheus_query", {"query": "up", "mode": "instant"}))]
    progress_args = 5 if phase == "rationale" else 6
    replacement = str(uuid4())
    try:
        app.start()
        identifier = enqueue(app)
        source = ONCE + f'''
from uuid import UUID
original = worker.investigations.record_user_progress
def progress(*args, **kwargs):
    if args[3] == "telemetry-fence" and len(args) == {progress_args}:
        if {action!r} == "cancel":
            assert worker.investigations.cancel(args[0], args[1])["status"] == "cancelling"
        else:
            with args[0].connection() as conn:
                conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now() WHERE reconciled_at IS NULL")
                conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (UUID({replacement!r}),))
                conn.execute("UPDATE investigations SET worker_run_id=%s WHERE id=%s", (UUID({replacement!r}), args[1]))
    return original(*args, **kwargs)
worker.investigations.record_user_progress = progress
worker.main()
'''
        app.worker(source)
        assert app.processes[-1].wait(timeout=45) == 0, app.log_text()
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        assert detail["status"] == ("cancelled" if action == "cancel" else "running"), detail
        assert detail["report"] is None and detail["failure_code"] is None, detail
        expected_evidence = 0 if phase == "rationale" else 1
        assert len(detail["evidence"]) == len(fixture.calls) == expected_evidence, detail
        assert len(app.calls) == 1 and not app.reply_overflow
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            progress = conn.execute(
                "SELECT rationale,observation,next_step,user_visible FROM investigation_tool_lifecycle "
                "WHERE investigation_id=%s AND call_id='telemetry-fence'", (identifier,),
            ).fetchone()
            if phase == "rationale":
                assert progress == (None, None, None, False)
                assert detail["responsiveness"] == [], detail
            else:
                assert progress is not None
                rationale, observation, next_step, visible = progress
                assert rationale and observation is None and next_step and visible, progress
                assert len(detail["responsiveness"]) == 1, detail
                assert detail["responsiveness"][0]["observation"] is None, detail
    finally:
        fixture.close()


@pytest.mark.parametrize("protocol", ["http", "tcp"])
@pytest.mark.parametrize("boundary", ["evidence", "progress"])
@pytest.mark.parametrize("action", ["cancel", "replace"])
def test_probe_publication_fences_cancelled_or_stale_owner(app: Harness, protocol: str, boundary: str, action: str) -> None:
    """Real API/PG/Worker preserve the outcome but fence post-execution publication."""
    configure(app)
    app.start()
    identifier = enqueue(app)
    if protocol == "http":
        approved = app.client.post(f"/api/investigations/{identifier}/http-health-authorizations", json={
            "purpose": "Observe readiness", "safety_confirmed": True, "method": "GET", "scheme": "http",
            "host": "probe.invalid", "port": 8080, "path": "/ready", "parameters": [], "credential_ref": None,
        })
        assert approved.status_code == 201, approved.text
        name = "http_health_check"
        arguments = {key: approved.json()[key] for key in ("id", "fingerprint")}
        arguments["authorization_id"] = arguments.pop("id")
    else:
        target = {"host": "probe.invalid", "port": 8080, "tls": False}
        approved = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
        assert approved.status_code == 201, approved.text
        name = "tcp_tls_check"
        arguments = {"authorization_id": approved.json()["id"], **target}
    app.replies = [response(("probe-fence", name, arguments))]
    replacement = str(uuid4())
    source = ONCE + f'''
import socket
from types import SimpleNamespace
from uuid import UUID
from faultlens import http_health_transport, tcp_tls
# Replace network boundaries only; domain admission, WAL, evidence and queue are real.
http_health_transport.request = lambda *a, **k: SimpleNamespace(
    status_code=200, elapsed_ms=1, body_bytes=0, body_complete=True, headers={{}}, redirected=False)
tcp_tls.tcp_dns.resolve = lambda host, port, deadline: [
    (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", port))]
tcp_tls._connect = lambda *a, **k: "connected"
def interrupt(pool, identifier):
    if {action!r} == "cancel":
        assert worker.investigations.cancel(pool, identifier)["status"] == "cancelling"
    else:
        with pool.connection() as conn:
            conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now() WHERE reconciled_at IS NULL")
            conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (UUID({replacement!r}),))
            conn.execute("UPDATE investigations SET worker_run_id=%s WHERE id=%s", (UUID({replacement!r}), identifier))
if {boundary!r} == "evidence":
    attribute = "record_http_health_evidence" if {protocol!r} == "http" else "record_tcp_tls_evidence"
    original = getattr(worker.investigations, attribute)
    def record(*args, **kwargs):
        result = original(*args, **kwargs)
        interrupt(args[0], args[1])
        return result
    setattr(worker.investigations, attribute, record)
else:
    original = worker.investigations.record_user_progress
    def progress(*args, **kwargs):
        if len(args) >= 6 and args[3] == "probe-fence":
            interrupt(args[0], args[1])
        return original(*args, **kwargs)
    worker.investigations.record_user_progress = progress
worker.main()
'''
    app.worker(source)
    assert app.processes[-1].wait(timeout=45) == 0, app.log_text()
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == ("cancelled" if action == "cancel" else "running"), detail
    assert detail["report"] is None and detail["failure_code"] is None, detail
    assert len(detail["evidence"]) == 1, detail
    assert len(app.calls) == 1 and not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        saved = conn.execute(
            "SELECT result,observation FROM investigation_tool_calls WHERE investigation_id=%s", (identifier,),
        ).fetchall()
        assert len(saved) == 1 and saved[0][0]["status"] == "succeeded", saved
        assert saved[0][1] is None, saved
        lifecycle = conn.execute(
            "SELECT observation FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id='probe-fence'",
            (identifier,),
        ).fetchone()
        assert lifecycle == (None,), lifecycle
        pending, model_round = conn.execute(
            "SELECT pending_tool_call,model_round FROM investigations WHERE id=%s", (identifier,),
        ).fetchone()
        # HTTP progress follows its already committed transition; all earlier interrupts
        # must retain the replay checkpoint instead of adopting the tool result.
        if boundary == "evidence" or protocol == "tcp":
            assert pending["tool_calls"][0]["id"] == "probe-fence" and model_round == 1
