"""Cutover through the production supervisor and real native queue, without live APIs."""
from __future__ import annotations

import asyncio
import json
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb
from procrastinate.jobs import Status

from faultlens.config import Settings
from faultlens.queue import create_queue
from legacy_handoff_fixture import seed_legacy_independent_job, seed_legacy_queued_handoff
from test_conversation_http import Harness, app
from test_recovery_http import supervised


_DRAIN = """
from procrastinate import App
from faultlens import worker
original = App.run_worker_async
async def drain(self, **kwargs):
    assert kwargs['queues'] == ['conversations']
    assert 'faultlens.investigate' not in self.tasks
    return await original(self, **dict(kwargs, wait=False))
App.run_worker_async = drain
worker.main()
"""


def _stop(content: str):
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}


def test_supervisor_retires_old_jobs_and_drains_conversation_turns(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start()
    running = UUID(seed_legacy_independent_job(app, "obsolete running investigation"))
    cancelled = UUID(seed_legacy_independent_job(app, "obsolete cancelling investigation"))
    completed = UUID(seed_legacy_independent_job(app, "historical delivered report"))
    waiting_conversation = UUID(app.create())
    waiting = UUID(seed_legacy_queued_handoff(app, str(waiting_conversation), "obsolete question", scope="history"))
    worker_id, report_id, in_flight = uuid4(), uuid4(), uuid4()
    waiting_question = {"id": "old-question", "tool_call_id": "ask-before-cutover", "question": "Which region?"}
    historical_report = {
        "coverage": "historical report", "certainty": "inconclusive", "conclusion": "Preserve the report",
        "evidence": [], "alternatives": ["unknown"], "gaps": ["missing observations"],
        "recommendations": ["recheck"], "risks": ["unverified"], "recovery_status": "unknown",
    }
    pending_call = {"tool_calls": [{"id": "running", "function": {"name": "tcp_tls_check", "arguments": "{}"}}]}
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (worker_id,))
        conn.execute("UPDATE investigations SET status='running',worker_run_id=%s,pending_tool_call=%s WHERE id=%s",
                     (worker_id, Jsonb(pending_call), running))
        conn.execute("UPDATE investigations SET status='cancelling',worker_run_id=%s WHERE id=%s", (worker_id, cancelled))
        conn.execute("UPDATE investigations SET status='completed_inconclusive',worker_run_id=%s WHERE id=%s", (worker_id, completed))
        conn.execute("INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,%s)",
                     (report_id, completed, Jsonb(historical_report)))
        conn.execute("UPDATE investigations SET status='waiting_user',waiting_question=%s,pending_supplement_request_id=%s WHERE id=%s",
                     (Jsonb(waiting_question), in_flight, waiting))
        jobs = dict(conn.execute("SELECT id,job_id FROM investigations").fetchall())
        for state in ("pending", "running", "completed"):
            conn.execute("""
                INSERT INTO investigation_tool_lifecycle(investigation_id,model_round,call_id,tool_name,arguments,state,result)
                VALUES (%s,1,%s,'tcp_tls_check','{}',%s,%s)
            """, (running, state, state, Jsonb({"status": "completed"}) if state == "completed" else None))
        tcp_id, http_id = uuid4(), uuid4()
        conn.execute("""
            INSERT INTO tcp_tls_authorizations(id,investigation_id,host,port,tls) VALUES (%s,%s,'example.invalid',443,true)
        """, (tcp_id, running))
        conn.execute("""
            INSERT INTO tcp_tls_checks(id,investigation_id,authorization_id,host,port,status,model_round,call_id,arguments,worker_run_id)
            VALUES (%s,%s,%s,'example.invalid',443,'running',1,'running','{"tls":true}',%s)
        """, (uuid4(), running, tcp_id, worker_id))
        fingerprint = "a" * 64
        spec = {"purpose": "test", "method": "GET", "scheme": "https", "host": "example.invalid", "port": 443,
                "path": "/", "parameters": [], "execution_view": "worker", "credential_ref": None, "fingerprint": fingerprint}
        conn.execute("INSERT INTO http_health_authorizations(id,investigation_id,spec,fingerprint) VALUES (%s,%s,%s,%s)",
                     (http_id, running, Jsonb(spec), fingerprint))
        conn.execute("""
            INSERT INTO http_health_checks(id,investigation_id,authorization_id,model_round,call_id,arguments,fingerprint,status,worker_run_id)
            VALUES (%s,%s,%s,1,'http','{}',%s,'running',%s)
        """, (uuid4(), running, http_id, fingerprint, worker_id))
        for status in ("pending", "in_flight", "included"):
            message_id = uuid4()
            conn.execute("""
                INSERT INTO messages(id,conversation_id,role,content,seq,investigation_id)
                SELECT %s,id,'user',%s,next_seq,%s FROM conversations WHERE id=%s
            """, (message_id, "historical " + status, waiting, waiting_conversation))
            conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (waiting_conversation,))
            conn.execute("""
                INSERT INTO investigation_supplements(conversation_id,submission_id,fingerprint,user_message_id,
                                                      investigation_id,status,request_id)
                VALUES (%s,%s,'retirement-fixture',%s,%s,%s,%s)
            """, (waiting_conversation, uuid4(), message_id, waiting, status, None if status == "pending" else in_flight))

    async def seed_native_states():
        queue, _, _ = create_queue(Settings.load(app.env))
        async with queue.open_async():
            await queue.job_manager.finish_job_by_id_async(jobs[waiting], Status.SUCCEEDED, delete_job=False)
            # Simulate the previous worker dying after native queue claim:
            # leave these jobs doing, without ack or retry.
            native_id = await queue.job_manager.register_worker()
            fetched = [await queue.job_manager.fetch_job(["investigations"], native_id) for _ in range(3)]
            assert {job.id for job in fetched if job is not None} == {jobs[i] for i in (running, cancelled, completed)}

    asyncio.run(seed_native_states(), loop_factory=asyncio.SelectorEventLoop)
    queued = UUID(seed_legacy_independent_job(app, "obsolete queued investigation"))
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        jobs[queued], = conn.execute("SELECT job_id FROM investigations WHERE id=%s", (queued,)).fetchone()
        assert conn.execute("SELECT status FROM procrastinate_jobs WHERE id=%s", (jobs[queued],)).fetchone() == ("todo",)
        assert conn.execute("SELECT status FROM procrastinate_jobs WHERE id=%s", (jobs[running],)).fetchone() == ("doing",)
        # This durable proof stands in for the prior deployment's confirmed exit.
        conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=82 WHERE id=%s", (worker_id,))

    ordinary_conversation = app.create()
    assert app.send(ordinary_conversation, "ordinary turn after the cutover").status_code == 202
    formal_conversation = app.create()
    request = app.send(formal_conversation, "核查这条用户记录：队列延迟。")
    assert request.status_code == 202, request.text
    read = {"id": "read-original", "type": "function", "function": {
        "name": "read_context_message", "arguments": json.dumps({"message_id": request.json()["user_message_id"], "offset": 0}),
    }}
    answer, report = "ordinary answer", "## 队列延迟核查\n这仅是用户记录，尚未验证现场。"
    # Responses are keyed to the public protocol, not job ordering.
    def reply(body):
        if body["messages"][-1]["role"] == "tool":
            return _stop(report)
        if any(item.get("content") == "ordinary turn after the cutover" for item in body["messages"]):
            return _stop(answer)
        assert any(item.get("content") == "核查这条用户记录：队列延迟。" for item in body["messages"])
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]}
    app.replies = [reply, reply, reply]

    # Verify this state is already retired at the moment the new Worker
    # connects, not just cleaned up after the child's verified exit.
    child_check = f"""
from uuid import UUID
import psycopg
import os
with psycopg.connect(os.environ['FAULTLENS_DATABASE_DSN']) as conn:
    assert not conn.execute("SELECT 1 FROM procrastinate_jobs WHERE queue_name='investigations' AND status IN ('todo','doing')").fetchall()
    assert conn.execute("SELECT status FROM investigations WHERE id=%s", (UUID({str(waiting)!r}),)).fetchone() == ('failed',)
"""
    assert supervised(app, child_check + _DRAIN).wait(timeout=25) == 0, app.log_text()
    assert app.history(ordinary_conversation, "succeeded")["messages"][-1]["content"] == answer
    formal = app.history(formal_conversation, "handed_off")
    formal_id = formal["active_investigation"]["id"]
    detail = app.client.get(f"/api/investigations/{formal_id}").json()
    assert detail["report"] == report and detail["status"] == "completed"
    assert [call["tool_name"] for call in detail["tool_calls"]] == ["read_context_message"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT tool_name FROM tool_calls WHERE turn_id=%s", (request.json()["id"],)).fetchall() == [
            ("read_context_message",),
        ]
    assert len(app.calls) == 3 and not app.reply_overflow
    assert app.history(str(waiting_conversation))["active_investigation"] == {
        "id": str(waiting), "status": "failed", "waiting_question": waiting_question,
    }
    legacy_detail = app.client.get(f"/api/investigations/{completed}").json()
    assert legacy_detail["report"] == historical_report and legacy_detail["report_id"] == str(report_id)
    assert not app.replies
    assert supervised(app, _DRAIN).wait(timeout=25) == 0, app.log_text()
    assert len(app.calls) == 3 and not app.reply_overflow

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        for investigation in (queued, waiting, running):
            assert conn.execute("SELECT status,failure_code,recovery_count FROM investigations WHERE id=%s",
                                (investigation,)).fetchone() == ("failed", "legacy_investigation_retired", 0)
        assert conn.execute("SELECT status FROM investigations WHERE id=%s", (cancelled,)).fetchone() == ("cancelled",)
        assert conn.execute("SELECT pending_tool_call FROM investigations WHERE id=%s", (running,)).fetchone() == (pending_call,)
        assert conn.execute("SELECT pending_supplement_request_id FROM investigations WHERE id=%s", (waiting,)).fetchone() == (None,)
        unknown = {"status": "unknown", "error_code": "legacy_investigation_retired"}
        assert conn.execute("SELECT status,result,completed_at IS NOT NULL FROM tcp_tls_checks").fetchall() == [
            ("unknown", {**unknown, "host": "example.invalid", "port": 443, "tls": True, "network_view": "worker"}, True),
        ]
        assert conn.execute("SELECT status,result,completed_at IS NOT NULL FROM http_health_checks").fetchall() == [
            ("unknown", unknown, True),
        ]
        assert conn.execute("SELECT status,status_reason,request_id FROM investigation_supplements ORDER BY status DESC").fetchall() == [
            ("not_included", "legacy_investigation_retired", None),
            ("not_included", "legacy_investigation_retired", None),
            ("included", None, in_flight),
        ]
        assert conn.execute("SELECT call_id,state,result FROM investigation_tool_lifecycle ORDER BY call_id").fetchall() == [
            ("completed", "completed", {"status": "completed"}),
            ("pending", "unknown", {"status": "unknown", "error_code": "legacy_investigation_retired"}),
            ("running", "unknown", {"status": "unknown", "error_code": "legacy_investigation_retired"}),
        ]
        assert dict(conn.execute("SELECT id,status FROM procrastinate_jobs WHERE queue_name='investigations'").fetchall()) == {
            jobs[queued]: "failed", jobs[waiting]: "succeeded", jobs[running]: "failed",
            jobs[cancelled]: "failed", jobs[completed]: "succeeded",
        }
        assert conn.execute("SELECT job_id FROM investigations WHERE id=%s", (formal_id,)).fetchone() == (None,)
        assert conn.execute("SELECT 1 FROM worker_runs WHERE reconciled_at IS NULL").fetchall() == []


def test_supervisor_leaves_old_jobs_untouched_without_exit_proof(app: Harness) -> None:
    app.start()
    queued = seed_legacy_independent_job(app, "do not touch unproven legacy work")
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (uuid4(),))
    assert supervised(app, "raise AssertionError('child cannot be launched')").wait(timeout=25) != 0
    assert "旧执行者无退出证明" in app.log_text()
    assert "child cannot be launched" not in app.log_text()
    assert not app.calls
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("""
            SELECT i.status,j.status FROM investigations i JOIN procrastinate_jobs j ON j.id=i.job_id WHERE i.id=%s
        """, (queued,)).fetchone() == ("queued", "todo")
