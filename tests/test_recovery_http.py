"""真实产品边界上的本机退出证明与普通会话中断恢复。"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from legacy_handoff_fixture import seed_legacy_independent_job
from test_conversation_http import Harness, ROOT, app
from test_realtime_http import read_changes


ONCE = '''
from procrastinate import App
from faultlens import worker
original_run_worker = App.run_worker_async
async def once(self, **kwargs):
    """保留原生 Worker，只使用其公开的队列排空退出选项。"""
    return await original_run_worker(self, **dict(kwargs, wait=False))
App.run_worker_async = once
'''


def supervised(app: Harness, child_code: str) -> subprocess.Popen[bytes]:
    """由产品监督入口持有测试授权子进程的退出句柄。

    Args:
        app: 隔离产品测试环境。
        child_code: 只在本测试子进程运行的故障注入代码。

    Returns:
        本测试启动的监督进程句柄。
    """
    app.spawn("supervisor", ["-c", "from faultlens.supervisor import supervise; import sys; raise SystemExit(supervise([sys.executable, '-s', '-c', " + repr(child_code) + "]))"])
    return app.processes[-1]


def investigation_job_id(app: Harness, investigation_id: str) -> int:
    """读取业务记录保存的原生 job identity。"""
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        row = conn.execute("SELECT job_id FROM investigations WHERE id=%s", (investigation_id,)).fetchone()
    assert row is not None
    return int(row[0])


def queue_jobs(app: Harness, queue_name: str = "conversations", job_id: int | None = None) -> list[dict[str, Any]]:
    """经 Procrastinate 官方公开列表接口检查原生任务身份及状态。

    Args:
        app: 隔离部署及其本地模型替身配置。

    Returns:
        原生队列任务身份和状态，不读取内部表猜测状态。
    """
    result = subprocess.run([sys.executable, "-s", "-c", '''
import asyncio, json, sys
from faultlens.config import Settings
from faultlens.queue import create_queue
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
async def inspect_queue():
    """读取指定原生任务，不读取业务结果。"""
    queue, _, _ = create_queue(Settings.load())
    async with queue.open_async():
        filters = {"id": int(sys.argv[2])} if sys.argv[2] != "" else {"queue": sys.argv[1]}
        print(json.dumps([{"id": job.id, "status": job.status} for job in await queue.job_manager.list_jobs_async(**filters)]))
asyncio.run(inspect_queue())
''', queue_name, str(job_id) if job_id is not None else ""], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    return json.loads(result.stdout)


def wait_marker(marker: Path) -> None:
    """等待本测试进程的有界故障屏障。

    Args:
        marker: 测试临时目录中的屏障文件。

    Raises:
        AssertionError: 测试进程未到达指定窗口。
    """
    deadline = time.monotonic() + 15
    while not marker.exists() and time.monotonic() < deadline:
        threading.Event().wait(0.02)
    assert marker.exists(), "未到达故障屏障"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows process exit statuses are unsigned 32-bit values")
def test_supervisor_persists_unsigned_windows_exit_code_and_reconciles(app: Harness) -> None:
    """A Windows 32-bit process status remains persistable as PostgreSQL integer."""
    app.start()
    process = supervised(app, "import ctypes; ctypes.windll.kernel32.ExitProcess(0xC000013A)")
    process.wait(timeout=20)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        row = conn.execute(
            "SELECT exit_code,reconciled_at IS NOT NULL FROM worker_runs ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
    assert row is not None
    assert row[0] is not None and row[0] != 0
    assert row[1] is True


def test_cancelled_queued_investigation_survives_supervisor_exit_without_model_call(app: Harness) -> None:
    """取消仍可运行的 todo 调查后，监督恢复不得重新准入或调用模型。"""
    app.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app.start()
    investigation_id = seed_legacy_independent_job(app, "服务为何变慢？")
    crash = '''
import os
from procrastinate.manager import JobManager
from faultlens import worker
async def crash_before_fetch(self, *args, **kwargs):
    """在受监督 Worker 首次取任务前故障退出。"""
    os._exit(82)
JobManager.fetch_job = crash_before_fetch
worker.main()
'''
    assert supervised(app, crash).wait(timeout=20) == 82, app.log_text()
    before = app.client.get(f"/api/investigations/{investigation_id}").json()
    assert before["status"] == "queued", before
    job_id = investigation_job_id(app, investigation_id)
    assert [job["status"] for job in queue_jobs(app, job_id=job_id)] == ["todo"]
    cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
    assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelled", cancelled.text
    assert [job["status"] for job in queue_jobs(app, job_id=job_id)] == ["todo"]
    replacement = supervised(app, ONCE + "\nworker.main()\n")
    assert replacement.wait(timeout=20) == 0, app.log_text()
    final = app.client.get(f"/api/investigations/{investigation_id}").json()
    jobs = queue_jobs(app, job_id=job_id)
    assert final["status"] == "cancelled", final
    assert len(app.calls) == 0, app.calls
    assert len(jobs) == 1 and jobs[0]["status"] == "succeeded"


def test_cancel_queued_investigation_while_supervised_child_waits_before_fetch(app: Harness) -> None:
    """API 取消发生在 Worker 首次 fetch 前，退出证明后不复活调查。"""
    app.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app.start()
    investigation_id = seed_legacy_independent_job(app, "服务为何变慢？")
    ready, release = app.tmp / "cancel-fetch-ready", app.tmp / "cancel-fetch-release"
    child = '''
import os, time
from pathlib import Path
from faultlens import worker
from procrastinate.manager import JobManager
async def barrier(self, *args, **kwargs):
    """在首次原生任务领取前保持 Worker 存活。"""
    Path(READY).touch()
    while not Path(RELEASE).exists():
        time.sleep(0.02)
    os._exit(83)
JobManager.fetch_job = barrier
worker.main()
'''.replace("READY", repr(str(ready))).replace("RELEASE", repr(str(release)))
    job_id = investigation_job_id(app, investigation_id)
    process = supervised(app, child)
    try:
        wait_marker(ready)
        assert [job["status"] for job in queue_jobs(app, job_id=job_id)] == ["todo"]
        cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
        assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelled", cancelled.text
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "cancelled"
    finally:
        release.touch()
    assert process.wait(timeout=20) == 83, app.log_text()
    assert [job["status"] for job in queue_jobs(app, job_id=job_id)] == ["todo"]
    replacement = supervised(app, ONCE + "\nworker.main()\n")
    assert replacement.wait(timeout=20) == 0, app.log_text()
    final = app.client.get(f"/api/investigations/{investigation_id}").json()
    jobs = queue_jobs(app, job_id=job_id)
    assert final["status"] == "cancelled", final
    assert len(app.calls) == 0, app.calls
    assert len(jobs) == 1 and jobs[0]["status"] == "succeeded", jobs


def test_confirmed_worker_exit_resumes_investigation_and_reuses_committed_tool_result(app: Harness) -> None:
    """真实 PG/原生队列确认 Worker 退出后，接回调查并复用已提交工具材料。"""
    from test_prometheus_http import PrometheusFixture

    fixture = PrometheusFixture()
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
            "id": "recover-query", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
        }]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
            "id": "recovered-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                "coverage": "已保存的 Prometheus 即时查询", "certainty": "inconclusive", "conclusion": "无法仅凭单次快照确定原因", "evidence": [],
                "alternatives": ["其他原因未知"], "gaps": ["缺少趋势证据"], "recommendations": ["补充时间范围查询"],
                "risks": ["单次快照不证明根因"], "recovery_status": "未验证",
            })},
        }]}}]},
    ]
    try:
        app.start()
        investigation_id = seed_legacy_independent_job(app, "服务为什么变慢？")
        crash = '''
import os
from faultlens import worker
original = worker.investigations.execute_prometheus_tool
def save_then_crash(*args, **kwargs):
    result = original(*args, **kwargs)
    if args[3] == "prometheus_query":
        os._exit(91)
    return result
worker.investigations.execute_prometheus_tool = save_then_crash
worker.main()
'''
        process = supervised(app, crash)
        assert process.wait(timeout=30) == 91, app.log_text()
        recovering = app.client.get(f"/api/investigations/{investigation_id}").json()
        assert recovering["status"] == "recovering"
        assert len(recovering["evidence"]) == 1
        assert len(fixture.calls) == 1
        replacement = supervised(app, ONCE + "\nworker.main()\n")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            threading.Event().wait(0.05)
        assert replacement.wait(timeout=20) == 0, app.log_text()
        assert detail["status"] == "completed_inconclusive", json.dumps(detail)
        assert len(detail["evidence"]) == 1
        assert len([call for call in detail["tool_calls"] if call["tool_name"] == "prometheus_query"]) == 1
        assert len(fixture.calls) == 1, "recovery must reuse the committed observation, not query again"
        assert len(app.calls) == 2, "the pending tool call resumes without regenerating the tool decision"
    finally:
        fixture.close()


def seed_legacy_queued_handoff(app: Harness, conversation: str, question: str) -> str:
    """Prepare the durable state left by a legacy handoff, without a model or Worker."""
    from procrastinate.jobs import Status

    from faultlens.db import create_pool
    from faultlens.investigations import handoff
    from faultlens.queue import create_queue

    accepted = app.send(conversation, question)
    assert accepted.status_code == 202, accepted.text
    turn_id = UUID(accepted.json()["id"])
    run_id, attempt_id = uuid4(), uuid4()
    settings = SimpleNamespace(dsn=app.env["FAULTLENS_DATABASE_DSN"])
    queue, _, investigation_task = create_queue(settings)
    with create_pool(settings) as pool:
        # Only seed the predecessor's ownership; the real handoff writes all
        # Investigation links, the active pointer and the new native job.
        with pool.connection() as conn:
            conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (run_id,))
            turn = conn.execute(
                "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s "
                "WHERE id=%s AND status='queued' RETURNING job_id",
                (attempt_id, run_id, turn_id),
            ).fetchone()
            assert turn is not None
        # Store the old assistant request as history, not as a new model reply.
        call_id = "legacy-handoff-fixture"
        scope = "用户背景"
        context = [
            {"id": accepted.json()["user_message_id"], "role": "user", "content": question},
            {"role": "assistant", "content": None, "tool_calls": [{
                "id": call_id, "type": "function", "function": {
                    "name": "create_investigation", "arguments": json.dumps({"question": question, "scope": scope}),
                },
            }]},
        ]
        receipt = handoff(
            pool, investigation_task, UUID(conversation), turn_id, attempt_id, run_id,
            call_id, question, scope, context, False,
        )

        async def finish_source_job() -> None:
            async with queue.open_async():
                await queue.job_manager.finish_job_by_id_async(turn["job_id"], Status.SUCCEEDED, delete_job=False)

        asyncio.run(finish_source_job(), loop_factory=asyncio.SelectorEventLoop)
        # The predecessor is already cleanly settled in the fixture. The two
        # faulted executions below still require actual supervisor exit proof.
        with pool.connection() as conn:
            conn.execute(
                "UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=0,reconciled_at=clock_timestamp() WHERE id=%s",
                (run_id,),
            )
    assert receipt["status"] == "queued"
    investigation_id = str(receipt["investigation_id"])
    assert app.history(conversation, "handed_off")["turns"][0]["investigation_id"] == investigation_id
    assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "queued"
    assert not app.calls
    return investigation_id


def test_recovery_exhaustion_leaves_explicit_non_inclusion_for_frozen_supplement(app: Harness) -> None:
    """真实进程退出两次后，未保存响应的补充不能永久待纳入或伪造纳入。"""
    first_request = threading.Event()
    second_request = threading.Event()
    release_first = threading.Event()
    release_second = threading.Event()
    def model_response(started: threading.Event, release: threading.Event) -> dict[str, Any]:
        started.set()
        release.wait(20)
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "未可靠保存的响应"}}]}
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768", FAULTLENS_MODEL_TIMEOUT_SECONDS="25")
    app.replies = [
        lambda body: model_response(first_request, release_first),
        lambda body: model_response(second_request, release_second),
    ]
    def crashable(marker: Path) -> subprocess.Popen[bytes]:
        return supervised(app, "import os, threading, time\nfrom pathlib import Path\nfrom faultlens import worker\ndef fault():\n    while not Path(" + repr(str(marker)) + ").exists():\n        time.sleep(0.02)\n    os._exit(92)\nthreading.Thread(target=fault, daemon=True).start()\nworker.main()\n")
    try:
        app.start()
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "为何服务慢？")
        marker_one = app.tmp / "exit-first"
        first = crashable(marker_one)
        assert first_request.wait(10)
        assert app.send(conversation, "尚未纳入的用户背景").status_code == 202
        marker_one.touch()
        assert first.wait(timeout=15) == 92, app.log_text()
        release_first.set()
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "recovering"
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        marker_two = app.tmp / "exit-second"
        second = crashable(marker_two)
        assert second_request.wait(15), app.log_text()
        assert any(item.get("content") == "尚未纳入的用户背景" for item in app.calls[-1]["body"]["messages"])
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        marker_two.touch()
        assert second.wait(timeout=15) == 92, app.log_text()
        release_second.set()
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "failed"
        receipt = app.history(conversation)["supplements"][0]
        assert receipt["status"] == "not_included"
        assert receipt["status_reason"] == "execution_interrupted"
        assert receipt["inclusion_model_round"] is None
        # Exactly the initial investigation request and its one recovery; the
        # pre-existing handoff is history, not a third request.
        assert len(app.calls) == 2 and not app.reply_overflow
    finally:
        release_first.set()
        release_second.set()


@pytest.mark.parametrize(("crash_window", "invalid_sibling", "later_same_query"), [
    pytest.param("before-end", False, False, id="valid-batch"),
    pytest.param("before-end", False, True, id="later-same-query"),
    pytest.param("before-end", True, False, id="invalid-sibling"),
    pytest.param("before-start", False, False, id="before-wal-start"),
    pytest.param("before-running", False, False, id="before-wal-running"),
])
def test_supervised_replacement_resumes_same_turn_from_partial_prometheus_batch(
    app: Harness, crash_window: str, invalid_sibling: bool, later_same_query: bool,
) -> None:
    """Resume the original batch without reusing its receipt for a new call."""
    from test_prometheus_http import PrometheusFixture, configure_conversation_metric, conversation_metric_reply

    before_start = crash_window == "before-start"
    before_running = crash_window == "before-running"
    has_saved = crash_window == "before-end"
    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        first = conversation_metric_reply(query="process_start_time_seconds", call_id="refresh")
        calls = first["choices"][0]["message"]["tool_calls"]
        if has_saved:
            calls[:0] = conversation_metric_reply(query="up", call_id="saved")["choices"][0]["message"]["tool_calls"]
        if invalid_sibling:
            rejected = conversation_metric_reply(query="never-send", call_id="rejected")["choices"][0]["message"]["tool_calls"][0]
            rejected["function"]["arguments"] = json.dumps({"query": "never-send", "mode": "instant", "unexpected": True})
            calls.insert(1, rejected)
        calls.extend(conversation_metric_reply(query="scrape_duration_seconds", call_id="unknown")["choices"][0]["message"]["tool_calls"])
        report = "已续接原轮次的指标观察。"
        app.replies = [first]
        if later_same_query:
            # Ask for the same observation as "saved", but in a new model round.
            app.replies.append(conversation_metric_reply(query="up", call_id="later"))
            sample_values = iter(("0", "1", "2"))

            def observation() -> tuple[int, dict[str, Any]]:
                return 200, {"status": "success", "data": {"resultType": "vector", "result": [{
                    "metric": {"job": "api"}, "value": [1700000000, next(sample_values, "-1")],
                }]}}

            upstream.reply = observation
        app.replies.append({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": report,
        }}]})
        app.start()
        conversation = app.create()
        question = "请读取 Prometheus 指标"
        response = app.send(conversation, question)
        assert response.status_code == 202, response.text
        turn_id = response.json()["id"]
        job, = queue_jobs(app)
        assert job["status"] == "todo"
        ready, release = app.tmp / "wal-writer-ready", app.tmp / "release-wal-writer"
        # At the Running gap, bound real adapter entries even on a regression:
        # one model call per child, and no source I/O until replacement.
        bounded_worker = '''
import os
from threading import Lock
from faultlens import bootstrap
from faultlens.prometheus import PrometheusAdapter

model, request = bootstrap.complete, PrometheusAdapter._request
model_used = False
source_slots = 1
source_lock = Lock()
async def one_model(*args, **kwargs):
    global model_used
    if model_used:
        os._exit(76)
    model_used = True
    return await model(*args, **kwargs)
def bounded_request(*args, **kwargs):
    global source_slots
    with source_lock:
        if not source_slots:
            os._exit(76)
        source_slots -= 1
    return request(*args, **kwargs)
bootstrap.complete = one_model
PrometheusAdapter._request = bounded_request
''' if before_running else ""
        crash = bounded_worker + ("source_slots = 0\n" if before_running else "") + f'''
import os, time
from pathlib import Path
from faultlens import bootstrap, worker
from faultlens.tool_pipeline import ToolWalEventKind
from faultlens.tool_registry import ExecutionMode

original_assembly = worker.assemble_claimed_turn
def assemble_original(**kwargs):
    turn = original_assembly(**kwargs)
    # A semaphore slot is released before WAL End; serial mode makes the
    # original child reach the crash hook before the next sibling can start.
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    return turn
worker.assemble_claimed_turn = assemble_original

original = bootstrap.record_tool_wal
def crash_at_wal(pool, event, *, attempt_id):
    if ({before_start!r} and event.kind is ToolWalEventKind.START) or (
        {before_running!r} and event.kind is ToolWalEventKind.RUNNING and event.identity.call_id == "refresh"
    ):
        # Pause before forwarding the selected event to the real WAL writer.
        # At Running, the real batch Start has already committed;
        # serial execution prevents a sibling from reaching source dispatch.
        Path({str(ready)!r}).touch()
        deadline = time.monotonic() + 20
        while not Path({str(release)!r}).exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        os._exit(74 if Path({str(release)!r}).exists() else 77)
    if event.kind is ToolWalEventKind.END and event.identity.call_id == "saved":
        os._exit(74)
    return original(pool, event, attempt_id=attempt_id)
bootstrap.record_tool_wal = crash_at_wal
worker.main()
'''
        process = supervised(app, crash)
        if not has_saved:
            try:
                wait_marker(ready)
                assert process.poll() is None
                assert queue_jobs(app) == [{**job, "status": "doing"}]
                assert len(app.calls) == 1 and not upstream.calls
                with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                    frontier, = conn.execute(
                        "SELECT recovery_frontier FROM turns WHERE id=%s AND job_id=%s AND status='running'",
                        (turn_id, job["id"]),
                    ).fetchone()
                    assert frontier["model_turn"] == 1 and frontier["committed_evidence_ids"] == []
                    assert frontier["messages"][-1]["tool_calls"] == calls
                    wal_rows = conn.execute(
                        "SELECT model_turn,call_index,call_id,tool_name,arguments,status,result,completed_at "
                        "FROM investigation_tool_calls WHERE conversation_id=%s AND turn_id=%s "
                        "ORDER BY model_turn,call_index", (conversation, turn_id),
                    ).fetchall()
                    if before_running:
                        assert wal_rows == [
                            (1, 0, "refresh", "prometheus_query",
                             {"query": "process_start_time_seconds", "mode": "instant"}, "pending", None, None),
                            (1, 1, "unknown", "prometheus_query",
                             {"query": "scrape_duration_seconds", "mode": "instant"}, "pending", None, None),
                        ]
                    else:
                        assert not wal_rows
                    assert conn.execute("SELECT 1 FROM turn_evidence WHERE turn_id=%s", (turn_id,)).fetchone() is None
            finally:
                release.touch()
        assert process.wait(timeout=25) == 74, app.log_text()
        queued = app.history(conversation)
        assert [(turn["id"], turn["status"]) for turn in queued["turns"]] == [(turn_id, "queued")]
        assert len(queued["messages"]) == len(app.calls) == 1
        original_requests = ["/api/v1/query?query=up"] if has_saved else []
        assert upstream.calls == original_requests
        assert queue_jobs(app) == [job]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            dead, = conn.execute(
                "SELECT id FROM worker_runs WHERE child_started AND exit_code=74 "
                "AND exited_at IS NOT NULL AND reconciled_at IS NOT NULL",
            ).fetchone()
            if has_saved:
                saved_id, status = conn.execute(
                    "SELECT e.id::text,w.status FROM turn_evidence e JOIN investigation_tool_calls w "
                    "USING (conversation_id,turn_id,model_turn,call_id) WHERE e.turn_id=%s", (turn_id,),
                ).fetchone()
                assert status == "running"
            elif before_running:
                # Reconciliation must not invent a Running event or observation.
                assert conn.execute(
                    "SELECT call_id,status FROM investigation_tool_calls WHERE conversation_id=%s AND turn_id=%s "
                    "ORDER BY call_index", (conversation, turn_id),
                ).fetchall() == [("refresh", "pending"), ("unknown", "pending")]
                assert conn.execute("SELECT 1 FROM turn_evidence WHERE turn_id=%s", (turn_id,)).fetchone() is None
        replacement = supervised(app, ONCE + bounded_worker + "\nworker.main()\n")
        assert replacement.wait(timeout=25) == 0, app.log_text()
        delivered = app.history(conversation, "handed_off")
        turn, = delivered["turns"]
        assert (turn["id"], turn["result_type"]) == (turn_id, "report")
        assert [(message["role"], message["content"]) for message in delivered["messages"]] == [
            ("user", question), ("assistant", report),
        ]
        assert queue_jobs(app) == [{**job, "status": "succeeded"}]
        model_turns = 3 if later_same_query else 2
        assert len(app.calls) == model_turns and not app.reply_overflow
        expected_requests = [*original_requests, "/api/v1/query?query=process_start_time_seconds"]
        if later_same_query:
            expected_requests.append("/api/v1/query?query=up")
        assert upstream.calls == expected_requests
        resumed = app.calls[1]["body"]["messages"]
        assert [message["tool_calls"] for message in resumed if message.get("tool_calls")] == [calls]
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in resumed if message["role"] == "tool"]
        assert [identifier for identifier, _ in results] == [call["id"] for call in calls]
        by_id = dict(results)
        if invalid_sibling:
            assert by_id["rejected"] == {"status": "failed", "error_code": "invalid_observation_arguments",
                                         "evidence_ids": [], "requeried": False}
        refreshed = by_id["refresh"]
        assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
        fresh_id, = refreshed["evidence_ids"]
        if has_saved:
            saved = by_id["saved"]
            assert saved["evidence_ids"] == [saved_id] and "recovery_observation" not in saved
            assert fresh_id != saved_id
        assert by_id["unknown"] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        if later_same_query:
            final_input = app.calls[2]["body"]["messages"]
            _, later_batch = [message["tool_calls"] for message in final_input if message.get("tool_calls")]
            assert later_batch == [{**calls[0], "id": "later"}]
            later_tool = final_input[-1]
            assert (later_tool["role"], later_tool["tool_call_id"]) == ("tool", "later")
            later = json.loads(later_tool["content"])
            assert later["status"] == "success" and "recovery_observation" not in later
            later_id, = later["evidence_ids"]
            evidence = ((saved_id, saved, "0"), (fresh_id, refreshed, "1"), (later_id, later, "2"))
            assert len({identifier for identifier, _, _ in evidence}) == 3
            root = f"/api/investigations/{turn['investigation_id']}/evidence"
            listing = app.client.get(root)
            assert listing.status_code == 200, listing.text
            assert {card["id"] for card in listing.json()["evidence"]} == {saved_id, fresh_id, later_id}
            for identifier, payload, value in evidence:
                sample = {"metric": {"job": "api"}, "value": [1700000000, value]}
                assert payload["data"]["data"]["result"] == [sample]
                snapshot = app.client.get(f"{root}/{identifier}")
                assert snapshot.status_code == 200, snapshot.text
                assert snapshot.json()["value"]["data"]["result"] == [sample]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            if not has_saved:
                assert conn.execute(
                    "SELECT id::text,call_id,model_turn,source,target,query,connection_id FROM turn_evidence "
                    "WHERE conversation_id=%s AND turn_id=%s", (conversation, turn_id),
                ).fetchall() == [(fresh_id, "refresh", 1, "prometheus", "query", "process_start_time_seconds", upstream.url)]
            owner = conn.execute(
                "SELECT worker_run_id,recovered_run_id,recovery_count,model_turn,recovery_frontier,job_id FROM turns WHERE id=%s",
                (turn_id,),
            ).fetchone()
        assert owner is not None and owner[0] != dead
        assert owner[1:] == (dead, 1, model_turns, None, job["id"])
    finally:
        upstream.close()


def test_supervised_replacement_resumes_same_turn_from_partial_loki_stats_batch(app: Harness) -> None:
    """Native exit before WAL End: reuse retained stats, reread once, and deliver one report."""
    from urllib.parse import parse_qs, urlsplit

    from test_loki_http import LokiFixture

    upstream = LokiFixture()
    try:
        app.env.update(FAULTLENS_LOKI_URL=upstream.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                       FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768")
        retained_stats = {"streams": 1, "entries": 4, "bytes": 28}
        upstream.payload = {"status": "success", "data": retained_stats, "warnings": []}
        call_ids = ("saved", "refresh", "bounded")
        calls = [{"id": call_id, "type": "function", "function": {
            "name": "loki_query_stats", "arguments": json.dumps({
                "query": f'{{app="{call_id}"}}', "start": "2023-11-14T22:13:20Z", "end": "2023-11-14T22:14:20Z",
            }),
        }} for call_id in call_ids]
        question, report = "请读取 Loki 索引统计。", "已续接原轮次的日志统计观察。"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": calls}}]},
            {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
        ]

        # Each child may reach each real adapter once, including on failure.
        # In particular a transport retry cannot use the other child's slot.
        bounded_worker = ONCE + '''
import os
from faultlens import bootstrap
from faultlens.loki import LokiAdapter

model, loki = bootstrap.complete, LokiAdapter._request
model_used = loki_used = False
async def one_model(*args, **kwargs):
    global model_used
    if model_used:
        os._exit(76)
    model_used = True
    return await model(*args, **kwargs)
def one_loki(*args, **kwargs):
    global loki_used
    if loki_used:
        os._exit(76)
    loki_used = True
    return loki(*args, **kwargs)
bootstrap.complete = one_model
LokiAdapter._request = one_loki
'''
        old_attempt_file = app.tmp / "loki-original-attempt"
        crash = bounded_worker + f'''
from pathlib import Path
from faultlens.tool_pipeline import ToolWalEventKind
from faultlens.tool_registry import ExecutionMode

assemble = worker.assemble_claimed_turn
def serial_turn(**kwargs):
    turn = assemble(**kwargs)
    # Make the crash happen before any sibling can dispatch.
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    return turn
worker.assemble_claimed_turn = serial_turn

wal = bootstrap.record_tool_wal
def crash_before_end(pool, event, *, attempt_id):
    if event.kind is ToolWalEventKind.END and event.identity.call_id == "saved":
        Path({str(old_attempt_file)!r}).write_text(str(attempt_id), encoding="ascii")
        os._exit(74)
    return wal(pool, event, attempt_id=attempt_id)
bootstrap.record_tool_wal = crash_before_end
worker.main()
'''
        app.start()
        conversation = app.create()
        response = app.send(conversation, question)
        assert response.status_code == 202, response.text
        turn_id = response.json()["id"]
        job, = queue_jobs(app)
        assert job["status"] == "todo"

        assert supervised(app, crash).wait(timeout=25) == 74, app.log_text()
        queued = app.history(conversation)
        assert [(turn["id"], turn["status"]) for turn in queued["turns"]] == [(turn_id, "queued")]
        assert len(queued["messages"]) == len(app.calls) == len(upstream.calls) == 1
        assert queue_jobs(app) == [job]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            saved_id, = conn.execute(
                "SELECT id::text FROM turn_evidence WHERE turn_id=%s AND model_turn=1 "
                "AND call_id='saved' AND source='loki' AND target='stats' AND connection_id=%s",
                (turn_id, upstream.url),
            ).fetchone()
            assert conn.execute(
                "SELECT call_id,status,result FROM investigation_tool_calls WHERE turn_id=%s ORDER BY call_index",
                (turn_id,),
            ).fetchall() == [("saved", "running", None), ("refresh", "pending", None), ("bounded", "pending", None)]
            dead, = conn.execute(
                "SELECT id FROM worker_runs WHERE child_started AND exit_code=74 "
                "AND exited_at IS NOT NULL AND reconciled_at IS NOT NULL",
            ).fetchone()
        old_attempt = UUID(old_attempt_file.read_text(encoding="ascii"))
        upstream.payload = None  # Distinct contents prove reuse versus fresh acquisition.
        replacement = bounded_worker + f'''
from uuid import UUID
from faultlens.persistence.postgres.tool_wal import ToolWalFenceLost
from faultlens.tool_pipeline import CallState, ToolWalEvent, ToolWalEventKind, ToolWalIdentity

assemble = worker.assemble_claimed_turn
def check_old_owner(**kwargs):
    # Retry the original End while the replacement owns the still-running Turn.
    stale_end = ToolWalEvent(ToolWalEventKind.END,
        ToolWalIdentity({conversation!r}, {turn_id!r}, 1, "saved", {str(dead)!r}, 0),
        "loki_query_stats", CallState.COMPLETED, {{"status": "success"}})
    try:
        bootstrap.record_tool_wal(kwargs["pool"], stale_end, attempt_id=UUID({str(old_attempt)!r}))
    except ToolWalFenceLost:
        return assemble(**kwargs)
    os._exit(75)
worker.assemble_claimed_turn = check_old_owner
worker.main()
'''
        assert supervised(app, replacement).wait(timeout=25) == 0, app.log_text()
        delivered = app.history(conversation, "handed_off")
        turn, = delivered["turns"]
        assert (turn["id"], turn["result_type"]) == (turn_id, "report")
        assert [(message["role"], message["content"]) for message in delivered["messages"]] == [
            ("user", question), ("assistant", report),
        ]
        assert queue_jobs(app) == [{**job, "status": "succeeded"}]
        assert len(app.calls) == 2 and not app.reply_overflow
        assert [(url.path, parse_qs(url.query)) for url in map(urlsplit, upstream.calls)] == [
            ("/loki/api/v1/index/stats", {"query": [f'{{app="{call_id}"}}'],
                                         "start": ["1700000000000000000"], "end": ["1700000060000000000"]})
            for call_id in ("saved", "refresh")
        ]
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in app.calls[1]["body"]["messages"] if message["role"] == "tool"]
        assert tuple(identifier for identifier, _ in results) == call_ids
        saved, refreshed, bounded = [result for _, result in results]
        assert saved["status"] == "success" and saved["evidence_ids"] == [saved_id]
        assert saved["data"]["data"] == retained_stats and "recovery_observation" not in saved
        assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
        assert refreshed["data"]["data"] == {"streams": 1, "entries": 1, "bytes": 7}
        fresh_id, = refreshed["evidence_ids"]
        assert fresh_id != saved_id
        assert bounded == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT call_id,id::text,model_turn FROM turn_evidence WHERE turn_id=%s ORDER BY call_id", (turn_id,),
            ).fetchall() == [("refresh", fresh_id, 1), ("saved", saved_id, 1)]
            owner = conn.execute(
                "SELECT worker_run_id,attempt_id,recovered_run_id,recovery_count,model_turn,recovery_frontier,job_id "
                "FROM turns WHERE id=%s", (turn_id,),
            ).fetchone()
        assert owner is not None and owner[0] != dead and owner[1] != old_attempt
        assert owner[2:] == (dead, 1, 2, None, job["id"])
    finally:
        upstream.close()


def test_supervised_replacement_resumes_same_turn_from_partial_mixed_passive_batch(app: Harness) -> None:
    """Recover exact observations from both sources and spend only one reread across the batch."""
    from urllib.parse import parse_qs, urlsplit

    from test_loki_http import LokiFixture
    from test_prometheus_http import PrometheusFixture, configure_conversation_metric, conversation_metric_reply

    metrics, logs = PrometheusFixture(), LokiFixture()
    try:
        configure_conversation_metric(app, metrics)
        app.env["FAULTLENS_LOKI_URL"] = logs.url
        original_stats = {"streams": 2, "entries": 4, "bytes": 28}
        logs.payload = {"status": "success", "data": original_stats, "warnings": []}
        first = conversation_metric_reply(call_id="saved-metric")
        calls = first["choices"][0]["message"]["tool_calls"]
        calls.extend({"id": call_id, "type": "function", "function": {
            "name": "loki_query_stats", "arguments": json.dumps({
                "query": f'{{app="{app_name}"}}', "start": "2023-11-14T22:13:20Z", "end": "2023-11-14T22:14:20Z",
            }),
        }} for call_id, app_name in (("saved-stats", "api"), ("refresh-stats", "worker")))
        calls.extend(conversation_metric_reply(query="process_start_time_seconds", call_id="bounded-metric")
                     ["choices"][0]["message"]["tool_calls"])
        question, report = "请读取服务指标和日志统计。", "已续接原轮次的指标和日志统计观察。"
        app.replies = [first, {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": report,
        }}]}]
        bounded_worker = ONCE + '''
import os
from threading import Lock
from faultlens import bootstrap
from faultlens.loki import LokiAdapter
from faultlens.prometheus import PrometheusAdapter

lock = Lock()
def one_call(operation):
    used = False
    def invoke(*args, **kwargs):
        nonlocal used
        with lock:
            if used:
                os._exit(76)
            used = True
        return operation(*args, **kwargs)
    return invoke

bootstrap.complete = one_call(bootstrap.complete)
LokiAdapter._request = one_call(LokiAdapter._request)
PrometheusAdapter._request = one_call(PrometheusAdapter._request)
'''
        crash = bounded_worker + '''
from faultlens.tool_pipeline import ToolWalEventKind
from faultlens.tool_registry import ExecutionMode

assemble = worker.assemble_claimed_turn
def serial_turn(**kwargs):
    turn = assemble(**kwargs)
    # Force a real partial batch: only the first two calls can commit evidence.
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    return turn
worker.assemble_claimed_turn = serial_turn

wal = bootstrap.record_tool_wal
def crash_before_end(pool, event, *, attempt_id):
    if event.kind is ToolWalEventKind.END and event.identity.call_id == "saved-stats":
        os._exit(74)
    return wal(pool, event, attempt_id=attempt_id)
bootstrap.record_tool_wal = crash_before_end
worker.main()
'''
        app.start()
        conversation = app.create()
        response = app.send(conversation, question)
        assert response.status_code == 202, response.text
        turn_id = response.json()["id"]
        job, = queue_jobs(app)
        assert job["status"] == "todo"

        assert supervised(app, crash).wait(timeout=25) == 74, app.log_text()
        assert metrics.calls == ["/api/v1/query?query=up"] and len(logs.calls) == 1
        assert len(app.calls) == 1
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            retained = dict(conn.execute(
                "SELECT call_id,id::text FROM turn_evidence WHERE turn_id=%s AND model_turn=1", (turn_id,),
            ).fetchall())
            assert set(retained) == {"saved-metric", "saved-stats"}
            assert conn.execute(
                "SELECT call_id,status FROM investigation_tool_calls WHERE turn_id=%s ORDER BY call_index", (turn_id,),
            ).fetchall() == [("saved-metric", "completed"), ("saved-stats", "running"),
                             ("refresh-stats", "pending"), ("bounded-metric", "pending")]
            dead, = conn.execute(
                "SELECT id FROM worker_runs WHERE child_started AND exit_code=74 "
                "AND exited_at IS NOT NULL AND reconciled_at IS NOT NULL",
            ).fetchone()
        queued, = app.history(conversation)["turns"]
        assert (queued["id"], queued["status"]) == (turn_id, "queued"), (queued, app.log_text())
        assert queue_jobs(app) == [job]

        logs.payload = None  # Fresh stats differ from the retained snapshot.
        assert supervised(app, bounded_worker + "\nworker.main()\n").wait(timeout=25) == 0, app.log_text()
        delivered = app.history(conversation)
        turn, = delivered["turns"]
        assert (turn["id"], turn["status"], turn["result_type"]) == (turn_id, "handed_off", "report"), delivered
        assert [(message["role"], message["content"]) for message in delivered["messages"]] == [
            ("user", question), ("assistant", report),
        ]
        assert queue_jobs(app) == [{**job, "status": "succeeded"}]
        assert len(app.calls) == 2 and not app.reply_overflow
        assert metrics.calls == ["/api/v1/query?query=up"]
        assert [(url.path, parse_qs(url.query)) for url in map(urlsplit, logs.calls)] == [
            ("/loki/api/v1/index/stats", {"query": [f'{{app="{app_name}"}}'],
                                         "start": ["1700000000000000000"], "end": ["1700000060000000000"]})
            for app_name in ("api", "worker")
        ]
        resumed = app.calls[1]["body"]["messages"]
        assert [message["tool_calls"] for message in resumed if message.get("tool_calls")] == [calls]
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in resumed if message["role"] == "tool"]
        assert [identifier for identifier, _ in results] == [call["id"] for call in calls]
        saved_metric, saved_stats, fresh, bounded = [result for _, result in results]
        for (identifier, _), saved in zip(results[:2], (saved_metric, saved_stats), strict=True):
            assert saved["status"] == "success" and saved["evidence_ids"] == [retained[identifier]]
            assert "recovery_observation" not in saved
        assert saved_metric["data"]["data"]["result"] == [{"metric": {"job": "api"}, "value": [1700000000, "1"]}]
        assert saved_stats["data"]["data"] == original_stats
        assert fresh["status"] == "success" and fresh["recovery_observation"] == "new"
        assert fresh["data"]["data"] == {"streams": 1, "entries": 1, "bytes": 7}
        fresh_id, = fresh["evidence_ids"]
        assert fresh_id not in retained.values()
        assert bounded == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT call_id,id::text,model_turn,source,connection_id FROM turn_evidence WHERE turn_id=%s ORDER BY call_id",
                (turn_id,),
            ).fetchall() == [("refresh-stats", fresh_id, 1, "loki", logs.url),
                             ("saved-metric", retained["saved-metric"], 1, "prometheus", metrics.url),
                             ("saved-stats", retained["saved-stats"], 1, "loki", logs.url)]
            owner = conn.execute(
                "SELECT worker_run_id,recovered_run_id,recovery_count,model_turn,recovery_frontier,job_id FROM turns WHERE id=%s",
                (turn_id,),
            ).fetchone()
        assert owner is not None and owner[0] != dead
        assert owner[1:] == (dead, 1, 2, None, job["id"])
    finally:
        metrics.close()
        logs.close()


@pytest.mark.parametrize("tool_name", ["tempo_search", "tempo_read_trace"], ids=["search", "trace-by-id"])
def test_supervised_replacement_resumes_same_turn_from_partial_tempo_search_batch(app: Harness, tool_name: str) -> None:
    """A native exit before WAL End preserves the exact Tempo result and permits one new read."""
    from test_tempo_http import TempoFixture

    upstream = TempoFixture()
    try:
        app.env.update(FAULTLENS_TEMPO_URL=upstream.url, FAULTLENS_TEMPO_MAX_TRACES="2",
                       FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                       FAULTLENS_MAX_CONTEXT_BYTES="32768")
        call_ids = ("saved", "refresh", "bounded")
        if tool_name == "tempo_read_trace":
            trace_ids = ("Trace_Original", "Trace_New", "Trace_Unread")
            arguments = [{"trace_id": trace_id} for trace_id in trace_ids]
            saved_target = "trace:Trace_Original"
            expected_requests = [("/api/traces/Trace_Original", {}), ("/api/traces/Trace_New", {})]
            retained_payload = {"batches": [{"scopeSpans": [{"spans": [
                {"traceId": "Trace_Original", "spanId": "root", "name": "GET /cart"},
                {"traceId": "Trace_Original", "spanId": "child", "parentSpanId": "root", "name": "GET db"},
            ]}]}]}
            original_payload = retained_payload
            fresh_payload = {"batches": [{"scopeSpans": [{"spans": [
                {"traceId": "Trace_New", "spanId": "root-new", "name": "GET /checkout"},
            ]}]}]}
        else:
            arguments = [{
                "query": f'{{ resource.service.name = "{call_id}" }}',
                "start": "2023-11-14T22:13:20.25Z" if call_id == "saved" else "2023-11-14T22:13:20Z",
                "end": "2023-11-14T22:14:20Z", "limit": 1,
            } for call_id in call_ids]
            saved_target = "search"
            expected_requests = [
                ("/api/search", {"query": [f'{{ resource.service.name = "{call_id}" }}'],
                                 "start": ["1700000000"], "end": ["1700000060"], "limit": ["1"]})
                for call_id in ("saved", "refresh")
            ]
            original_payload = {"traces": [{"traceID": "retained"}, {"traceID": "trimmed"}]}
            retained_payload = {"traces": [{"traceID": "retained"}]}
            fresh_payload = {"traces": [{"traceID": "fresh"}]}
        upstream.replies[expected_requests[0][0]] = lambda: (206, original_payload)
        calls = [{"id": call_id, "type": "function", "function": {
            "name": tool_name, "arguments": json.dumps(tool_arguments),
        }} for call_id, tool_arguments in zip(call_ids, arguments, strict=True)]
        question, report = "请读取 Tempo 调用链。", "已续接原轮次的调用链观察。"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": calls}}]},
            {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
        ]

        bounded_worker = ONCE + '''
import os
from faultlens import bootstrap
from faultlens.tempo import TempoAdapter

model, request = bootstrap.complete, TempoAdapter._request
model_used = tempo_used = False
async def one_model(*args, **kwargs):
    global model_used
    if model_used:
        os._exit(76)
    model_used = True
    return await model(*args, **kwargs)
def one_tempo(*args, **kwargs):
    global tempo_used
    if tempo_used:
        os._exit(76)
    tempo_used = True
    return request(*args, **kwargs)
bootstrap.complete = one_model
TempoAdapter._request = one_tempo
'''
        original_end = app.tmp / "tempo-original-end.json"
        crash = bounded_worker + f'''
import json
from pathlib import Path
from faultlens.tool_pipeline import ToolWalEventKind
from faultlens.tool_registry import ExecutionMode

assemble = worker.assemble_claimed_turn
def serial_turn(**kwargs):
    turn = assemble(**kwargs)
    # Prevent a sibling dispatch before the first call reaches WAL End.
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    return turn
worker.assemble_claimed_turn = serial_turn

wal = bootstrap.record_tool_wal
def crash_before_end(pool, event, *, attempt_id):
    if event.kind is ToolWalEventKind.END and event.identity.call_id == "saved":
        Path({str(original_end)!r}).write_text(json.dumps({{
            "attempt_id": str(attempt_id), "result": event.result,
        }}), encoding="utf-8")
        os._exit(74)
    return wal(pool, event, attempt_id=attempt_id)
bootstrap.record_tool_wal = crash_before_end
worker.main()
'''
        app.start()
        conversation = app.create()
        response = app.send(conversation, question)
        assert response.status_code == 202, response.text
        turn_id = response.json()["id"]
        job, = queue_jobs(app)
        assert job["status"] == "todo"

        assert supervised(app, crash).wait(timeout=25) == 74, app.log_text()
        queued = app.history(conversation)
        assert [(turn["id"], turn["status"]) for turn in queued["turns"]] == [(turn_id, "queued")]
        assert len(queued["messages"]) == len(app.calls) == 1
        assert upstream.calls == expected_requests[:1]
        assert queue_jobs(app) == [job]
        original = json.loads(original_end.read_text(encoding="utf-8"))
        old_attempt = UUID(original["attempt_id"])
        saved = original["result"]
        assert saved["data"]["data"] == retained_payload and saved["completeness"] == "partial"
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            saved_id, value = conn.execute(
                "SELECT id::text,value FROM turn_evidence WHERE turn_id=%s AND model_turn=1 "
                "AND call_id='saved' AND source='tempo' AND target=%s AND connection_id=%s",
                (turn_id, saved_target, upstream.url),
            ).fetchone()
            assert saved["evidence_ids"] == [saved_id] and saved["data"] == value
            assert conn.execute(
                "SELECT call_id,status,result FROM investigation_tool_calls WHERE turn_id=%s ORDER BY call_index",
                (turn_id,),
            ).fetchall() == [("saved", "running", None), ("refresh", "pending", None), ("bounded", "pending", None)]
            dead, = conn.execute(
                "SELECT id FROM worker_runs WHERE child_started AND exit_code=74 "
                "AND exited_at IS NOT NULL AND reconciled_at IS NOT NULL",
            ).fetchone()

        upstream.replies[expected_requests[1][0]] = lambda: (200, fresh_payload)
        replacement = bounded_worker + f'''
from uuid import UUID
from faultlens.persistence.postgres.tool_wal import ToolWalFenceLost
from faultlens.tool_pipeline import CallState, ToolWalEvent, ToolWalEventKind, ToolWalIdentity

assemble = worker.assemble_claimed_turn
def check_old_owner(**kwargs):
    # The replacement already owns this running Turn; the old End must not land.
    stale_end = ToolWalEvent(ToolWalEventKind.END,
        ToolWalIdentity({conversation!r}, {turn_id!r}, 1, "saved", {str(dead)!r}, 0),
        {tool_name!r}, CallState.COMPLETED, {{"status": "success"}})
    try:
        bootstrap.record_tool_wal(kwargs["pool"], stale_end, attempt_id=UUID({str(old_attempt)!r}))
    except ToolWalFenceLost:
        return assemble(**kwargs)
    os._exit(75)
worker.assemble_claimed_turn = check_old_owner
worker.main()
'''
        assert supervised(app, replacement).wait(timeout=25) == 0, app.log_text()
        delivered = app.history(conversation, "handed_off")
        turn, = delivered["turns"]
        assert (turn["id"], turn["result_type"]) == (turn_id, "report")
        assert [(message["role"], message["content"]) for message in delivered["messages"]] == [
            ("user", question), ("assistant", report),
        ]
        assert queue_jobs(app) == [{**job, "status": "succeeded"}]
        assert len(app.calls) == 2 and not app.reply_overflow
        assert upstream.calls == expected_requests
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in app.calls[1]["body"]["messages"] if message["role"] == "tool"]
        assert tuple(call_id for call_id, _ in results) == call_ids
        assert results[0][1] == saved
        refreshed = results[1][1]
        assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
        assert refreshed["data"]["data"] == fresh_payload
        fresh_id, = refreshed["evidence_ids"]
        assert fresh_id != saved_id
        assert results[2][1] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT call_id,id::text,model_turn FROM turn_evidence WHERE turn_id=%s ORDER BY call_id", (turn_id,),
            ).fetchall() == [("refresh", fresh_id, 1), ("saved", saved_id, 1)]
            owner = conn.execute(
                "SELECT worker_run_id,attempt_id,recovered_run_id,recovery_count,model_turn,recovery_frontier,job_id "
                "FROM turns WHERE id=%s", (turn_id,),
            ).fetchone()
        assert owner is not None and owner[0] != dead and owner[1] != old_attempt
        assert owner[2:] == (dead, 1, 2, None, job["id"])
    finally:
        upstream.close()


@pytest.mark.parametrize("result_type", ["handoff", "report"])
def test_reconcile_acknowledges_committed_turn_after_worker_exit(
    app: Harness, monkeypatch: pytest.MonkeyPatch, result_type: str,
) -> None:
    """Both committed 'handed_off' results survive a confirmed exit before ACK."""
    from procrastinate import App

    from faultlens import supervisor, worker
    from faultlens.config import Settings

    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start()
    conversation = app.create()
    submitted = app.send(conversation, "调查服务错误")
    assert submitted.status_code == 202, submitted.text
    accepted = submitted.json()
    reply = "哪个集群出现错误？" if result_type == "handoff" else "目前只有用户陈述，原因尚未确认。"
    name, arguments = (
        ("ask_user", {"question": reply, "missing_information_significance": "集群范围决定查询目标。"})
        if result_type == "handoff" else
        ("read_context_message", {"message_id": accepted["user_message_id"], "offset": 0})
    )
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": [{
            "id": "delivery-before-ack", "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)},
        }],
    }}]}]
    if result_type == "report":
        app.replies.append({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": reply,
        }}]})
    expected_model_calls = len(app.replies)
    job, = queue_jobs(app)
    before_reconcile: dict[str, Any] = {}

    async def run_without_ack(queue: App, **_: Any) -> None:
        queue_worker = await queue.job_manager.register_worker()
        claimed = await queue.job_manager.fetch_job(["conversations"], queue_worker)
        assert claimed is not None and claimed.id == job["id"]
        await queue.tasks[claimed.task_name](SimpleNamespace(job=claimed), **claimed.task_kwargs)
        # Stop the in-process scheduler after the real handler commits, without ACK.
        doing, = await queue.job_manager.list_jobs_async(queue="conversations", status="doing")
        assert doing.id == claimed.id

    def start_child(_command: list[str], *, env: dict[str, str]) -> SimpleNamespace:
        def wait() -> int:
            with monkeypatch.context() as child_env:
                for name in ("FAULTLENS_WORKER_RUN_ID", "FAULTLENS_SUPERVISOR_ID"):
                    child_env.setenv(name, env[name])
                asyncio.run(worker.run(), loop_factory=asyncio.SelectorEventLoop)
            before_reconcile.update(app.history(conversation))
            turn, = before_reconcile["turns"]
            assert (turn["id"], turn["status"], turn["result_type"]) == (accepted["id"], "handed_off", result_type)
            assert before_reconcile["messages"][-1]["content"] == reply
            return 73  # Simulated confirmed child exit; the supervisor persists the proof.

        return SimpleNamespace(wait=wait)

    settings = Settings.load(env=app.env)
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.setattr(App, "run_worker_async", run_without_ack)
    monkeypatch.setattr(supervisor, "subprocess", SimpleNamespace(Popen=start_child))
    # CLI logging setup would replace pytest's root handlers in this process.
    monkeypatch.setattr(supervisor, "configure_logging", lambda: None)
    monkeypatch.setattr(worker, "configure_logging", lambda: None)
    previous_policy = asyncio.get_event_loop_policy()
    try:
        assert supervisor.supervise() == 73
    finally:
        asyncio.set_event_loop_policy(previous_policy)

    assert app.history(conversation) == before_reconcile
    assert len(app.calls) == expected_model_calls and not app.reply_overflow
    assert queue_jobs(app) == [{**job, "status": "succeeded"}]


def test_confirmed_exit_fails_unsaved_turn_without_new_generation(app: Harness) -> None:
    """模型在途进程退出后保留原消息、失败原因并解锁，不重新生成。

    Args:
        app: 真实 PG、API 与本地 HTTP 模型替身。
    """
    app.start()
    conversation = app.create()
    accepted = app.send(conversation).json()
    app.spawn("supervisor", ["-c", '''
from faultlens.supervisor import supervise
import sys
supervise([sys.executable, "-s", "-c", ''' + repr('''
import os
from faultlens import worker
original = worker.complete_conversation
async def crash(*args, **kwargs):
    """只在本测试授权的进程完成真实替身调用后崩溃。"""
    await original(*args, **kwargs)
    os._exit(71)
worker.complete_conversation = crash
worker.main()
''') + '''])
'''])
    failed = app.history(conversation, "failed")
    assert failed["turns"][0]["id"] == accepted["id"]
    assert failed["turns"][0]["error_code"] == "execution_interrupted"
    assert len(failed["messages"]) == 1
    assert len(app.calls) == 1
    app.processes[-1].wait(timeout=15)
    assert app.send(conversation, "中断后新消息").status_code == 202


@pytest.mark.parametrize("window", ["before_fetch", "after_fetch", "claim_uncommitted"])
def test_queued_window_reclaims_original_without_duplicate_model(app: Harness, window: str) -> None:
    """领取前及领取事务未提交可在证明退出后处理同一消息，不增加生成。

    Args:
        app: 真实 PG/API 与模型替身。
        window: 原生领取或业务领取提交前的崩溃位置。
    """
    app.start()
    conversation = app.create()
    accepted = app.send(conversation).json()
    before = app.history(conversation)
    code = '''
import os, psycopg
from faultlens import worker
from procrastinate.manager import JobManager
'''
    if window == "before_fetch":
        code += '''
original_fetch = JobManager.fetch_job
async def crash(self, *args, **kwargs):
    """只在测试授权的首次原生领取前退出。"""
    os._exit(72)
JobManager.fetch_job = crash
'''
    elif window == "after_fetch":
        code += '''
original_fetch = JobManager.fetch_job
async def crash(self, *args, **kwargs):
    """原生领取已提交，业务尚未执行时退出。"""
    job = await original_fetch(self, *args, **kwargs)
    if job is not None:
        os._exit(72)
    return job
JobManager.fetch_job = crash
'''
    else:
        code += '''
original_execute = psycopg.Connection.execute
def crash(self, query, params=None, **kwargs):
    """业务领取 UPDATE 返回但事务尚未提交时退出。"""
    result = original_execute(self, query, params, **kwargs)
    if isinstance(query, str) and query.startswith("UPDATE turns SET status='running',attempt_id="):
        os._exit(72)
    return result
psycopg.Connection.execute = crash
'''
    crashed = supervised(app, code + "\nworker.main()\n")
    assert crashed.wait(timeout=20) == 72, app.log_text()
    assert app.history(conversation)["messages"] == before["messages"]
    assert app.history(conversation)["turns"][0]["status"] == "queued"
    assert app.calls == []
    assert [job["status"] for job in queue_jobs(app)] == ["todo"]
    replacement = supervised(app, ONCE + "\nworker.main()\n")
    done = app.history(conversation, "succeeded")
    assert replacement.wait(timeout=20) == 0, app.log_text()
    assert done["turns"][0]["id"] == accepted["id"]
    assert done["messages"][0]["id"] == accepted["user_message_id"]
    assert len(done["messages"]) == 2 and len(app.calls) == 1
    assert [job["status"] for job in queue_jobs(app)] == ["succeeded"]


@pytest.mark.parametrize("window,expected,calls", [
    ("claimed", "failed", 0), ("calling", "failed", 1),
    ("validated_fragment", "failed", 1), ("success_uncommitted", "failed", 1),
    ("before_ack", "succeeded", 1), ("after_ack", "succeeded", 1),
])
def test_exit_windows_preserve_formal_result_or_fail(app: Harness, window: str, expected: str, calls: int) -> None:
    """跨可靠提交窗口只复用正式回答，临时片段不成为恢复依据。

    Args:
        app: 真实产品环境与本地模型 HTTP 替身。
        window: 领取后至队列确认后的授权崩溃窗口。
        expected: 对外可见的真实终态。
        calls: 独立期望的模型请求数。
    """
    app.start()
    conversation = app.create()
    accepted = app.send(conversation).json()
    before = app.history(conversation)
    code = '''
import asyncio, os, psycopg
from faultlens import worker
from procrastinate.manager import JobManager
'''
    if window in {"claimed", "validated_fragment"}:
        code += '''
original_fragment = worker.save_fragment
def crash(*args, **kwargs):
    """真实临时片段提交后崩溃，不把片段当作正式回答。"""
    result = original_fragment(*args, **kwargs)
    if args[-1] == PHASE:
        os._exit(73)
    return result
worker.save_fragment = crash
'''.replace("PHASE", repr("generating" if window == "claimed" else "validated"))
    elif window == "calling":
        app.delay = 1
        code += '''
original_complete = worker.complete_conversation
async def crash(*args, **kwargs):
    """真实 HTTP 请求在途且未返回时只退出本测试进程。"""
    async def exit_later():
        """在本地替身接收窗口退出。"""
        await asyncio.sleep(0.5)
        os._exit(73)
    asyncio.create_task(exit_later())
    return await original_complete(*args, **kwargs)
worker.complete_conversation = crash
'''
    elif window == "success_uncommitted":
        code += '''
original_execute = psycopg.Connection.execute
def crash(self, query, params=None, **kwargs):
    """成功 UPDATE 已执行但业务 COMMIT 未发生时退出。"""
    result = original_execute(self, query, params, **kwargs)
    if (isinstance(query, str) and query.startswith("UPDATE turns SET status='succeeded'")
            and result.rowcount == 1):
        os._exit(73)
    return result
psycopg.Connection.execute = crash
'''
    else:
        code += '''
original_finish = JobManager.finish_job
async def crash(self, *args, **kwargs):
    """业务已正式提交，仅在原生队列 ACK 前后注入进程退出。"""
    if AFTER_ACK:
        await original_finish(self, *args, **kwargs)
    os._exit(73)
JobManager.finish_job = crash
'''.replace("AFTER_ACK", repr(window == "after_ack"))
    crashed = supervised(app, code + "\nworker.main()\n")
    assert crashed.wait(timeout=25) == 73, app.log_text()
    after = app.history(conversation, expected)
    assert after["messages"][0] == before["messages"][0]
    assert after["turns"][0]["id"] == accepted["id"]
    assert len(after["messages"]) == (2 if expected == "succeeded" else 1)
    if expected == "succeeded":
        assert after["messages"][1]["content"] == "模型审计回答"
        assert after["turns"][0]["assistant_message_id"] == after["messages"][1]["id"]
    else:
        assert after["turns"][0]["error_code"] == "execution_interrupted"
    events = read_changes(app, conversation, before["cursor"], 3 if expected == "succeeded" else 2)
    assert events[-1]["id"] == after["cursor"]
    assert all(job["status"] != "doing" for job in queue_jobs(app))
    replacement = supervised(app, ONCE + "\nworker.main()\n")
    assert replacement.wait(timeout=20) == 0, app.log_text()
    assert app.history(conversation) == after
    assert len(app.calls) == calls
    assert "model-secret-test" not in app.log_text()


def test_queued_recovery_is_bounded_and_cancel_does_not_restart(app: Harness) -> None:
    """同一排队任务两次领取前中断后明确失败，不无限重排。

    Args:
        app: 真实产品与可审计本地模型替身。
    """
    app.start()
    conversation = app.create()
    app.send(conversation)
    crash = '''
import os
from procrastinate.manager import JobManager
from faultlens import worker
original = JobManager.fetch_job
async def fetched(self, *args, **kwargs):
    """保留真实原生领取，仅在领取后退出。"""
    job = await original(self, *args, **kwargs)
    if job is not None:
        os._exit(74)
    return job
JobManager.fetch_job = fetched
worker.main()
'''
    assert supervised(app, crash).wait(timeout=20) == 74
    assert app.history(conversation)["turns"][0]["status"] == "queued"
    assert supervised(app, crash).wait(timeout=20) == 74
    failed = app.history(conversation, "failed")
    assert failed["turns"][0]["error_code"] == "execution_interrupted"
    assert app.calls == []
    assert all(job["status"] != "doing" for job in queue_jobs(app))


@pytest.mark.parametrize("phase,calls", [("generating", 0), ("validated", 1)])
def test_stale_attempt_cannot_admit_complete_or_fail_new_owner(app: Harness, phase: str, calls: int) -> None:
    """领取代次变更后旧执行者不能调用或写成功失败，退出后才收敛。

    Args:
        app: 真实 PG/API/原生 Worker 与本地模型替身。
        phase: 在模型准入前或完整产物验证后注入新代次。
        calls: 合同允许的替身调用数。
    """
    app.start()
    conversation = app.create()
    app.send(conversation)
    successor = uuid4()
    code = ONCE + '''
import psycopg
from uuid import UUID
original_fragment = worker.save_fragment
def change_attempt(*args, **kwargs):
    """只在测试授权窗口注入新代次，观察旧领取不能再写正式产物。"""
    result = original_fragment(*args, **kwargs)
    if args[-1] == PHASE:
        with psycopg.connect(worker.Settings.load().dsn) as conn:
            conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (CONVERSATION,))
            conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (UUID(SUCCESSOR), args[1]))
    return result
worker.save_fragment = change_attempt
worker.main()
'''.replace("PHASE", repr(phase)).replace("CONVERSATION", repr(conversation)).replace("SUCCESSOR", repr(str(successor)))
    assert supervised(app, code).wait(timeout=20) == 0, app.log_text()
    failed = app.history(conversation, "failed")
    assert failed["turns"][0]["attempt_id"] == str(successor)
    assert failed["turns"][0]["error_code"] == "execution_interrupted", "旧代次不能将新代次直接记为 internal_error"
    assert len(failed["messages"]) == 1
    assert len(app.calls) == calls


def test_repeated_stale_jobs_cannot_claim_current_queued_turn(app: Harness) -> None:
    """原生过期 job 比正式 job 先唤醒及终态重复唤醒，都不能重复生成。

    Args:
        app: 真实产品环境与可审计本地模型替身。
    """
    app.start()
    conversation = app.create()
    accepted = app.send(conversation).json()
    code = '''
from faultlens.config import Settings
from faultlens.queue import create_queue
queue, task, _ = create_queue(Settings.load())
with queue.open():
    for priority in (100, 100, -100, -100):
        task.configure(priority=priority).defer(turn_id=TURN)
'''.replace("TURN", repr(accepted["id"]))
    result = subprocess.run([sys.executable, "-s", "-c", code], env=app.env, cwd=ROOT, capture_output=True, timeout=15)
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=20) == 0
    done = app.history(conversation, "succeeded")
    assert done["turns"][0]["id"] == accepted["id"] and len(done["turns"]) == 1
    assert len(done["messages"]) == 2 and len(app.calls) == 1
    assert all(job["status"] == "succeeded" for job in queue_jobs(app))


def test_supervisor_lost_after_wait_without_persisted_proof_refuses_takeover(app: Harness) -> None:
    """即便旧子进程实际已退出，缺少持久证明也不能凭锁释放接管。

    Args:
        app: 隔离产品与本地模型替身。
    """
    app.start()
    conversation = app.create()
    app.send(conversation)
    app.spawn("lost-supervisor", ["-c", '''
import os, subprocess, sys
from faultlens.supervisor import supervise
original_wait = subprocess.Popen.wait
def lost(self, *args, **kwargs):
    """只终止测试监督者，先等待自己启动的子进程自然退出。"""
    original_wait(self, *args, **kwargs)
    os._exit(78)
subprocess.Popen.wait = lost
supervise([sys.executable, "-s", "-c", CHILD])
'''.replace("CHILD", repr(ONCE + "\nworker.main()\n"))])
    assert app.processes[-1].wait(timeout=20) == 78
    done = app.history(conversation, "succeeded")
    replacement = supervised(app, ONCE + "\nworker.main()\n")
    assert replacement.wait(timeout=20) != 0
    assert "无退出证明" in app.log_text()
    assert app.history(conversation) == done and len(app.calls) == 1


@pytest.mark.parametrize("change", ["permission", "capacity"])
def test_queued_resume_checks_current_permission_and_local_limits(app: Harness, change: str) -> None:
    """可靠排队重领也须重新检查当前外发许可和单次容量，不沿用旧配置。

    Args:
        app: 真实产品运行环境。
        change: 停止旧执行者后收紧的部署配置。
    """
    app.start()
    conversation = app.create()
    app.send(conversation, "不能绕过当前限制" * 10)
    crash = '''
import os
from procrastinate.manager import JobManager
from faultlens import worker
original = JobManager.fetch_job
async def fetched(self, *args, **kwargs):
    """真实领取后、业务领取前退出。"""
    job = await original(self, *args, **kwargs)
    if job is not None:
        os._exit(79)
    return job
JobManager.fetch_job = fetched
worker.main()
'''
    assert supervised(app, crash).wait(timeout=20) == 79
    app.env["FAULTLENS_MODEL_ALLOW_EGRESS" if change == "permission" else "FAULTLENS_MAX_CONTEXT_BYTES"] = "false" if change == "permission" else "100"
    assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=20) == 0, app.log_text()
    failed = app.history(conversation, "failed")
    assert failed["turns"][0]["error_code"] == ("egress_denied" if change == "permission" else "context_limit")
    assert len(failed["messages"]) == 1 and app.calls == []


def test_cancelled_inflight_crash_settles_only_after_wait(app: Harness) -> None:
    """已接受取消的调用在本地崩溃后，必须确认退出才收敛 cancelled。

    Args:
        app: 真实 PG/API/原生 Worker 与本地模型 HTTP 替身。
    """
    app.delay = 2
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "5"
    app.start()
    conversation = app.create()
    app.send(conversation)
    marker, release = app.tmp / "cancel-exit-ready", app.tmp / "allow-cancel-exit"
    code = '''
import asyncio, os
from pathlib import Path
from faultlens import worker
original = worker.complete_conversation
async def crash_on_cancel(*args, **kwargs):
    """取消已到达本地调用，但退出证明前故意保留执行者。"""
    try:
        return await original(*args, **kwargs)
    except asyncio.CancelledError:
        Path(MARKER).touch()
        while not Path(RELEASE).exists():
            await asyncio.sleep(0.02)
        os._exit(80)
worker.complete_conversation = crash_on_cancel
worker.main()
'''.replace("MARKER", repr(str(marker))).replace("RELEASE", repr(str(release)))
    process = supervised(app, code)
    try:
        deadline = time.monotonic() + 30
        while not app.calls and time.monotonic() < deadline:
            threading.Event().wait(0.02)
        assert len(app.calls) == 1
        cancelled = app.client.post(f"/api/conversations/{conversation}/cancel")
        assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling"
        wait_marker(marker)
        assert app.history(conversation)["turns"][0]["status"] == "cancelling"
        assert app.send(conversation, "旧执行未退不能解锁").status_code == 409
    finally:
        release.touch()
    assert process.wait(timeout=20) == 80, app.log_text()
    done = app.history(conversation, "cancelled")
    assert done["turns"][0]["error_code"] is None and not done["turns"][0]["can_retry"]
    assert len(done["messages"]) == 1 and len(app.calls) == 1
    assert all(job["status"] != "doing" for job in queue_jobs(app))
    assert app.send(conversation, "停止后新消息").status_code == 202


def test_lost_supervisor_with_live_child_refuses_takeover(app: Harness) -> None:
    """监督者失联时子进程仍执行，释放会话锁也不能获得死亡证明。

    Args:
        app: 真实产品环境与可审计本地模型替身。
    """
    app.delay = 1
    app.start()
    conversation = app.create()
    app.send(conversation)
    marker = app.tmp / "orphan-exited"
    child = ONCE + '''
from pathlib import Path
try:
    worker.main()
finally:
    Path(MARKER).touch()
'''.replace("MARKER", repr(str(marker)))
    app.spawn("lost-live-supervisor", ["-c", '''
import os, subprocess, sys
from faultlens.supervisor import supervise
def lost(self, *args, **kwargs):
    """故意丢失监督者，已启动子进程按原生排空选项自行退出。"""
    os._exit(81)
subprocess.Popen.wait = lost
supervise([sys.executable, "-s", "-c", CHILD])
'''.replace("CHILD", repr(child))])
    assert app.processes[-1].wait(timeout=20) == 81
    try:
        replacement = supervised(app, ONCE + "\nworker.main()\n")
        assert replacement.wait(timeout=15) != 0
        assert "无退出证明" in app.log_text()
        done = app.history(conversation, "succeeded")
        assert len(done["messages"]) == 2 and len(app.calls) == 1
    finally:
        wait_marker(marker)


@pytest.mark.parametrize("version", [1, 2, 3])
def test_schema_five_upgrade_retains_formal_history(app: Harness, version: int) -> None:
    """v1/v2/v3 显式升级为 schema5，既有正式历史不改写且重复升级幂等。

    Args:
        app: 随机隔离 schema 的产品环境。
        version: 升级前业务版本。
    """
    from procrastinate.schema import SchemaManager

    conversation, message = uuid4(), uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        for number, name in ((1, "001_initial.sql"), (2, "002_realtime.sql"), (3, "003_conversation_control.sql")):
            if number <= version:
                conn.execute((ROOT / "migrations" / name).read_text(encoding="utf-8"))
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES(%s)", (version,))
        conn.execute("INSERT INTO conversations(id,next_seq) VALUES(%s,2)", (conversation,))
        conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES(%s,%s,'user','升级前正式原文',1)", (message, conversation))
    app.start()
    before = app.history(str(conversation))
    assert before["messages"][0]["id"] == str(message)
    assert before["messages"][0]["content"] == "升级前正式原文"
    result = subprocess.run([sys.executable, "-s", "-m", "faultlens.migrate"], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
    assert result.returncode == 0
    assert app.history(str(conversation)) == before
    accepted = app.send(str(conversation)).json()
    assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=20) == 0
    done = app.history(str(conversation), "succeeded")
    assert done["turns"][0]["id"] == accepted["id"] and len(app.calls) == 1


def test_upgrade_backfills_lifecycle_for_legacy_pending_tool_batch(app: Harness) -> None:
    """Schema 31 upgrades preserve every pending logical call identity."""
    from procrastinate.schema import SchemaManager

    investigation_id = uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            version = int(migration.name.split("_", 1)[0])
            if version > 31:
                break
            conn.execute(migration.read_text(encoding="utf-8"))
            conn.execute("UPDATE faultlens_schema_version SET version=%s", (version,))
        assert conn.execute("SELECT version FROM faultlens_schema_version").fetchone() == (31,)

        # The current submission helper writes columns that did not exist in schema 31.
        job_id = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) "
            "VALUES ('investigations','faultlens.investigate',%s) RETURNING id",
            (json.dumps({"investigation_id": str(investigation_id)}),),
        ).fetchone()[0]
        pending_batch = {"role": "assistant", "tool_calls": [
            {"id": "legacy-a", "function": {"name": "prometheus_query", "arguments": '{"query":"up"}'}},
            {"id": "legacy-b", "function": {"name": "loki_query_logs", "arguments": '{"limit":2}'}},
        ]}
        conn.execute(
            "INSERT INTO investigations(id,request_id,request_fingerprint,job_id,status, "
            "model_context,model_round,pending_tool_call) "
            "VALUES (%s,%s,'legacy-pending-batch',%s,'queued',%s,7,%s)",
            (investigation_id, uuid4(), job_id,
             json.dumps([{"role": "user", "content": "Legacy pending batch"}]), json.dumps(pending_batch)),
        )
    result = subprocess.run(
        [sys.executable, "-s", "-m", "faultlens.migrate"],
        cwd=ROOT, env=app.env, capture_output=True, timeout=20,
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        rows = conn.execute(
            "SELECT call_id,tool_name,arguments,state FROM investigation_tool_lifecycle "
            "WHERE investigation_id=%s ORDER BY call_id", (investigation_id,),
        ).fetchall()
    assert rows == [
        ("legacy-a", "prometheus_query", {"query": "up"}, "pending"),
        ("legacy-b", "loki_query_logs", {"limit": 2}, "pending"),
    ]
    assert not app.calls


def test_postgres_guard_disconnect_and_heartbeat_loss_are_not_death(app: Harness) -> None:
    """真实关闭监督者自身 PG 会话及清理心跳，活进程仍禁止接管。

    Args:
        app: 隔离 PG/API 与原生 Worker、本地模型替身。
    """
    app.start()
    conversation = app.create()
    app.send(conversation)
    started, release = app.tmp / "guard-disconnected", app.tmp / "release-guard-child"
    child = ONCE + '''
import asyncio
from pathlib import Path
original = worker.complete_conversation
async def barrier(*args, **kwargs):
    """模型调用前保持本任务执行者存活，直到测试释放。"""
    Path(STARTED).touch()
    while not Path(RELEASE).exists():
        await asyncio.sleep(0.02)
    return await original(*args, **kwargs)
worker.complete_conversation = barrier
worker.main()
'''.replace("STARTED", repr(str(started))).replace("RELEASE", repr(str(release)))
    app.spawn("guard-disconnect-supervisor", ["-c", '''
import psycopg, subprocess, sys
from faultlens.supervisor import supervise
original_execute = psycopg.Connection.execute
original_wait = subprocess.Popen.wait
guard = None
def remember(self, query, params=None, **kwargs):
    """只记录本监督者自己取得的保护连接，不读取其他进程。"""
    global guard
    result = original_execute(self, query, params, **kwargs)
    if isinstance(query, str) and query.startswith("SELECT pg_try_advisory_lock(1919022)"):
        guard = self
    return result
def disconnected(self, *args, **kwargs):
    """本监督者主动关闭自身 PG 连接，模拟断 PG 和锁自动释放。"""
    guard.close()
    return original_wait(self, *args, **kwargs)
psycopg.Connection.execute = remember
subprocess.Popen.wait = disconnected
supervise([sys.executable, "-s", "-c", CHILD])
'''.replace("CHILD", repr(child))])
    supervisor = app.processes[-1]
    try:
        wait_marker(started)
        prune = '''
import asyncio, sys
from faultlens.config import Settings
from faultlens.queue import create_queue
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
async def prune():
    """使用官方机制清理全部旧心跳，但不宣称其代表退出。"""
    queue, _, _ = create_queue(Settings.load())
    async with queue.open_async():
        await queue.job_manager.prune_stalled_workers(0)
asyncio.run(prune())
'''
        result = subprocess.run([sys.executable, "-s", "-c", prune], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        replacement = supervised(app, ONCE + "\nworker.main()\n")
        assert replacement.wait(timeout=15) != 0
        assert app.history(conversation)["turns"][0]["status"] == "running"
        assert app.calls == []
        assert app.send(conversation, "没有死亡证明不能解锁").status_code == 409
    finally:
        release.touch()
        supervisor.wait(timeout=20)
    done = app.history(conversation, "succeeded")
    assert len(done["messages"]) == 2 and len(app.calls) == 1
