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
from uuid import uuid4

import psycopg
import pytest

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


@pytest.mark.parametrize("next_action", ["send", "retry"])
def test_supervised_exit_does_not_resume_admitted_tool_and_renders_input_note(app: Harness, next_action: str) -> None:
    from test_prometheus_http import PrometheusFixture, configure_conversation_metric, conversation_metric_reply

    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        first = conversation_metric_reply(query="up", call_id="private-model-id")
        calls = first["choices"][0]["message"]["tool_calls"]
        invalid = conversation_metric_reply(query="never-send", call_id="rejected-id")["choices"][0]["message"]["tool_calls"][0]
        invalid["function"]["arguments"] = json.dumps({"query": "never-send", "mode": "instant", "unexpected": True})
        denied = conversation_metric_reply(query="unadmitted", call_id="invalid-range")["choices"][0]["message"]["tool_calls"][0]
        denied["function"]["arguments"] = json.dumps({"query": "unadmitted", "mode": "range"})
        calls[:0] = [invalid, denied]
        app.replies = [first, *({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": answer,
        }}]} for answer in ("新轮独立完成。", "后续已回答。"))]
        app.start()
        conversation = app.create()
        question = "读取服务指标。"
        old = app.send(conversation, question).json()
        # Exit after the real admitted observation has reached the local source,
        # before its result is available to the model or can be delivered.
        crash = '''
import os
from faultlens import worker
from faultlens.prometheus import PrometheusAdapter
request = PrometheusAdapter._request

def exit_after_observation(*args, **kwargs):
    request(*args, **kwargs)
    os._exit(74)

PrometheusAdapter._request = exit_after_observation
worker.main()
'''
        assert supervised(app, crash).wait(timeout=25) == 74, app.log_text()
        viewed = app.history(conversation)
        turn, = viewed["turns"]
        assert turn["id"] == old["id"] and turn["status"] == "interrupted" and turn["can_retry"]
        assert [m["content"] for m in viewed["messages"]] == [question]
        assert upstream.calls == ["/api/v1/query?query=up"] and len(app.calls) == 1
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            intents = conn.execute("SELECT to_jsonb(c)-'intended_at' FROM tool_calls c WHERE turn_id=%s", (old["id"],)).fetchall()
            assert intents == [({"conversation_id": conversation, "turn_id": old["id"], "attempt_id": turn["attempt_id"],
                                 "assistant_step_seq": 0, "call_index": 2, "tool_name": "prometheus_query"},)]
            assert conn.execute("SELECT 1 FROM investigation_tool_calls WHERE turn_id=%s", (old["id"],)).fetchone() is None
            assert conn.execute("SELECT recovery_frontier,turn_checkpoint FROM turns WHERE id=%s", (old["id"],)).fetchone() == (None, None)
        assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=25) == 0
        assert len(app.calls) == 1 and len(upstream.calls) == 1

        if next_action == "retry":
            body = {"submission_id": str(uuid4())}
            url = f"/api/conversations/{conversation}/turns/{old['id']}/retry"
            response = app.client.post(url, json=body)
            assert app.client.post(url, json=body).json() == response.json()
            assert response.json()["user_message_id"] == old["user_message_id"]
            receiver = question
        else:
            receiver = "换一个问题。"
            response = app.send(conversation, receiver)
        assert response.status_code == 202, response.text
        accepted = response.json()
        assert accepted["id"] != old["id"]
        assert "input_note" not in accepted
        assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=25) == 0, app.log_text()
        viewed = app.history(conversation, "succeeded")
        assert [t["status"] for t in viewed["turns"]] == ["interrupted", "succeeded"]
        assert all("input_note" not in t for t in viewed["turns"])
        originals = [question] if next_action == "retry" else [question, receiver]
        assert [m["content"] for m in viewed["messages"] if m["role"] == "user"] == originals
        assert len(app.calls) == 2 and len(upstream.calls) == 1
        model_request = app.calls[1]["body"]["messages"]
        annotated, = [m for m in model_request if isinstance(m.get("content"), str) and "[处理附注：" in m["content"]]
        assert annotated["role"] == "user"
        assert annotated["content"].endswith("\n\n" + receiver)
        assert "未确认的工具调用结果未知" in annotated["content"]
        assert not any(m.get("tool_calls") or m["role"] == "tool" for m in model_request)
        if next_action == "send":
            assert not any(m.get("content") == question for m in model_request)
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            stored = conn.execute("SELECT input_note,turn_checkpoint FROM turns WHERE id=%s", (accepted["id"],)).fetchone()
            assert stored == ({"kind": "interrupted_turn", "turn_id": old["id"]}, None)

        later = "继续。"
        assert app.send(conversation, later).status_code == 202
        assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=25) == 0, app.log_text()
        members = app.calls[2]["body"]["messages"]
        assert [m for m in members if isinstance(m.get("content"), str) and "[处理附注：" in m["content"]] == [annotated]
        assert members[-1]["content"] == later
        assert len(app.calls) == 3 and len(upstream.calls) == 1 and not app.reply_overflow
    finally:
        upstream.close()


def test_retry_note_does_not_rewrite_already_delivered_input(app: Harness) -> None:
    """U1 and its already-delivered reply stay ahead of the receiving retry note."""
    app.start()
    conversation = app.create()
    question = "Explain service latency."
    first = app.send(conversation, question).json()
    notice = "此轮没有完成。"
    # Seed the durable shape of a failed Turn that delivered an assistant reply.
    # Keep real API admission, native job/Worker and proven exit for subsequent attempts.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assistant = uuid4()
        conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'assistant',%s,2)",
                     (assistant, conversation, notice))
        conn.execute("UPDATE conversations SET next_seq=3 WHERE id=%s", (conversation,))
        conn.execute("UPDATE turns SET status='failed',assistant_message_id=%s,error_code='invalid_model_response',"
                     "error_message='stub notice',response=jsonb_build_object('status','failed') WHERE id=%s",
                     (assistant, first["id"]))
    previous_retry = app.client.post(f"/api/conversations/{conversation}/turns/{first['id']}/retry",
                                     json={"submission_id": str(uuid4())})
    assert previous_retry.status_code == 202, previous_retry.text
    crash = '''''
import os
from faultlens import worker
original = worker.complete_conversation
async def disappear(*args, **kwargs):
    await original(*args, **kwargs)
    os._exit(74)
worker.complete_conversation = disappear
worker.main()
'''''
    assert supervised(app, crash).wait(25) == 74, app.log_text()
    interrupted = previous_retry.json()["id"]
    retry = app.client.post(f"/api/conversations/{conversation}/turns/{interrupted}/retry",
                            json={"submission_id": str(uuid4())})
    assert retry.status_code == 202, retry.text
    assert supervised(app, ONCE + "\nworker.main()\n").wait(25) == 0, app.log_text()
    assert len(app.calls) == 2
    messages = [m for m in app.calls[-1]["body"]["messages"] if m["role"] in ("user", "assistant")]
    plain = next(i for i, m in enumerate(messages) if m["content"] == question)
    assert messages[plain]["role"] == "user" and messages[plain + 1]["content"] == notice
    assert "[处理附注：" in messages[plain + 2]["content"] and question not in messages[plain + 2]["content"]
    assert [m["content"] for m in app.history(conversation)["messages"] if m["role"] == "user"] == [question]


@pytest.mark.parametrize("next_action", ["send", "retry"])
def test_input_note_survives_when_receiving_turn_delivers_no_reply(app: Harness, next_action: str) -> None:
    app.start()
    conversation = app.create()
    interrupted = app.send(conversation, "旧轮原文不能进入模型历史").json()
    crash = '''
import os
from faultlens import worker
original = worker.complete_conversation
async def disappear(*args, **kwargs):
    await original(*args, **kwargs)
    os._exit(74)
worker.complete_conversation = disappear
worker.main()
'''
    assert supervised(app, crash).wait(25) == 74, app.log_text()
    assert app.history(conversation)["turns"][-1]["status"] == "interrupted"

    original = "接收附注但没有交付回复的输入"
    receiver = app.send(conversation, original).json()
    app.model_status = 503
    assert supervised(app, ONCE + "\nworker.main()\n").wait(25) == 0, app.log_text()
    history = app.history(conversation, "failed")
    assert history["turns"][-1]["assistant_message_id"] is None
    annotation, = [m["content"] for m in app.calls[-1]["body"]["messages"] if "[处理附注：" in (m.get("content") or "")]
    note, source_text = annotation.split("\n\n", 1)
    assert source_text == original

    later = "另一个问题"
    if next_action == "retry":
        accepted = app.client.post(f"/api/conversations/{conversation}/turns/{receiver['id']}/retry",
                                   json={"submission_id": str(uuid4())})
        assert accepted.json()["user_message_id"] == receiver["user_message_id"]
    else:
        accepted = app.send(conversation, later)
    assert accepted.status_code == 202, accepted.text
    app.model_status = 200
    assert supervised(app, ONCE + "\nworker.main()\n").wait(25) == 0, app.log_text()
    assert len(app.calls) == 3 and not app.reply_overflow
    users = [m["content"] for m in app.calls[-1]["body"]["messages"] if m["role"] == "user"]
    expected = [annotation] if next_action == "retry" else [annotation, later]
    assert users[-len(expected):] == expected
    assert sum(original in entry for entry in users) == 1
    assert not any("旧轮原文不能进入模型历史" in entry for entry in users)
    history = app.history(conversation, "succeeded")
    assert history["turns"][0]["id"] == interrupted["id"]
    assert [m["content"] for m in history["messages"] if m["role"] == "user"] == [
        "旧轮原文不能进入模型历史", original, *([later] if next_action == "send" else []),
    ]
    assert note not in json.dumps(history, ensure_ascii=False)


@pytest.mark.parametrize("queue_state", ["todo", "doing"], ids=["legacy-staged", "legacy-staged-fetched"])
def test_supervisor_does_not_execute_preexisting_staged_turn(app: Harness, queue_state: str) -> None:
    """The old version staged a proven dead Turn as queued with no live owner."""
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, "旧轮保留原消息").json()
    old_worker = uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("INSERT INTO worker_runs(id,child_started,exited_at,exit_code,reconciled_at) "
                     "VALUES (%s,true,now(),74,now())", (old_worker,))
        conn.execute("UPDATE turns SET recovery_count=1,recovered_run_id=%s,"
                     "recovery_frontier=jsonb_build_object('worker_run_id',%s::text,'model_turn',1,'recovery_count',0) "
                     "WHERE id=%s", (old_worker, old_worker, accepted["id"]))
    if queue_state == "doing":
        # An upgrade can encounter an unfinished reconciliation after fetch.
        # Use the real native fetch, then let the Supervisor prove its exit.
        # Startup retirement normally prevents even reaching that window.
        crash = '''
import asyncio, os, sys
from faultlens.config import Settings
from faultlens.queue import create_conversation_queue
from faultlens.db import create_pool
from faultlens.supervisor import register_worker
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
settings = Settings.load()
async def fetch():
    register_worker(create_pool(settings))
    queue, _ = create_conversation_queue(settings)
    async with queue.open_async():
        identity = await queue.job_manager.register_worker()
        assert await queue.job_manager.fetch_job(["conversations"], identity) is not None
        os._exit(74)
asyncio.run(fetch())
'''
        # Disable only pre-start retirement to reproduce a state created by
        # old code; the real exit proof and reconciliation still run.
        command = "from faultlens import supervisor; import sys; " \
                  "supervisor._retire_before_start = skip; " \
                  "raise SystemExit(supervisor.supervise([sys.executable,'-s','-c'," + repr(crash) + "]))"
        app.spawn("legacy-supervisor", ["-c", "async def skip(*args): pass\n" + command])
        assert app.processes[-1].wait(timeout=25) == 74, app.log_text()
    else:
        assert supervised(app, ONCE + "\nworker.main()\n").wait(timeout=25) == 0, app.log_text()
    current = app.history(conversation)
    turn, = current["turns"]
    assert turn["status"] == "interrupted" and turn["id"] == accepted["id"] and turn["can_retry"]
    assert [m["content"] for m in current["messages"]] == ["旧轮保留原消息"]
    assert [job["status"] for job in queue_jobs(app)] == ["failed"]
    assert not app.calls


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


def test_confirmed_exit_interrupts_unsaved_turn_without_new_generation(app: Harness) -> None:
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
    app.processes[-1].wait(timeout=20)
    interrupted = app.history(conversation)
    turn, = interrupted["turns"]
    assert turn["id"] == accepted["id"]
    assert turn["status"] == "interrupted"
    assert turn["error_code"] == "execution_interrupted" and turn["can_retry"]
    assert len(interrupted["messages"]) == 1
    assert len(app.calls) == 1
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
    ("claimed", "interrupted", 0), ("calling", "interrupted", 1),
    ("validated_fragment", "interrupted", 1), ("success_uncommitted", "interrupted", 1),
    ("before_ack", "succeeded", 1), ("after_ack", "succeeded", 1),
])
def test_exit_windows_preserve_formal_result_or_interrupt(app: Harness, window: str, expected: str, calls: int) -> None:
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
    failed = app.history(conversation, "interrupted")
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
