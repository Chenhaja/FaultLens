"""通过真实 HTTP、PG 事务与独立 Worker 验证实时接续。"""
import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import psycopg
import pytest

from test_conversation_http import Harness, ROOT, app  # noqa: F401


def read_changes(harness: Harness, conversation: str, position: str, count: int, headers: dict[str, str] | None = None) -> list[dict[str, Any]]:
    """补读指定数量的正式 SSE 事件并主动断线。

    Args:
        harness: 隔离产品环境。
        conversation: 当前会话。
        position: 初始可靠游标。
        count: 要读取的正式变化数。
        headers: 可选重连头。

    Returns:
        含 SSE 身份与 JSON 的事件列表。
    """
    with harness.client.stream("GET", f"/api/conversations/{conversation}/events", params={"cursor": position}, headers=headers) as response:
        assert response.status_code == 200
        events = []
        current: dict[str, Any] = {}
        for line in response.iter_lines():
            if line.startswith("event: "):
                current["event"] = line[7:]
            elif line.startswith("id: "):
                current["id"] = line[4:]
            elif line.startswith("data: "):
                current["data"] = json.loads(line[6:])
            elif line == "":
                if current.get("event") == "change":
                    events.append(current)
                    if len(events) == count:
                        return events
                current = {}
    pytest.fail("未读到所需正式变化")


@pytest.mark.parametrize("content", ["大正文🙂" * 9000, '\u0001"\\\n中🙂' * 7000])
def test_large_validated_fragments_before_delayed_success(app: Harness, content: str) -> None:
    """正式提交受锁阻塞时，大正文按安全帧完整展示且不推进可靠游标。"""
    app.delay = 1
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "5"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "262144"
    app.reply["choices"][0]["message"]["content"] = content
    app.start()
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    app.worker()
    # 模型响应先阻塞在替身，待领取完成后锁住正式成功事务使用的会话行。
    # 使用模型响应屏障以外的事务锁：领取后 generating 已跨连接提交。
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        running = app.history(conversation)
        if running["turns"][0]["status"] == "running":
            break
        threading.Event().wait(0.02)
    else:
        pytest.fail("未观察到运行状态")
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as gate:
        gate.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,))
        before = app.history(conversation)
        received: list[dict[str, Any]] = []
        with app.client.stream("GET", f"/api/conversations/{conversation}/events", params={"cursor": before["cursor"]}) as response:
            frame: list[str] = []
            for line in response.iter_lines():
                frame.append(line)
                if line != "":
                    continue
                if "event: fragment" in frame:
                    assert len(("\n".join(frame) + "\n").encode("utf-8")) <= 65536
                    assert not any(item.startswith("id:") for item in frame)
                    fragment = json.loads(next(item[6:] for item in frame if item.startswith("data: ")))
                    if fragment["phase"] == "validated":
                        received.append(fragment)
                        if "".join(item["text"] for item in received) == content:
                            break
                frame = []
            assert app.history(conversation) == before
            assert [item["sequence"] for item in received] == list(range(2, 2 + len(received)))
            assert {item["attempt_id"] for item in received} == {before["turns"][0]["attempt_id"]}
            assert len(received) > 1
            gate.commit()
    after = app.history(conversation, "succeeded")
    assert after["messages"][-1]["content"] == content
    changes = read_changes(app, conversation, before["cursor"], 2)
    assert all(len(json.dumps(item).encode()) < 65536 for item in changes)
    assert changes[-1]["id"] == after["cursor"]
    assert len(app.calls) == 1


def test_history_gap_duplicates_resume_and_scope(app: Harness) -> None:
    """快照后的变化无空窗、重复身份稳定，Last-Event-ID 优先且不得跨范围。"""
    app.start()
    conversation = app.create()
    position = app.history(conversation)["cursor"]
    assert app.send(conversation).status_code == 202
    events = read_changes(app, conversation, position, 2)
    assert events == read_changes(app, conversation, position, 2)
    assert events[-1]["id"] == app.history(conversation)["cursor"]
    assert [item["data"]["kind"] for item in events] == ["message.created", "turn.created"]
    assert len({item["data"]["change_id"] for item in events}) == 2
    assert all(item["data"]["reload"] for item in events)
    assert read_changes(app, conversation, "bad", 1, {"Last-Event-ID": events[0]["id"]}) == events[1:]
    other = app.create()
    assert app.client.get(f"/api/conversations/{other}/events", params={"cursor": position}).status_code == 409
    path = f"/api/conversations/{conversation}/events"
    for invalid in ("bad", position.rsplit(".", 1)[0] + ".999", position.rsplit(".", 1)[0] + ".-1"):
        assert app.client.get(path, params={"cursor": invalid}).status_code == 400
    assert app.client.get(path).status_code == 400
    assert app.calls == []


def test_late_commit_after_snapshot_is_not_lost(app: Harness) -> None:
    """已分配作用域版本的未提交事务，不会被快照游标越过。"""
    app.start()
    conversation = app.create()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as gate:
        gate.execute("SELECT pg_advisory_lock(20201205)")
        gate.execute("CREATE FUNCTION pause_accept() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(20201205); RETURN NEW; END $$")
        gate.execute("CREATE TRIGGER zz_pause_accept AFTER INSERT ON turns FOR EACH ROW EXECUTE FUNCTION pause_accept()")
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(app.send, conversation)
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if gate.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event='advisory' AND pid<>pg_backend_pid() AND query LIKE 'INSERT INTO turns%'").fetchone()[0]:
                        break
                    threading.Event().wait(0.02)
                else:
                    pytest.fail("未到达晚提交屏障")
                old = app.history(conversation)
                assert old["messages"] == [] and old["turns"] == []
                with app.client.stream("GET", f"/api/conversations/{conversation}/events", params={"cursor": old["cursor"]}) as response:
                    assert response.status_code == 200
                    lines = response.iter_lines()
                    assert next(lines) == ": keepalive"
                    gate.execute("SELECT pg_advisory_unlock(20201205)")
                    assert pending.result().status_code == 202
                    changes = []
                    for line in lines:
                        if line.startswith("data: "):
                            changes.append(json.loads(line[6:]))
                            if len(changes) == 2:
                                break
                    assert [item["kind"] for item in changes] == ["message.created", "turn.created"]
                    assert len(app.history(conversation)["messages"]) == 1
            finally:
                gate.execute("SELECT pg_advisory_unlock_all()")


def test_cursor_expiry_before_and_during_subscription(app: Harness) -> None:
    """GC 后明确要求重新加载；控制事件不推进可靠游标。"""
    app.start()
    conversation = app.create()
    position = app.history(conversation)["cursor"]
    path = f"/api/conversations/{conversation}/events"
    # 在接收事务内模拟保留窗口前移，避免订阅先读完变化后再清理造成合法续接。
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE FUNCTION expire_cursor_on_accept() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE change_scopes SET floor=version WHERE scope_id=NEW.conversation_id; DELETE FROM durable_changes WHERE scope_id=NEW.conversation_id; RETURN NEW; END $$")
        conn.execute("CREATE TRIGGER zz_expire_cursor_on_accept AFTER INSERT ON turns FOR EACH ROW EXECUTE FUNCTION expire_cursor_on_accept()")
    with app.client.stream("GET", path, params={"cursor": position}) as response:
        lines = response.iter_lines()
        assert next(lines) == ": keepalive"
        assert app.send(conversation).status_code == 202
        received = []
        heartbeats = 0
        for line in lines:
            if line == ": keepalive":
                heartbeats += 1
                assert heartbeats <= 25, "订阅未在保留窗口失效后明确要求重新读取"
            received.append(line)
            if line.startswith("data:") and "cursor_expired" in line:
                break
        assert "event: reload_required" in received
        assert not any(line.startswith("id:") for line in received)
    assert app.client.get(path, params={"cursor": position}).status_code == 410
    with app.client.stream("GET", path, params={"cursor": app.history(conversation)["cursor"]}) as response:
        assert response.status_code == 200


def test_cross_process_fragments_disconnect_does_not_restart(app: Harness) -> None:
    """短期片段跨进程且不含未验证正文；断线不取消或重启模型。"""
    app.delay = 1
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "5"
    app.reply["choices"][0]["message"]["content"] = "model-secret-test PRIVATE-123 测试完整输出"
    app.start(worker=True)
    # 约束审计短期表不能保存跨 chunk 的秘密或推理。
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE FUNCTION assert_safe_fragment() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.text LIKE '%model-secret-test%' OR NEW.text LIKE '%PRIVATE-123%' OR NEW.text LIKE '%不应展示的推理%' THEN RAISE EXCEPTION 'unsafe fragment'; END IF; RETURN NEW; END $$")
        conn.execute("CREATE TRIGGER assert_safe_fragment BEFORE INSERT ON temporary_fragments FOR EACH ROW EXECUTE FUNCTION assert_safe_fragment()")
    conversation = app.create()
    position = app.history(conversation)["cursor"]
    submitted = app.send(conversation).json()
    with app.client.stream("GET", f"/api/conversations/{conversation}/events", params={"cursor": position}) as response:
        event_lines: list[str] = []
        for line in response.iter_lines():
            event_lines.append(line)
            if line == "" and "event: fragment" in event_lines:
                break
            if line == "":
                event_lines = []
        assert "event: fragment" in event_lines
        assert not any(line.startswith("id:") for line in event_lines)
        fragment = json.loads(next(line[6:] for line in event_lines if line.startswith("data:")))
        assert fragment["turn_id"] == submitted["id"]
        assert fragment["phase"] == "generating" and fragment["text"] == ""
        assert fragment["sequence"] == 1 and fragment["attempt_id"]
    data = app.history(conversation, "succeeded")
    assert len(app.calls) == 1 and app.calls[0]["body"]["stream"] is True
    assert "model-secret-test" not in json.dumps(data)
    assert "PRIVATE-123" not in json.dumps(data)
    assert "reasoning_content" not in json.dumps(data)
    assert data["messages"][-1]["content"] == "[REDACTED] [REDACTED] 测试完整输出"


@pytest.mark.parametrize("body", [
    b'data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"partial"},"finish_reason":"stop"}]}\n\n',
    b'data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"partial"},"finish_reason":"length"}]}\n\ndata: [DONE]\n\n',
    b'data: {"choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"private"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n',
])
def test_stream_requires_done_stop_and_artifact(app: Harness, body: bytes) -> None:
    """缺少 DONE、截断或仅有内部推理都必须失败，不保存正式助手消息。"""
    app.raw_reply = body
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert len(data["messages"]) == 1
    assert data["turns"][0]["error_code"] == "invalid_model_response"
    assert len(app.calls) == 1


def test_history_version_and_turns_share_repeatable_snapshot(app: Harness) -> None:
    """历史读取被阻塞时提交状态更新，版本和状态仍来自同一快照。"""
    app.start()
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    before = app.history(conversation)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as gate:
        gate.execute("LOCK TABLE turns IN ACCESS EXCLUSIVE MODE")
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(app.history, conversation)
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    gate.execute("SELECT pg_stat_clear_snapshot()")
                    if gate.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT t.id,t.status,t.user_message_id%'").fetchone()[0]:
                        break
                    threading.Event().wait(0.02)
                else:
                    pytest.fail("历史未到达快照屏障")
                gate.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,))
                gate.execute("UPDATE turns SET status='running' WHERE conversation_id=%s", (conversation,))
                gate.commit()
                assert pending.result() == before
            finally:
                gate.rollback()
    after = app.history(conversation)
    assert after["turns"][0]["status"] == "running"
    assert after["cursor"] != before["cursor"]
    changes = read_changes(app, conversation, before["cursor"], 1)
    assert changes[0]["id"] == after["cursor"]


def test_retention_floor_and_stale_attempt_fragments(app: Harness) -> None:
    """统一变化保留窗口有界，临时片段只展示当前尝试且不改变正式游标。"""
    from uuid import uuid4

    app.start()
    conversation = app.create()
    initial = app.history(conversation)["cursor"]
    turn = app.send(conversation).json()["id"]
    attempt, stale = uuid4(), uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s WHERE id=%s", (attempt, turn))
        conn.execute("SELECT record_change('conversation',%s,'test.retention',%s) FROM generate_series(1,1001)", (conversation, turn))
        conn.execute("INSERT INTO temporary_fragments(turn_id,attempt_id,sequence,text,phase) VALUES(%s,%s,1,'旧尝试不得拼接','generating'),(%s,%s,1,'','generating')", (turn, stale, turn, attempt))
        conn.execute("INSERT INTO temporary_fragments(turn_id,attempt_id,sequence,text,phase,expires_at) VALUES(%s,%s,2,'过期不得展示','generating',clock_timestamp()-interval '1 second')", (turn, attempt))
    snapshot = app.history(conversation)
    assert snapshot["turns"][0]["attempt_id"] == str(attempt)
    path = f"/api/conversations/{conversation}/events"
    assert app.client.get(path, params={"cursor": initial}).status_code == 410
    with app.client.stream("GET", path, params={"cursor": snapshot["cursor"]}) as response:
        visible = []
        for line in response.iter_lines():
            visible.append(line)
            if line == ": keepalive":
                break
        assert visible.count("event: fragment") == 1
        assert "旧尝试" not in "".join(visible) and "过期不得展示" not in "".join(visible)
        assert str(attempt) in "".join(visible)
        assert not any(line.startswith("id:") for line in visible)
    assert app.history(conversation) == snapshot


def test_idle_api_cleans_expired_fragments_in_bounded_batches(app: Harness) -> None:
    """无新生成时 API 生命周期仍分批清理临时记录且不推进正式游标。"""
    from uuid import uuid4

    app.start()
    conversation = app.create()
    turn = app.send(conversation).json()["id"]
    before = app.history(conversation)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("INSERT INTO temporary_fragments(turn_id,attempt_id,sequence,text,phase,expires_at) SELECT %s,%s,n,'','generating',clock_timestamp()-interval '1 second' FROM generate_series(1,501) n", (turn, uuid4()))
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        records = [json.loads(line) for line in app.log_text().splitlines() if line.startswith('{')]
        counts = [record["count"] for record in records if record["event"] == "fragment_cleanup_completed"]
        if sum(counts) == 501:
            break
        threading.Event().wait(0.05)
    else:
        pytest.fail("空闲 API 未独立清理过期临时记录")
    assert all(0 <= count <= 500 for count in counts)
    assert app.history(conversation) == before
    assert app.calls == []


def test_idle_cleanup_failure_is_visible_and_next_cycle_recovers(app: Harness) -> None:
    """周期清理故障有安全堆栈，修复依赖后下一周期可继续运行。"""
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("ALTER TABLE temporary_fragments RENAME TO unavailable_fragments")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        records = [json.loads(line) for line in app.log_text().splitlines() if line.startswith('{')]
        failures = [record for record in records if record["event"] == "fragment_cleanup_failed"]
        if failures:
            break
        threading.Event().wait(0.05)
    else:
        pytest.fail("周期清理故障未显式记录")
    assert failures[0]["stack"] and failures[0]["exception_type"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("ALTER TABLE unavailable_fragments RENAME TO temporary_fragments")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        records = [json.loads(line) for line in app.log_text().splitlines() if line.startswith('{')]
        if any(record["event"] == "fragment_cleanup_completed" and record["timestamp"] > failures[-1]["timestamp"] for record in records):
            break
        threading.Event().wait(0.05)
    else:
        pytest.fail("依赖恢复后清理周期未继续")
    assert app.client.get('/api/conversations').status_code == 200
    assert app.calls == []


def test_stream_database_failure_closes_without_json_and_logs_lifecycle(app: Harness) -> None:
    """响应头前数据库错误为 503，流中错误只断流并记录安全生命周期。"""
    app.start()
    conversation = app.create()
    position = app.history(conversation)["cursor"]
    path = f"/api/conversations/{conversation}/events"
    with app.client.stream("GET", path, params={"cursor": position}) as response:
        assert response.status_code == 200
        lines = response.iter_lines()
        assert next(lines) == ": keepalive"
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("ALTER TABLE durable_changes RENAME TO unavailable_changes")
        try:
            remainder = list(lines)
        except Exception as exc:
            import httpx
            assert isinstance(exc, httpx.RemoteProtocolError)
            remainder = []
        assert not any("detail" in line or line.startswith("id:") for line in remainder)
    assert app.client.get(path, params={"cursor": position}).status_code == 503
    logs = [json.loads(line) for line in app.log_text().splitlines() if line.startswith('{')]
    assert sum(record["event"] == "sse_started" for record in logs) == 2
    failures = [record for record in logs if record["event"] == "sse_failed"]
    assert len(failures) == 2
    assert all(record["stack"] and record["exception_type"] and record["request_id"] for record in failures)
    assert "test-password-secret" not in app.log_text()
    assert "model-secret-test" not in app.log_text()


@pytest.mark.parametrize("commit_first", [True, False])
def test_same_scope_two_writers_follow_commit_or_rollback(app: Harness, commit_first: bool) -> None:
    """同范围第二写等待首写提交或回滚，业务与正式变化共同可见或消失。"""
    from uuid import uuid4

    app.start()
    conversation = app.create()
    before = app.history(conversation)
    marker = "writer_" + uuid4().hex

    def second_write() -> None:
        """使用独立真实连接提交第二条业务消息。"""
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], application_name=marker) as conn:
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES(%s,%s,'assistant','第二写',2)", (uuid4(), conversation))

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as first, psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as monitor:
        first.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES(%s,%s,'user','首写',1)", (uuid4(), conversation))
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(second_write)
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if monitor.execute("SELECT count(*) FROM pg_stat_activity WHERE application_name=%s AND wait_event_type='Lock'", (marker,)).fetchone()[0]:
                        break
                    threading.Event().wait(0.02)
                else:
                    pytest.fail("同范围第二写未等待事务锁")
                assert not pending.done()
                assert app.history(conversation) == before
            finally:
                if commit_first:
                    first.commit()
                else:
                    first.rollback()
            pending.result(timeout=5)
    after = app.history(conversation)
    assert [message["content"] for message in after["messages"]] == (["首写", "第二写"] if commit_first else ["第二写"])
    events = read_changes(app, conversation, before["cursor"], 2 if commit_first else 1)
    assert [event["data"]["version"] for event in events] == ([1, 2] if commit_first else [1])
    assert events[-1]["id"] == after["cursor"]
    assert len({event["data"]["change_id"] for event in events}) == len(events)
    assert app.calls == []


def test_more_than_one_hundred_changes_resume_without_loss(app: Harness) -> None:
    """超过单批上限的正式变化按序全部送达且可从最后应用位置接续。"""
    app.start()
    conversation = app.create()
    position = app.history(conversation)["cursor"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("SELECT record_change('conversation',%s,'test.batch',%s) FROM generate_series(1,205)", (conversation, conversation))
    events = read_changes(app, conversation, position, 205)
    assert [event["data"]["version"] for event in events] == list(range(1, 206))
    assert len({event["data"]["change_id"] for event in events}) == 205
    assert events[-1]["id"] == app.history(conversation)["cursor"]
    assert read_changes(app, conversation, events[99]["id"], 105) == events[100:]
    assert app.calls == []


def test_upgrade_existing_version_one_preserves_history(app: Harness) -> None:
    """显式增量升级保留既有消息和队列，不重建表。"""
    from procrastinate.schema import SchemaManager
    from uuid import uuid4

    conversation, message = uuid4(), uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute((ROOT / "migrations" / "001_initial.sql").read_text(encoding="utf-8"))
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES(1)")
        conn.execute("INSERT INTO conversations(id,next_seq) VALUES(%s,2)", (conversation,))
        conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES(%s,%s,'user','升级前正式历史',1)", (message, conversation))
    app.start()
    data = app.history(str(conversation))
    assert data["messages"][0]["content"] == "升级前正式历史"
    assert data["messages"][0]["id"] == str(message)
    assert data["cursor"].endswith(".0")
    result = subprocess.run([sys.executable, "-s", "-m", "faultlens.migrate"], env=app.env, cwd=ROOT, capture_output=True)
    assert result.returncode == 0
    assert app.history(str(conversation)) == data
