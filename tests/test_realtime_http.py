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
    with app.client.stream("GET", path, params={"cursor": position}) as response:
        lines = response.iter_lines()
        assert next(lines) == ": keepalive"
        assert app.send(conversation).status_code == 202
        # 同事务故障注入模拟保留窗口前移，验收仍通过 HTTP。
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("UPDATE change_scopes SET floor=version WHERE scope_id=%s", (conversation,))
            conn.execute("DELETE FROM durable_changes WHERE scope_id=%s", (conversation,))
        received = []
        for line in lines:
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
                    if gate.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT id,status,user_message_id%'").fetchone()[0]:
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
