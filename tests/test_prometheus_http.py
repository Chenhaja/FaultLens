from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import httpx
import psycopg
import pytest

from legacy_handoff_fixture import LEGACY_CALL_ID, seed_legacy_queued_handoff
from test_conversation_http import Harness, app


class PrometheusFixture:
    """测试内标准 Prometheus HTTP API 替身，不安装本地 Prometheus。"""

    def __init__(self) -> None:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                owner.calls.append(self.path)
                owner.authorizations.append(self.headers.get("Authorization"))
                if owner.on_request is not None:
                    owner.on_request(self.path)
                if owner.request_started is not None:
                    owner.request_started.set()
                if owner.release_request is not None:
                    owner.release_request.wait(10)
                if self.path.startswith("/api/v1/query"):
                    payload: Any = {"status": "success", "data": {"resultType": "vector", "result": [{"metric": {"job": "api"}, "value": [1700000000, "1"]}]}, "warnings": [], "infos": []}
                else:
                    payload = {"status": "success", "data": [], "warnings": [], "infos": []}
                reply = owner.reply() if owner.reply is not None else (200, owner.payload if owner.payload is not None else payload)
                if reply is None:
                    self.close_connection = True
                    return
                status, payload = reply
                encoded = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.on_request: Any = None
        self.request_started: threading.Event | None = None
        self.release_request: threading.Event | None = None
        self.calls: list[str] = []
        self.authorizations: list[str | None] = []
        self.payload: dict[str, Any] | None = None
        self.reply: Callable[[], tuple[int, Any] | None] | None = None
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


def conversation_metric_reply(query: str = "up", call_id: str = "metric-one") -> dict[str, Any]:
    return {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": [{"id": call_id, "type": "function", "function": {
            "name": "prometheus_query", "arguments": json.dumps({"query": query, "mode": "instant"}),
        }}],
    }}]}


def configure_conversation_metric(app: Harness, upstream: PrometheusFixture) -> None:
    app.env.update(
        FAULTLENS_PROMETHEUS_URL=upstream.url,
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768",
    )


@pytest.mark.parametrize("wal_failure", [False, True], ids=["durable-wal", "wal-unavailable"])
def test_conversation_delivers_configured_metric_in_the_submitted_turn(app: Harness, wal_failure: bool) -> None:
    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        private_label = "PRIVATE-789"
        source_token = "observability-test-token"
        app.env["FAULTLENS_PROMETHEUS_BEARER_TOKEN"] = source_token
        upstream.payload = {"status": "success", "data": {"resultType": "vector", "result": [{
            "metric": {"job": "api", "private_field": "fixture field value", "trace": private_label,
                       "echoed_token": source_token}, "value": [1700000000, "1"],
        }]}, "warnings": []}
        report = "已读取本次指标快照。"
        # The invalid domain query is listed first; its sibling still gets to
        # make the one valid observation and the model receives both in order.
        first = conversation_metric_reply(query="invalid;query", call_id="invalid-metric")
        first["choices"][0]["message"]["tool_calls"].extend(
            conversation_metric_reply()["choices"][0]["message"]["tool_calls"],
        )
        app.replies = [first, {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": report,
        }}]}]
        app.start()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            if wal_failure:
                conn.execute("""
                    CREATE FUNCTION reject_turn_wal() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'fixture WAL unavailable'; END $$
                """)
                conn.execute("""
                    CREATE TRIGGER reject_turn_wal BEFORE INSERT ON investigation_tool_calls
                    FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL) EXECUTE FUNCTION reject_turn_wal()
                """)
            else:
                conn.execute("CREATE TABLE fixture_wal_changes (seq serial, call_id text, status text)")
                conn.execute("""
                    CREATE FUNCTION audit_turn_wal() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.status='completed' AND NOT EXISTS (
                            SELECT 1 FROM turn_evidence WHERE conversation_id=NEW.conversation_id
                              AND turn_id=NEW.turn_id AND model_turn=NEW.model_turn AND call_id=NEW.call_id
                        ) THEN RAISE EXCEPTION 'WAL End preceded evidence'; END IF;
                        INSERT INTO fixture_wal_changes(call_id,status) VALUES (NEW.call_id,NEW.status);
                        RETURN NEW;
                    END $$
                """)
                conn.execute("""
                    CREATE TRIGGER audit_turn_wal AFTER INSERT OR UPDATE ON investigation_tool_calls
                    FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL) EXECUTE FUNCTION audit_turn_wal()
                """)
        app.worker()
        conversation = app.create()
        accepted = app.send(conversation, "请查询当前 Prometheus up 指标")
        assert accepted.status_code == 202
        history = app.history(conversation, "handed_off")
        turn, = history["turns"]
        assert upstream.calls == ["/api/v1/query?query=up"]
        assert upstream.authorizations == ["Bearer " + source_token]
        assert turn["id"] == accepted.json()["id"] and turn["result_type"] == "report"
        assert history["messages"][-1]["content"] == report
        assert len(app.calls) == 2 and not app.reply_overflow
        assert {item["function"]["name"] for item in app.calls[0]["body"]["tools"]} == {
            "ask_user", "read_context_message", "submit_service_mapping",
            "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
        }
        failed_call, metric_call = [m for m in app.calls[1]["body"]["messages"] if m["role"] == "tool"]
        assert [failed_call["tool_call_id"], metric_call["tool_call_id"]] == ["invalid-metric", "metric-one"]
        failed = json.loads(failed_call["content"])
        assert failed == {"status": "failed", "error_code": "invalid_promql", "evidence_ids": [], "requeried": False}
        payload = json.loads(metric_call["content"])
        assert payload["status"] == "success" and payload["completeness"] == "complete"
        sample, = payload["data"]["data"]["result"]
        assert sample == {"metric": {"job": "api", "private_field": "[REDACTED]", "trace": "[REDACTED]",
                                     "echoed_token": "[REDACTED]"}, "value": [1700000000, "1"]}
        evidence_id, = payload["evidence_ids"]
        root = f"/api/investigations/{turn['investigation_id']}"
        detail = app.client.get(root)
        assert detail.status_code == 200 and detail.json()["report"] == report
        card, = detail.json()["evidence"]
        assert (card["id"], card["source"], card["target"], card["available"]) == (evidence_id, "prometheus", "query", True)
        assert card["query"] is None and "value" not in card
        assert app.client.get(f"{root}/evidence").json()["evidence"] == [card]
        snapshot = app.client.get(f"{root}/evidence/{evidence_id}")
        assert snapshot.status_code == 200 and snapshot.json()["value"]["data"]["result"] == [sample]
        calls = detail.json()["tool_calls"]
        assert len(calls) == (0 if wal_failure else 2)
        for index, (call, status) in enumerate(zip(calls, ("failed", "completed"))):
            assert call == {"id": str(UUID(call["id"])), "tool_name": "prometheus_query", "model_turn": 1,
                            "call_index": index, "status": status, "result": {}}
        assert "metric-one" not in detail.text + snapshot.text
        assert all(secret not in detail.text + snapshot.text + json.dumps(history) + app.log_text()
                   for secret in (private_label, source_token, "fixture field value"))
        # Verify private ownership and WAL separately from the safe evidence DTO.
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT id::text,source,model_turn,call_id,query,value,sensitive_processed FROM turn_evidence "
                "WHERE conversation_id=%s AND turn_id=%s", (conversation, turn["id"]),
            ).fetchall() == [(evidence_id, "prometheus", 1, "metric-one", "up", payload["data"], True)]
            records = conn.execute(
                "SELECT model_turn,call_index,call_id,status,result FROM investigation_tool_calls "
                "WHERE conversation_id=%s AND turn_id=%s ORDER BY call_index", (conversation, turn["id"]),
            ).fetchall()
            if wal_failure:
                assert not records
                assert "tool WAL event persistence failed (start)" in app.log_text()
            else:
                assert records == [(1, 0, "invalid-metric", "failed", failed),
                                   (1, 1, "metric-one", "completed", payload)]
                changes = conn.execute("SELECT call_id,status FROM fixture_wal_changes ORDER BY seq").fetchall()
                assert changes[:2] == [("invalid-metric", "pending"), ("metric-one", "pending")]
                for call_id, outcome in (("invalid-metric", "failed"), ("metric-one", "completed")):
                    assert [state for name, state in changes if name == call_id] == ["pending", "running", outcome]
        # Repeated public history/detail reads must not run a query or a model.
        assert app.history(conversation) == history
        assert app.client.get(f"/api/investigations/{turn['investigation_id']}").json() == detail.json()
        assert upstream.calls == ["/api/v1/query?query=up"] and len(app.calls) == 2
    finally:
        upstream.close()


def test_investigation_detail_orders_only_linked_tool_metadata(app: Harness) -> None:
    from types import SimpleNamespace

    from faultlens.db import create_pool
    from faultlens.persistence.postgres.conversation_repository import deliver_turn
    from faultlens.react_loop import AgentRunResult, AgentRunStatus

    app.start()
    conversation, foreign_conversation = UUID(app.create()), UUID(app.create())
    marker = "PRIVATE-8765"
    checkpoint = [{"role": "tool", "content": "SYNTHETIC-CHECKPOINT"}]

    def enqueue(owner: UUID, question: str) -> UUID:
        accepted = app.send(str(owner), question)
        assert accepted.status_code == 202, accepted.text
        return UUID(accepted.json()["id"])

    settings = SimpleNamespace(dsn=app.env["FAULTLENS_DATABASE_DSN"])
    with create_pool(settings) as pool:
        origin = enqueue(conversation, "Inspect the metric")
        investigation = deliver_turn(pool, conversation, origin, checkpoint,
                                     AgentRunResult(AgentRunStatus.HANDOFF, report="Which region?", model_turn=2))
        ordinary = enqueue(conversation, "Unrelated question")
        assert deliver_turn(pool, conversation, ordinary, [],
                            AgentRunResult(AgentRunStatus.NONE, report="Ordinary answer")) is None
        continuation = enqueue(conversation, "EU region")
        assert deliver_turn(pool, conversation, continuation, [],
                            AgentRunResult(AgentRunStatus.FAILED, error_code="fixture_failure"),
                            selected_investigation_id=investigation) == investigation
        foreign = enqueue(foreign_conversation, "Foreign question")
        foreign_investigation = deliver_turn(pool, foreign_conversation, foreign, [],
                                             AgentRunResult(AgentRunStatus.REPORT, report="Unrelated report"))
        assert investigation is not None and foreign_investigation is not None

        expected = [
            (origin, 1, 0, "z-first", "prometheus_query", "completed"),
            (origin, 1, 1, "a-second", "prometheus_query", "failed"),
            (origin, 2, 0, "z-first", "tempo_search", "unknown"),
            (continuation, 1, 0, "z-first", "loki_query_logs", "failed"),
        ]
        excluded = [
            (ordinary, 1, 0, "unlinked", "prometheus_query", "completed"),
            (foreign, 1, 0, "outside", "prometheus_query", "completed"),
            (origin, 1, 2, "unsupported", f"https://example.invalid/{marker}", "failed"),
        ]
        ids = [uuid4() for _ in expected + excluded]
        with pool.connection() as conn:
            for id_, (turn, model_turn, index, call_id, name, status) in reversed(list(zip(ids, expected + excluded))):
                owner = foreign_conversation if turn == foreign else conversation
                conn.execute("""
                    INSERT INTO investigation_tool_calls
                        (id,conversation_id,turn_id,model_turn,call_index,call_id,tool_name,arguments,status,result,
                         completed_at,assistant_content,rationale,observation,next_step)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,'{"query":"SYNTHETIC-ARGUMENT"}',%s,
                            '{"data":"SYNTHETIC-RESULT","returned_after_cancel":true}',now(),%s,%s,%s,%s)
                """, (id_, owner, turn, model_turn, index, call_id, name, status,
                      "SYNTHETIC-ASSISTANT", "SYNTHETIC-REASONING", "SYNTHETIC-OBSERVATION", "SYNTHETIC-NEXT-STEP"))

    endpoint = f"/api/investigations/{investigation}"
    assert app.client.get(endpoint, auth=None).status_code == 401
    response = app.client.get(endpoint)
    assert response.status_code == 200, response.text
    detail = response.json()
    assert detail["tool_calls"] == [
        {"id": str(id_), "tool_name": name, "model_turn": model_turn, "call_index": index,
         "status": status, "result": {}}
        for id_, (_, model_turn, index, _, name, status) in zip(ids, expected)
    ]
    assert detail["evidence"] == []
    assert not any(private in response.text for private in ("SYNTHETIC-", marker, "z-first", "example.invalid"))
    assert app.client.get(endpoint).json() == detail
    assert app.calls == []


@pytest.mark.parametrize("deny", ["connection", "egress"])
def test_conversation_without_observation_authority_does_not_query(app: Harness, deny: str) -> None:
    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        if deny == "connection":
            del app.env["FAULTLENS_PROMETHEUS_URL"]
            # Even a model request for the registered tool is not a binding.
            app.replies = [conversation_metric_reply()]
        else:
            app.env["FAULTLENS_MODEL_ALLOW_EGRESS"] = "false"
        app.start(worker=True)
        conversation = app.create()
        accepted = app.send(conversation)
        if deny == "connection":
            assert accepted.status_code == 202
            failed, = app.history(conversation, "failed")["turns"]
            assert failed["error_code"] == "unsupported_tool_call"
            assert len(app.calls) == 1
        else:
            assert accepted.status_code == 403  # Existing enqueue-time egress authorization.
            assert not app.history(conversation)["turns"] and not app.calls
        assert upstream.calls == []
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT id FROM turn_evidence").fetchall() == []
    finally:
        upstream.close()


@pytest.mark.parametrize("fence", ["cancel", "owner"])
def test_conversation_observation_rechecks_the_current_fence_at_dispatch(app: Harness, fence: str) -> None:
    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        app.replies = [conversation_metric_reply()]
        app.start()
        # Pause the real adapter at its transport boundary: the model call and
        # batch admission have already run, but last-use observation hasn't.
        app.worker(f"""
from pathlib import Path
import time
from faultlens.prometheus import PrometheusAdapter
from faultlens.worker import main

request = PrometheusAdapter._request
audit = Path({str(app.tmp)!r})

def pause(self, *args, **kwargs):
    (audit / 'metric-awaiting-admission').touch()
    try:
        deadline = time.monotonic() + 10
        while not (audit / 'release-metric').exists():
            if time.monotonic() >= deadline:
                raise TimeoutError('fixture observation gate')
            time.sleep(0.01)
        return request(self, *args, **kwargs)
    finally:
        (audit / 'metric-admission-finished').touch()

PrometheusAdapter._request = pause
main()
""")
        conversation = app.create()
        accepted = app.send(conversation)
        assert accepted.status_code == 202
        turn_id = accepted.json()["id"]

        def wait_marker(name: str) -> None:
            deadline = time.monotonic() + 15
            while not (app.tmp / name).exists():
                assert time.monotonic() < deadline, app.log_text()
                time.sleep(0.025)

        wait_marker("metric-awaiting-admission")
        if fence == "cancel":
            cancelled = app.client.post(f"/api/conversations/{conversation}/turns/{turn_id}/cancel")
            assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling"
        else:
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                # Simulate the ownership fence changing before a stale executor
                # enters the transport, while keeping the Turn status running.
                assert conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s AND status='running'",
                                    (uuid4(), turn_id)).rowcount == 1
        (app.tmp / "release-metric").touch()
        wait_marker("metric-admission-finished")
        if fence == "cancel":
            assert app.history(conversation, "cancelled")["turns"][0]["id"] == turn_id
        assert upstream.calls == [] and len(app.calls) == 1 and not app.reply_overflow
        if fence == "owner":
            deadline = time.monotonic() + 10
            while "tool WAL event persistence failed (end)" not in app.log_text():
                assert time.monotonic() < deadline, app.log_text()
                time.sleep(0.025)
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT id FROM turn_evidence WHERE turn_id=%s", (turn_id,)).fetchall() == []
            if fence == "owner":
                assert conn.execute("SELECT status,result FROM investigation_tool_calls WHERE turn_id=%s",
                                    (turn_id,)).fetchall() == [("running", None)]
    finally:
        upstream.close()


def test_prometheus_requests_identity_encoding_for_bounded_raw_response() -> None:
    from faultlens.prometheus import PrometheusAdapter

    headers_seen: list[str | None] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            headers_seen.append(self.headers.get("Accept-Encoding"))
            payload = json.dumps({"status": "success", "data": {"resultType": "vector", "result": []}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        adapter = PrometheusAdapter(
            f"http://127.0.0.1:{server.server_port}", allow_egress=True,
            allow_insecure_monitoring_http=False,
        )
        result = adapter.query("up")
        assert result["status"] == "success"
        assert headers_seen == ["identity"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


@pytest.mark.parametrize("cancel_first", [True, False], ids=["cancel-before-dispatch", "inflight-before-cancel"])
def test_observation_dispatch_and_cancel_share_admission_gate(
    app: Harness, cancel_first: bool,
) -> None:
    """Cancellation and observation dispatch are ordered at the public HTTP boundary."""
    fixture = PrometheusFixture()
    model_started, release_model = threading.Event(), threading.Event()
    fixture.request_started, fixture.release_request = threading.Event(), threading.Event()
    app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    reply = {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
        "id": "gated-observation", "type": "function", "function": {"name": "prometheus_discover", "arguments": json.dumps({"operation": "label_names"})},
    }]}}]}
    app.replies = [lambda body: (model_started.set(), release_model.wait(10), reply)[-1]]
    ready, release = app.tmp / "observation-ready", app.tmp / "observation-release"
    try:
        app.start()
        source = ""
        if cancel_first:
            # Pause immediately before the real domain admission gate. A table
            # lock is no longer a safe barrier: progress writes also use that
            # table and may hold the investigation row needed by cancellation.
            source = f"""
import time
from pathlib import Path
from faultlens import worker
original = worker.investigations._call_observation
def before_admission(*args, **kwargs):
    Path({str(ready)!r}).touch()
    deadline = time.monotonic() + 15
    while not Path({str(release)!r}).exists():
        if time.monotonic() >= deadline:
            raise AssertionError("test did not release admission barrier")
        time.sleep(0.02)
    return original(*args, **kwargs)
worker.investigations._call_observation = before_admission
worker.main()
"""
        app.worker(source or None)
        created = app.client.post("/api/investigations", json={"question": "取消取证竞争", "submission_id": str(uuid4())})
        assert created.status_code == 202, created.text
        identifier = created.json()["id"]
        assert model_started.wait(10)
        release_model.set()
        if cancel_first:
            deadline = time.monotonic() + 10
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert ready.exists(), app.log_text()
            assert fixture.calls == []
        else:
            assert fixture.request_started.wait(10)
            assert len(fixture.calls) == 1
        cancelled = app.client.post(f"/api/investigations/{identifier}/cancel")
        assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling", cancelled.text
        release.touch()
        fixture.release_request.set()
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{identifier}").json()
            if detail["status"] == "cancelled":
                break
            time.sleep(0.05)
        assert detail["status"] == "cancelled", detail
        assert detail["report"] is None
        assert len(app.calls) == 1 and not app.reply_overflow
        assert len(fixture.calls) == (0 if cancel_first else 1), fixture.calls
        assert len(detail["evidence"]) == (0 if cancel_first else 1)
        if not cancel_first:
            result = detail["tool_calls"][0]["result"]
            assert result["returned_after_cancel"] is True and result["used_for_analysis"] is False
            evidence_id = detail["evidence"][0]["id"]
            assert app.client.get(f"/api/investigations/{identifier}/evidence/{evidence_id}").status_code == 200
    finally:
        release.touch()
        release_model.set()
        fixture.release_request.set()
        fixture.close()


@pytest.mark.parametrize("retirement", ["expired", "capacity"])
def test_agent_prometheus_query_persists_evidence_and_history_read_does_not_requery(app: Harness, retirement: str) -> None:
    fixture = PrometheusFixture()
    try:
        fixture.payload = {"status": "success", "data": {"resultType": "vector", "result": [{"metric": {"job": "api", "representative_label": "x" * 1024}, "value": [1700000000, "1"]}]}, "warnings": [], "infos": []}
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_EVIDENCE_RETENTION_SECONDS"] = "1" if retirement == "expired" else "3600"
        app.env["FAULTLENS_EVIDENCE_RETENTION_MAX_BYTES"] = "2048" if retirement == "capacity" else str(536_870_912)
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-prom", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up{job=\"api\"}", "mode": "instant"})},
            }]}}]},
            lambda body: {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "report-prom", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                    "coverage": "Prometheus 即时查询", "certainty": "inconclusive", "conclusion": "当前快照不足以确定原因", "evidence": json.loads(body["messages"][-1]["content"])["evidence_ids"],
                    "alternatives": ["仍存在其他原因"], "gaps": ["缺少更长时间范围与目标映射"], "recommendations": ["补充区间查询"],
                    "risks": ["单点快照不能证明根因"], "recovery_status": "未验证",
                })},
            }]}}]},
        ]
        app.start()
        capabilities = app.client.get("/api/prometheus")
        assert capabilities.status_code == 200
        assert capabilities.json()["configured"] is True
        assert "password" not in capabilities.text and "token" not in capabilities.text
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="Prometheus")
        app.worker()
        detail = app.independent_detail(investigation_id)
        assert detail["status"] == "completed_inconclusive", detail
        assert any(call["function"]["name"] == "prometheus_query" for call in app.calls[0]["body"]["tools"])
        assert len(app.calls) == 2 and not app.reply_overflow
        assert len(fixture.calls) == 1
        evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence")
        assert evidence.status_code == 200
        assert len(evidence.json()["evidence"]) == 1
        evidence_id = evidence.json()["evidence"][0]["id"]
        snapshot = app.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
        assert snapshot.status_code == 200
        assert snapshot.json()["query"] == 'up{job="api"}'
        assert snapshot.json()["value"]["data"]["result"] == [{"metric": {"job": "api", "representative_label": "x" * 1024}, "value": [1700000000, "1"]}]
        assert app.client.get(f"/api/investigations/{uuid4()}/evidence/{evidence_id}").status_code == 404
        if retirement == "expired":
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("UPDATE investigation_evidence SET executed_at=now()-interval '2 seconds' WHERE id=%s", (evidence_id,))
        else:
            filler_call_id = uuid4()
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute(
                    "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) VALUES (%s,%s,'capacity-filler','prometheus_query','{}','succeeded','{}')",
                    (filler_call_id, investigation_id),
                )
                conn.execute(
                    "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,executed_at,completeness,value,warnings,sensitive_processed) "
                    "VALUES (%s,%s,%s,'prometheus','capacity-filler',now(),'complete',%s,'[]',true)",
                    (uuid4(), investigation_id, filler_call_id, json.dumps({"padding": [str(uuid4()) for _ in range(100)]})),
                )
        deadline = time.monotonic() + 4
        expired = None
        while time.monotonic() < deadline:
            expired = app.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
            if expired.status_code == 410:
                break
            time.sleep(0.05)
        assert expired is not None and expired.status_code == 410, expired.text if expired is not None else "not polled"
        reason = "超过配置保留期限" if retirement == "expired" else "超过配置保留容量"
        assert expired.json()["detail"] == "证据已清理：" + reason
        evidence_after_cleanup = app.client.get(f"/api/investigations/{investigation_id}/evidence").json()["evidence"]
        stale = next(item for item in evidence_after_cleanup if item["id"] == evidence_id)
        assert stale["available"] is False
        assert stale["unavailable_reason"] == retirement
        old_report = app.client.get(f"/api/investigations/{investigation_id}").json()["report"]
        assert old_report is not None
        assert old_report["evidence"] == [evidence_id]
        assert app.client.get(f"/api/investigations/{uuid4()}/evidence/{evidence_id}").status_code == 404
        assert app.client.get(f"/api/investigations/{investigation_id}/evidence/{uuid4()}").status_code == 404
        assert len(fixture.calls) == 1
        app.replies = [{"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "历史报告仅供参考"}}]}]
        reference_conversation = app.create()
        referenced = app.send(reference_conversation, "请解释历史调查", reference_ids=[investigation_id])
        assert referenced.status_code == 202, referenced.text
        reference_history = app.history(reference_conversation, "succeeded")
        reference = next(message for message in reference_history["messages"] if message["role"] == "user")["references"][0]
        assert reference["investigation_id"] == investigation_id
        assert reference["report"]["evidence"] == [evidence_id]
        assert {item["id"]: item for item in reference["evidence"]}[evidence_id] == {"id": evidence_id, "available": False, "unavailable_reason": retirement}
        assert reference["report"]["conclusion"] == "当前快照不足以确定原因"
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["report"]["evidence"] == [evidence_id]
        assert len(fixture.calls) == 1
        assert len(app.calls) == 3 and not app.reply_overflow
    finally:
        fixture.close()


@pytest.mark.parametrize("retirement", ["expired", "capacity"])
def test_report_retention_expires_independently_and_preserves_its_identity(app: Harness, retirement: str) -> None:
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.env["FAULTLENS_REPORT_RETENTION_SECONDS"] = "5" if retirement == "expired" else "3600"
    app.env["FAULTLENS_REPORT_RETENTION_MAX_BYTES"] = "2048" if retirement == "capacity" else str(134_217_728)
    app.env["FAULTLENS_EVIDENCE_RETENTION_SECONDS"] = "3600"
    report = {
        "coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因", "evidence": [],
        "alternatives": ["其他原因未知"], "gaps": ["缺少现场观测"], "recommendations": ["补充指标与日志"],
        "risks": ["不构成根因确认"], "recovery_status": "未验证",
    }

    def reply(content: dict[str, Any], call_id: str) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": call_id, "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(content)},
        }]}}]}

    app.replies = [reply(report, "report-retention"), {"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": "引用报告的只读说明",
    }}]}]
    app.start(worker=True)
    accepted = app.client.post("/api/investigations", json={"question": "服务为什么变慢？", "submission_id": str(uuid4())})
    assert accepted.status_code == 202, accepted.text
    investigation_id = accepted.json()["id"]
    detail = app.independent_detail(investigation_id)
    assert detail["status"] == "completed_inconclusive", detail
    assert detail["report_available"] is True
    report_id = detail["report_id"]
    assert detail["source_message_id"] is None
    assert app.client.get("/api/conversations").json()["conversations"] == []
    reference_conversation = app.create()
    referenced = app.send(reference_conversation, "解释被引用的报告", reference_ids=[investigation_id])
    assert referenced.status_code == 202, referenced.text
    reference_history = app.history(reference_conversation, "succeeded")
    reference = next(message for message in reference_history["messages"] if message["role"] == "user")["references"][0]
    assert reference["report_id"] == report_id
    assert reference["report"] == detail["report"] == report
    if retirement == "capacity":
        # Cross the cap only after admitting the reference. An immediately
        # over-cap source races reference admission against the cleanup timer.
        filler_report = {**report, "coverage": " ".join(str(uuid4()) for _ in range(80))}
        app.replies = [reply(filler_report, "report-capacity-filler")]
        filler = app.client.post("/api/investigations", json={"question": "增加用于容量清理的报告", "submission_id": str(uuid4())})
        assert filler.status_code == 202, filler.text
        assert app.independent_detail(filler.json()["id"])["status"] == "completed_inconclusive"
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["report_available"] is False:
            break
        time.sleep(0.05)
    assert detail["report_id"] == report_id
    assert detail["report"] is None
    assert detail["report_unavailable_reason"] == retirement
    reference_history = app.history(reference_conversation)
    reference = next(message for message in reference_history["messages"] if message["role"] == "user")["references"][0]
    assert reference["report_id"] == report_id
    assert reference["report"] is None
    assert reference["report_unavailable_reason"] == retirement
    assert len(app.calls) == (3 if retirement == "capacity" else 2) and not app.reply_overflow



def test_evidence_persistence_failure_is_visible_as_investigation_failure(app: Harness) -> None:
    fixture = PrometheusFixture()
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-save-failure", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]},
        ]
        app.start()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("CREATE FUNCTION reject_evidence_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test evidence persistence failure'; END $$")
            conn.execute("CREATE TRIGGER reject_evidence_snapshot BEFORE INSERT ON investigation_evidence FOR EACH ROW EXECUTE FUNCTION reject_evidence_snapshot()")
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="Prometheus")
        app.worker()
        detail = app.independent_detail(investigation_id)
        assert detail["status"] == "failed", detail
        assert detail["failure_code"] == "investigation_execution_failed"
        assert len(app.calls) == 1 and not app.reply_overflow
        assert detail["report"] is None
        assert detail["evidence"] == []
        assert len(fixture.calls) == 1
    finally:
        try:
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("DROP TRIGGER IF EXISTS reject_evidence_snapshot ON investigation_evidence")
                conn.execute("DROP FUNCTION IF EXISTS reject_evidence_snapshot()")
        except Exception:
            pass
        fixture.close()



def test_evidence_read_auth_is_separate_from_model_egress_permission(app: Harness) -> None:
    app.start()
    created = app.client.post("/api/investigations", json={"question": "只读取已保存证据", "submission_id": str(uuid4())})
    assert created.status_code == 202
    investigation_id = created.json()["id"]
    evidence_id = uuid4()
    tool_call_id = uuid4()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(
            "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) VALUES (%s,%s,'auth-seed','prometheus_query','{}','succeeded','{}')",
            (tool_call_id, investigation_id),
        )
        conn.execute(
            "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,observed_at,executed_at,query,completeness,value,warnings,sensitive_processed) "
            "VALUES (%s,%s,%s,'prometheus','api',now(),now(),'up','complete',%s,'[]',true)",
            (evidence_id, investigation_id, tool_call_id, json.dumps({"data": {"result": [{"value": [1700000000, "1"]}]}})),
        )
    app.env["FAULTLENS_MODEL_ALLOW_EGRESS"] = "false"
    app.processes[0].terminate()
    app.processes[0].wait(timeout=10)
    app.spawn("api-egress-disabled", ["-m", "uvicorn", "faultlens.api:create_app", "--factory", "--host", "127.0.0.1", "--port", str(app.port), "--no-access-log"])
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            if app.client.get("/api/conversations").status_code == 200:
                break
        except httpx.TransportError:
            pass
        time.sleep(0.05)
    else:
        pytest.fail("egress-disabled API restart timed out " + app.log_text())
    assert app.client.post("/api/investigations", json={"question": "不应发起模型调用", "submission_id": str(uuid4())}).status_code == 403
    path = f"/api/investigations/{investigation_id}/evidence/{evidence_id}"
    assert app.client.get(path).status_code == 200
    assert app.client.get(path).json()["value"]["data"]["result"] == [{"value": [1700000000, "1"]}]
    assert httpx.get(app.origin + path).status_code == 401
    assert app.calls == []


def test_cancel_during_investigation_model_call_blocks_new_observation(app: Harness) -> None:
    fixture = PrometheusFixture()
    model_started = threading.Event()
    release_model = threading.Event()
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            lambda body: (model_started.set(), release_model.wait(5), {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-after-cancel", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]})[-1],
        ]
        app.start()
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="Prometheus")
        app.worker()
        assert model_started.wait(10)
        cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
        assert cancelled.status_code == 202
        release_model.set()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"cancelled", "failed", "completed_inconclusive"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "cancelled", detail
        assert len(app.calls) == 1
        assert app.reply_overflow is False
        assert fixture.calls == []
    finally:
        release_model.set()
        fixture.close()


def test_report_correction_cannot_start_new_prometheus_observation(app: Harness) -> None:
    fixture = PrometheusFixture()
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-repair", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "invalid-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                    "coverage": "Prometheus", "certainty": "conclusive", "conclusion": "证据足够", "evidence": [str(uuid4())],
                    "alternatives": ["其他原因"], "gaps": ["缺少更多时间范围"], "recommendations": ["继续观察"], "risks": ["快照有限"], "recovery_status": "未验证",
                })},
            }]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-during-repair", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "rate(http_requests_total[5m])", "mode": "instant"})},
            }]}}]},
        ]
        app.start(worker=True)
        response = app.client.post("/api/investigations", json={"question": "服务为什么变慢？", "submission_id": str(uuid4())})
        assert response.status_code == 202
        investigation_id = response.json()["id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"failed", "completed_inconclusive", "completed_conclusive"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "failed", detail
        assert len(fixture.calls) == 1
        # Admission rejects the fresh observation outside the narrowed repair ToolSet.
        assert detail["failure_code"] == "unsupported_investigation_tool"
        assert len(detail["tool_calls"]) == 1
        assert len(app.calls) == 3 and not app.reply_overflow
    finally:
        fixture.close()



@pytest.mark.parametrize("rollback_response", [False, True])
def test_supplement_waits_for_entire_multi_tool_batch_and_saved_next_response(app: Harness, rollback_response: bool) -> None:
    fixture = PrometheusFixture()
    second_tool = threading.Event()
    release_tools = threading.Event()
    next_request = threading.Event()
    release_response = threading.Event()
    included_tool = threading.Event()
    release_included_tool = threading.Event()
    def observation(path: str) -> None:
        if len(fixture.calls) == 3:
            included_tool.set()
            release_included_tool.wait(8)
        if len(fixture.calls) == 2:
            second_tool.set()
            release_tools.wait(8)
    def call(identity: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return {"id": identity, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
    def response(calls: list[dict[str, Any]]) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": calls}}]}
    report = {"coverage": "两项查询及用户背景", "certainty": "inconclusive", "conclusion": "信息不足", "evidence": [], "alternatives": ["其他原因"], "gaps": ["缺少日志"], "recommendations": ["继续取证"], "risks": ["不证明根因"], "recovery_status": "未验证"}
    try:
        fixture.on_request = observation
        app.env.update(FAULTLENS_PROMETHEUS_URL=fixture.url, FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768", FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS="10", FAULTLENS_MODEL_TIMEOUT_SECONDS="10")
        app.replies = [
            response([call("batch-one", "prometheus_query", {"query": "up", "mode": "instant"}), call("batch-two", "prometheus_query", {"query": "up + 1", "mode": "instant"})]),
            lambda body: (next_request.set(), release_response.wait(8), response([call("batch-including-response", "prometheus_query", {"query": "up + 2", "mode": "instant"})]))[-1],
            response([call("batch-report", "submit_report", report)]),
        ]
        app.start()
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务慢", scope="指标")
        app.worker()
        assert second_tool.wait(8), app.log_text()
        assert app.send(conversation, "第二个工具运行时补充").status_code == 202
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        assert len(app.calls) == 1
        release_tools.set()
        assert next_request.wait(8), app.log_text()
        request_messages = app.calls[1]["body"]["messages"]
        assert [item["tool_call_id"] for item in request_messages if item["role"] == "tool"] == [LEGACY_CALL_ID, "batch-one", "batch-two"]
        assert request_messages[-1]["content"] == "第二个工具运行时补充"
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        assert app.send(conversation, "请求冻结后再次补充").status_code == 409
        if rollback_response:
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("CREATE FUNCTION reject_response_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.pending_tool_call->'tool_calls'->0->>'id'='batch-including-response' THEN RAISE EXCEPTION 'fixture response rollback'; END IF; RETURN NEW; END $$")
                conn.execute("CREATE CONSTRAINT TRIGGER reject_response_commit AFTER UPDATE ON investigations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_response_commit()")
        release_response.set()
        if not rollback_response:
            assert included_tool.wait(8), app.log_text()
            assert app.history(conversation)["supplements"][0]["status"] == "included"
            assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "running"
            release_included_tool.set()
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            threading.Event().wait(0.05)
        assert detail["status"] == ("failed" if rollback_response else "completed_inconclusive"), detail
        receipt = app.history(conversation)["supplements"][0]
        assert receipt["status"] == ("not_included" if rollback_response else "included")
        if rollback_response:
            assert receipt["status_reason"] == "investigation_execution_failed"
            assert receipt["inclusion_model_round"] is None
        assert len(fixture.calls) == (2 if rollback_response else 3)
        assert len(app.calls) == (2 if rollback_response else 3) and not app.reply_overflow
    finally:
        release_tools.set()
        release_response.set()
        release_included_tool.set()
        fixture.close()


def test_supplement_sent_during_model_request_is_included_after_tool_batch(app: Harness) -> None:
    fixture = PrometheusFixture()
    request_started = threading.Event()
    release_request = threading.Event()
    tokenizer = "D:/Repo/FaultLens/.local/deepseek-v41"
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_TEST_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            lambda body: (request_started.set(), release_request.wait(5), {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-supplement", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]})[-1],
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "report-supplement", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                    "coverage": "Prometheus 即时查询及用户补充", "certainty": "inconclusive", "conclusion": "现有证据不足以确定原因", "evidence": [],
                    "alternatives": ["仍有其他原因"], "gaps": ["缺少时间范围"], "recommendations": ["补充区间查询"],
                    "risks": ["快照有限"], "recovery_status": "未验证",
                })},
            }]}}]},
        ]
        app.start()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("CREATE FUNCTION delay_report_delivery() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$")
            conn.execute("CREATE TRIGGER delay_report_delivery BEFORE INSERT ON investigation_reports FOR EACH ROW EXECUTE FUNCTION delay_report_delivery()")
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="Prometheus")
        app.worker()
        assert request_started.wait(10)
        first_investigation_request = app.calls[0]["body"]
        assert all(message.get("content") != "请注意 14:00 开始出现超时" for message in first_investigation_request["messages"])
        supplement = app.send(conversation, "请注意 14:00 开始出现超时")
        assert supplement.status_code == 202, supplement.text
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        release_request.set()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            receipt = app.history(conversation)["supplements"][0]
            if detail["status"] == "running" and receipt["status"] == "included":
                break
            time.sleep(0.05)
        assert detail["status"] == "running", detail
        assert receipt["status"] == "included"
        assert receipt["inclusion_model_round"] == 2
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
        second_investigation_request = app.calls[1]["body"]
        assert any(message.get("content") == "请注意 14:00 开始出现超时" for message in second_investigation_request["messages"])
        pending_history = app.history(conversation)
        assert pending_history["supplements"][0]["status"] == "included"
        assert pending_history["supplements"][0]["inclusion_model_round"] == 2
        assert pending_history["supplements"][0]["status_reason"] is None
        assert all(message.get("content") != "请注意 14:00 开始出现超时" for message in first_investigation_request["messages"])
        assert app.env["FAULTLENS_TEST_TOKENIZER_PATH"] == tokenizer
        assert len(app.calls) == 2 and not app.reply_overflow
        assert len(fixture.calls) == 1
    finally:
        release_request.set()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("DROP TRIGGER IF EXISTS delay_report_delivery ON investigation_reports")
            conn.execute("DROP FUNCTION IF EXISTS delay_report_delivery()")
        fixture.close()


def test_supplement_arriving_during_report_response_is_processed_before_completion(app: Harness) -> None:
    fixture = PrometheusFixture()
    report_started = threading.Event()
    release_report = threading.Event()
    tokenizer = "D:/Repo/FaultLens/.local/deepseek-v41"
    first_report = {"coverage": "Prometheus 查询及当前补充", "certainty": "inconclusive", "conclusion": "未纳入的草稿结论", "evidence": [], "alternatives": ["其他原因"], "gaps": ["缺少时间范围"], "recommendations": ["继续观察"], "risks": ["当前信息不足"], "recovery_status": "未验证"}
    final_report = {**first_report, "conclusion": "依据补充后的结论"}
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_TEST_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "query-race", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})}}]}}]},
            lambda body: (report_started.set(), release_report.wait(5), {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "report-before-late-supplement", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(first_report)}}]}}]})[-1],
            lambda body: {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "report-after-late-supplement", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(final_report)}}]}}]},
        ]
        app.start()
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="Prometheus")
        app.worker()
        assert report_started.wait(10)
        supplement = app.send(conversation, "请注意 14:00 开始出现超时")
        assert supplement.status_code == 202, supplement.text
        release_report.set()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
        assert detail["report"]["conclusion"] == final_report["conclusion"]
        followup_request = app.calls[-1]["body"]
        assert any(message.get("content") == "请注意 14:00 开始出现超时" for message in followup_request["messages"])
        assert len(fixture.calls) == 1
        receipt = app.history(conversation)["supplements"][0]
        assert receipt["status"] == "included"
        assert receipt["inclusion_model_round"] == 3
        app.replies = [{"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "这条输入属于普通会话处理"}}]}]
        late_message = app.send(conversation, "报告完成后继续讨论另一问题")
        assert late_message.status_code == 202
        completed_history = app.history(conversation, "succeeded")
        assert len(completed_history["supplements"]) == 1
        assert completed_history["messages"][-2]["content"] == "报告完成后继续讨论另一问题"
        assert completed_history["messages"][-2]["investigation_id"] is None
        assert len(app.calls) == 4 and not app.reply_overflow
    finally:
        release_report.set()
        fixture.close()


@pytest.mark.parametrize("cancel_pending", [False, True])
def test_supplement_without_saved_model_response_is_marked_not_included(app: Harness, cancel_pending: bool) -> None:
    request_started = threading.Event()
    release_request = threading.Event()
    tokenizer = "D:/Repo/FaultLens/.local/deepseek-v41"
    try:
        app.env["FAULTLENS_TEST_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_TOKENIZER_PATH"] = tokenizer
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            lambda body: (request_started.set(), release_request.wait(5), {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "不完整的回答不能构成纳入回执"}}]})[-1],
            {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "修正仍未提交报告"}}]},
        ]
        app.start()
        conversation = app.create()
        investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="无观测材料")
        app.worker()
        assert request_started.wait(10)
        assert app.send(conversation, "补充仍在运行，但模型响应将不完整").status_code == 202
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        if cancel_pending:
            assert app.client.post(f"/api/investigations/{investigation_id}/cancel").status_code == 202
        release_request.set()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"failed", "cancelled", "completed_inconclusive", "completed_conclusive"}:
                break
            time.sleep(0.05)
        assert detail["status"] == ("cancelled" if cancel_pending else "failed"), detail
        receipt = app.history(conversation)["supplements"][0]
        assert receipt["status"] == "not_included"
        assert receipt["status_reason"] == ("investigation_cancelled" if cancel_pending else "missing_agent_report")
        assert receipt["inclusion_model_round"] is None
        assert len(app.calls) == (1 if cancel_pending else 2) and not app.reply_overflow
    finally:
        release_request.set()


def test_completion_commits_before_late_message_and_keeps_it_in_ordinary_conversation(app: Harness) -> None:
    report = {"coverage": "无现场观测", "certainty": "inconclusive", "conclusion": "现有信息不足", "evidence": [], "alternatives": ["其他原因"], "gaps": ["缺少现场观测"], "recommendations": ["补充指标"], "risks": ["不能确认根因"], "recovery_status": "未验证"}
    report_call = {"id": "complete-first-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    ordinary_call = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "已在调查结束后作为普通消息处理"}}]}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [report_call]}}]},
        ordinary_call,
    ]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start()
    conversation = app.create()
    investigation_id = seed_legacy_queued_handoff(app, conversation, "服务为什么变慢？", scope="没有观测材料")
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as gate, ThreadPoolExecutor(max_workers=1) as executor:
        lock_key = uuid4().int % (1 << 63)
        gate.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        # Pause the actual report INSERT, not the Worker's brief claim lock.
        gate.execute("""CREATE FUNCTION delay_report_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(TG_ARGV[0]::bigint); RETURN NEW; END $$""")
        gate.execute(psycopg.sql.SQL(
            "CREATE TRIGGER delay_report_commit BEFORE INSERT ON investigation_reports "
            "FOR EACH ROW EXECUTE FUNCTION delay_report_commit({})"
        ).format(psycopg.sql.Literal(str(lock_key))))
        gate_pid = gate.info.backend_pid
        try:
            app.worker()
            deadline = time.monotonic() + 8
            while True:
                report_writer = gate.execute(
                    "SELECT pid FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid)) "
                    "AND query LIKE 'INSERT INTO investigation_reports%%'", (gate_pid,),
                ).fetchone()
                if report_writer is not None:
                    break
                assert time.monotonic() < deadline, app.log_text()
                threading.Event().wait(0.02)
            with pytest.raises(psycopg.errors.LockNotAvailable), psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("SELECT id FROM investigations WHERE id=%s FOR UPDATE NOWAIT", (investigation_id,))
            late_submission = executor.submit(app.send, conversation, "调查结束后仍要讨论一个新问题")
            deadline = time.monotonic() + 3
            while not gate.execute(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid)) "
                "AND query LIKE 'SELECT i.id,i.status,i.waiting_question%%')", (report_writer[0],),
            ).fetchone()[0]:
                assert not late_submission.done() and time.monotonic() < deadline, app.log_text()
                threading.Event().wait(0.02)
        finally:
            gate.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        response = late_submission.result(timeout=10)
    assert response.status_code == 202, response.text
    assert response.json()["status"] == "queued"
    completed = app.history(conversation, "succeeded")
    assert completed["turns"][-1]["id"] == response.json()["id"]
    assert completed["turns"][-1]["status"] == "succeeded"
    assert completed["supplements"] == []
    late_message = next(message for message in completed["messages"] if message["content"] == "调查结束后仍要讨论一个新问题")
    assert late_message["investigation_id"] is None
    assert app.independent_detail(investigation_id)["report"] == report
    assert len(app.calls) == 2 and not app.reply_overflow


def test_large_series_discovery_cards_and_explicit_pages_preserve_durable_evidence(app: Harness) -> None:
    """218 KiB discovery is carded only in model requests, then explicitly paged."""
    from faultlens.tokens import load_tokenizer

    tokenizer = app.env["FAULTLENS_TOKENIZER_PATH"]
    counter = load_tokenizer(tokenizer)
    fixture = PrometheusFixture()
    series = [
        {"__name__": "http_requests_total", "job": "api", "instance": f"node-{index:04d}:8080", "route": f"/synthetic/{index:04d}", "description": "synthetic-series-" * 6}
        for index in range(800)
    ]
    payload = {"status": "success", "data": series, "warnings": [], "infos": []}
    padding = 218 * 1024 - len(json.dumps(payload).encode())
    assert padding > 0
    series[-1]["description"] += "x" * padding
    assert len(json.dumps(payload).encode()) == 218 * 1024
    observed: dict[str, Any] = {}

    def reply(call_id: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": call_id, "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)},
            }],
        }}]}

    def read_card(body: dict[str, Any]) -> dict[str, Any]:
        card = json.loads(body["messages"][-1]["content"])
        assert card["kind"] == "evidence_reference"
        assert card["read_tool"] == "prometheus_read_evidence"
        assert card["requires_explicit_read"] is True
        assert len(card["evidence_ids"]) == 1
        assert "data" not in card
        observed["evidence_id"] = card["evidence_ids"][0]
        return reply("read-series-first", card["read_tool"], {
            "evidence_id": observed["evidence_id"], "limit": 1200,
        })

    def continue_page(body: dict[str, Any]) -> dict[str, Any]:
        result = json.loads(body["messages"][-1]["content"])
        assert result["status"] == "success" and result["requeried"] is False
        assert result["evidence_ids"] == [observed["evidence_id"]]
        page = result["data"]
        assert page["format"] == "json_records" and page["records"]
        assert page["cursor"] == 0 and page["view_partial"] is True
        assert isinstance(result["next_cursor"], str) and result["next_cursor"].startswith("v1.")
        assert result["next_cursor"] == page["next_cursor"]
        observed["first"] = result
        return reply("read-series-next", "prometheus_read_evidence", {
            "evidence_id": observed["evidence_id"], "cursor": result["next_cursor"], "limit": 1200,
        })

    def submit_partial_report(body: dict[str, Any]) -> dict[str, Any]:
        result = json.loads(body["messages"][-1]["content"])
        assert result["status"] == "success" and result["requeried"] is False
        assert result["evidence_ids"] == [observed["evidence_id"]]
        page = result["data"]
        assert page["format"] == "json_records" and page["records"]
        assert page["cursor"] == observed["first"]["next_cursor"]
        assert page["view_partial"] is True and page["has_more"] is True
        assert result["next_cursor"] == page["next_cursor"] != page["cursor"]
        first_paths = {record["path"] for record in observed["first"]["data"]["records"]}
        assert first_paths.isdisjoint(record["path"] for record in page["records"])
        observed["second"] = result
        observed["report"] = {
            "coverage": "Series discovery; only two explicit evidence pages read (partial coverage).",
            "certainty": "inconclusive", "conclusion": "Partial discovery evidence cannot establish a root cause.",
            "evidence": [observed["evidence_id"]], "alternatives": ["Other services or routes may be involved."],
            "gaps": ["Unread series remain after next_cursor; evidence has not been fully read."],
            "recommendations": ["Continue reading the saved snapshot before content-dependent conclusions."],
            "risks": ["Partial evidence coverage is not proof of absence."], "recovery_status": "Not verified",
        }
        return reply("report-partial-series", "submit_report", observed["report"])

    try:
        fixture.payload = payload
        app.env.update({
            "FAULTLENS_PROMETHEUS_URL": fixture.url,
            "FAULTLENS_TEST_TOKENIZER_PATH": tokenizer,
            "FAULTLENS_TOKENIZER_PATH": tokenizer,
            # Keep both explicit pages below the compaction threshold; this
            # fixture scripts evidence paging, not a summary round.
            "FAULTLENS_MAX_INPUT_TOKENS": "9216",
            "FAULTLENS_MAX_OUTPUT_TOKENS": "128",
            "FAULTLENS_MODEL_CONTEXT_TOKENS": "9344",
            "FAULTLENS_TOKEN_RESERVE": "32",
            "FAULTLENS_MAX_CONTEXT_BYTES": "1048576",
            "FAULTLENS_MAX_RESPONSE_BYTES": "32768",
            "FAULTLENS_MODEL_TIMEOUT_SECONDS": "30",
        })
        app.replies = [
            reply("discover-large-series", "prometheus_discover", {"operation": "series", "match": ['{job="api"}']}),
            read_card, continue_page, submit_partial_report,
        ]
        app.start(worker=True)
        created = app.client.post("/api/investigations", json={
            "question": "Investigate API errors using saved series evidence.", "submission_id": str(uuid4()),
        })
        assert created.status_code == 202, created.text
        identifier = created.json()["id"]
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{identifier}").json()
            if detail["status"] in {"completed_inconclusive", "completed_conclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\n" + app.log_text()
        assert detail["report"]["certainty"] == "inconclusive"
        for key, value in observed["report"].items():
            assert detail["report"][key] == value
        assert len(app.calls) == 4 and not app.reply_overflow
        assert app.replies == []
        for call in app.calls:
            request = call["body"]
            assert request["tools"] and request["messages"]
            estimated = counter.estimate(request)
            assert estimated + int(app.env["FAULTLENS_TOKEN_RESERVE"]) <= int(app.env["FAULTLENS_MAX_INPUT_TOKENS"])
            assert estimated + request["max_tokens"] + int(app.env["FAULTLENS_TOKEN_RESERVE"]) <= int(app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"])
        assert len(fixture.calls) == 1 and fixture.calls[0].startswith("/api/v1/series?")
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            evidence_rows = conn.execute(
                "SELECT id,value FROM investigation_evidence WHERE investigation_id=%s", (identifier,),
            ).fetchall()
            tool_rows = conn.execute(
                "SELECT call_id,tool_name,arguments,result FROM investigation_tool_calls WHERE investigation_id=%s ORDER BY model_round", (identifier,),
            ).fetchall()
            context = conn.execute("SELECT model_context FROM investigations WHERE id=%s", (identifier,)).fetchone()[0]
        assert len(evidence_rows) == 1
        assert str(evidence_rows[0][0]) == observed["evidence_id"]
        assert evidence_rows[0][1]["data"] == series
        assert [row[1] for row in tool_rows] == ["prometheus_discover", "prometheus_read_evidence", "prometheus_read_evidence"]
        discovery_result = tool_rows[0][3]
        assert discovery_result["data"] == evidence_rows[0][1]
        assert discovery_result["data"]["data"] == series
        assert discovery_result["evidence_ids"] == [observed["evidence_id"]]
        assert tool_rows[1][3] == observed["first"]
        assert tool_rows[2][3] == observed["second"]
        assert "cursor" not in tool_rows[1][2]
        assert tool_rows[2][2]["cursor"] == observed["first"]["next_cursor"]
        durable_results = {message["tool_call_id"]: json.loads(message["content"]) for message in context if message.get("role") == "tool"}
        for call_id, _, _, result in tool_rows:
            assert durable_results[call_id] == result
            assert durable_results[call_id].get("kind") != "evidence_reference"
        snapshot = app.client.get(f"/api/investigations/{identifier}/evidence/{observed['evidence_id']}")
        assert snapshot.status_code == 200
        assert snapshot.json()["value"] == evidence_rows[0][1]
        assert len(fixture.calls) == 1
    finally:
        fixture.close()


def test_report_can_reference_returned_evidence_id_without_requery(app: Harness) -> None:
    fixture = PrometheusFixture()
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-evidence", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]},
            lambda body: {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "read-evidence", "type": "function", "function": {"name": "prometheus_read_evidence", "arguments": json.dumps({"evidence_id": json.loads(body["messages"][-1]["content"])["evidence_ids"][0]})},
            }]}}]},
            lambda body: {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "report-evidence", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                    "coverage": "Prometheus 即时查询", "certainty": "conclusive", "conclusion": "快照支持当前判断", "evidence": [json.loads(body["messages"][-1]["content"])["evidence_ids"][0]],
                    "alternatives": ["其他原因"], "gaps": ["缺少区间趋势"], "recommendations": ["继续观察"], "risks": ["快照有限"], "recovery_status": "未验证",
                })},
            }]}}]},
        ]
        app.start(worker=True)
        response = app.client.post("/api/investigations", json={"question": "服务为什么变慢？", "submission_id": str(uuid4())})
        assert response.status_code == 202
        investigation_id = response.json()["id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"failed", "completed_inconclusive", "completed_conclusive"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_conclusive", detail
        assert detail["report"]["evidence"] == [detail["evidence"][0]["id"]]
        # Mechanical snapshot paging remains durable but is not a user-facing step.
        assert [call["model_round"] for call in detail["tool_calls"]] == [1]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT model_round,call_id FROM investigation_tool_calls WHERE investigation_id=%s ORDER BY model_round",
                (investigation_id,),
            ).fetchall() == [(1, "query-evidence"), (2, "read-evidence")]
        assert len(fixture.calls) == 1
    finally:
        fixture.close()


@pytest.mark.parametrize("winner", ["cancel", "complete"])
def test_investigation_complete_vs_cancel_ordering_uses_one_business_gate(app: Harness, winner: str) -> None:
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "15"
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "信息不足", "evidence": [], "alternatives": ["其他原因"], "gaps": ["缺少现场观测"], "recommendations": ["继续观察"], "risks": ["证据有限"], "recovery_status": "未验证"}
    model_started, release_model = threading.Event(), threading.Event()
    app.replies = [lambda body: (model_started.set(), release_model.wait(10), {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "complete-vs-cancel", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}]}}]})[-1]]
    app.start(worker=True)
    app.wait_for_worker_startup(timeout=30)
    created = app.client.post("/api/investigations", json={"question": "服务为何变慢？", "submission_id": str(uuid4())})
    assert created.status_code == 202
    investigation_id = created.json()["id"]
    assert model_started.wait(10), app.log_text()
    if winner == "cancel":
        cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
        assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling"
        release_model.set()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] == "cancelled": break
            time.sleep(0.05)
        assert detail["status"] == "cancelled" and detail["report_id"] is None and detail["report"] is None
        return
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as gate:
        gate.execute("SELECT pg_advisory_lock(28002)")
        gate.execute("CREATE FUNCTION pause_report_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(28002); RETURN NEW; END $$")
        gate.execute("CREATE TRIGGER pause_report_insert AFTER INSERT ON investigation_reports FOR EACH ROW EXECUTE FUNCTION pause_report_insert()")
        release_model.set()
        deadline = time.monotonic() + 10
        with ThreadPoolExecutor(max_workers=1) as executor:
            try:
                report_writers = []
                while time.monotonic() < deadline:
                    report_writers = gate.execute(
                        "SELECT pid FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid)) "
                        "AND wait_event='advisory' AND query LIKE 'INSERT INTO investigation_reports%%'",
                        (gate.info.backend_pid,),
                    ).fetchall()
                    if report_writers:
                        break
                    time.sleep(0.02)
                (report_pid,), = report_writers
                cancelling = executor.submit(app.client.post, f"/api/investigations/{investigation_id}/cancel")
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    blocked, = gate.execute(
                        "SELECT count(*) FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid))",
                        (report_pid,),
                    ).fetchone()
                    if blocked:
                        break
                    time.sleep(0.02)
                assert blocked == 1 and not cancelling.done()
            finally:
                gate.execute("SELECT pg_advisory_unlock(28002)")
            response = cancelling.result(timeout=10)
        gate.execute("DROP TRIGGER pause_report_insert ON investigation_reports")
        gate.execute("DROP FUNCTION pause_report_insert()")
    assert response.status_code == 202 and response.json()["status"] == "completed_inconclusive"
    detail = app.client.get(f"/api/investigations/{investigation_id}").json()
    assert detail["status"] == "completed_inconclusive" and detail["report_id"] is not None
    assert detail["report"]["conclusion"] == "信息不足"
