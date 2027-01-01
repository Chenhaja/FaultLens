from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from legacy_handoff_fixture import LegacyEvidence, seed_legacy_completed_investigation
from test_conversation_http import Harness, app
from test_realtime_http import read_changes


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


def test_parallel_tool_progress_is_readable_before_the_batch_finishes(app: Harness) -> None:
    upstream = PrometheusFixture()
    slow_entered = threading.Event()
    release_slow = threading.Event()

    def hold_slow(path: str) -> None:
        if "query=slow_metric" in path:
            slow_entered.set()
            release_slow.wait(12)

    upstream.on_request = hold_slow
    try:
        configure_conversation_metric(app, upstream)
        app.env.update(FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS="25", FAULTLENS_CONVERSATION_CONCURRENCY="2",
                       FAULTLENS_MODEL_THINKING="enabled")
        model_reply = conversation_metric_reply(query="slow_metric", call_id="slow-wire-id")
        message = model_reply["choices"][0]["message"]
        message["reasoning_content"] = "internal model reasoning marker"
        message["tool_calls"].extend(conversation_metric_reply(query="fast_metric")["choices"][0]["message"]["tool_calls"])
        app.replies = [model_reply, app.reply]
        app.start()
        conversation = app.create()
        accepted = app.send(conversation, "并行查询两个指标")
        assert accepted.status_code == 202
        turn_id = accepted.json()["id"]
        queued = app.history(conversation)
        app.worker()
        assert slow_entered.wait(12), app.log_text()

        # A disconnected client catches up using the same conversation cursor.
        changes = read_changes(app, conversation, queued["cursor"], 4)
        progress_changes = [frame["data"] for frame in changes if frame["data"]["kind"] == "tool_progress.updated"]
        assert len(progress_changes) == 3
        assert all(frame["entity_id"] == turn_id for frame in progress_changes)
        refreshed = app.history(conversation)
        turn, = refreshed["turns"]
        assert turn["status"] == "running"
        slow, fast = turn["tool_progress"]
        assert slow["status"] == "running" and fast["status"] == "completed"
        assert slow["display_name"] == fast["display_name"] == "Prometheus 查询"
        assert slow["input_preview"] == fast["input_preview"] == {"mode": "instant"}
        assert len(app.calls) == 1
        observable = json.dumps([changes, refreshed])
        assert all(private not in observable for private in (
            "slow_metric", "fast_metric", "slow-wire-id", "internal model reasoning marker",
        ))

        release_slow.set()
        resumed, = read_changes(app, conversation, refreshed["cursor"], 1)
        assert resumed["data"]["kind"] == "tool_progress.updated"
        assert resumed["data"]["entity_id"] == turn_id
        final, = app.history(conversation, "handed_off")["turns"]
        assert final["tool_progress"] == [{**slow, "status": "completed"}, fast]
        assert len(upstream.calls) == len(app.calls) == 2
    finally:
        release_slow.set()
        upstream.close()


@pytest.mark.parametrize("write_failure", [None, "wal", "start", "terminal", "notification", "progress"],
                         ids=["durable", "wal-unavailable", "start-unavailable", "terminal-unavailable",
                              "notification-unavailable", "progress-unavailable"])
def test_conversation_delivers_configured_metric_in_the_submitted_turn(app: Harness, write_failure: str | None) -> None:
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
            if write_failure is not None:
                table, when = {
                    "wal": ("tool_calls", ""), "progress": ("tool_progress", ""),
                    "start": ("tool_progress", "WHEN (NEW.status='running')"),
                    "terminal": ("tool_progress", "WHEN (NEW.status='completed')"),
                    "notification": ("durable_changes", "WHEN (NEW.kind='tool_progress.updated')"),
                }[write_failure]
                conn.execute("""
                    CREATE FUNCTION reject_tool_metadata() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'fixture metadata unavailable'; END $$
                """)
                conn.execute(f"""
                    CREATE TRIGGER reject_tool_metadata BEFORE INSERT ON {table}
                    FOR EACH ROW {when} EXECUTE FUNCTION reject_tool_metadata()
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
        assert len(calls) == (0 if write_failure in {"progress", "notification"} else 2)
        terminal = "unknown" if write_failure == "terminal" else "completed"
        assert turn["tool_progress"] == ([] if not calls else [
            {"id": calls[0]["id"], "display_name": "prometheus query", "status": "not_executed", "input_preview": {}},
            {"id": calls[1]["id"], "display_name": "Prometheus 查询", "status": terminal, "input_preview": {"mode": "instant"}},
        ])
        for index, (call, status) in enumerate(zip(calls, ("failed", terminal))):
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
                "SELECT assistant_step_seq,call_index,tool_name FROM tool_calls "
                "WHERE conversation_id=%s AND turn_id=%s ORDER BY call_index", (conversation, turn["id"]),
            ).fetchall()
            assert records == ([] if write_failure == "wal" else [(0, 1, "prometheus_query")])
            if write_failure is not None:
                event = "tool_intent_persistence_failed" if write_failure == "wal" else "tool_progress_persistence_failed"
                assert app.log_text().count(f'"event": "{event}"') == (3 if write_failure in {"progress", "notification"} else 1)
        # Repeated public history/detail reads must not run a query or a model.
        assert app.history(conversation) == history
        assert app.client.get(f"/api/investigations/{turn['investigation_id']}").json() == detail.json()
        assert upstream.calls == ["/api/v1/query?query=up"] and len(app.calls) == 2
    finally:
        upstream.close()


@pytest.mark.parametrize("case,pattern", [
    ("override", "^Prometheus 查询$"),
    ("rejected_fallback", "^prometheus query$"),
    ("historical_fallback", "^prometheus query$"),
])
def test_tool_label_obeys_sensitive_policy_after_rendering(app: Harness, case: str, pattern: str) -> None:
    upstream = PrometheusFixture()
    try:
        configure_conversation_metric(app, upstream)
        app.env["FAULTLENS_SENSITIVE_PATTERNS"] = json.dumps([pattern])
        query = "invalid;query" if case == "rejected_fallback" else "up"
        app.replies = [conversation_metric_reply(query), {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "读取流程已结束。",
        }}]}]
        app.start(worker=True)
        conversation = app.create()
        assert app.send(conversation, "读取指标").status_code == 202
        history = app.history(conversation, "handed_off")
        if case == "historical_fallback":
            # Reproduce a 053 display row that predates optional label metadata.
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("UPDATE tool_progress SET display_name=NULL,input_preview='{}' WHERE turn_id=%s",
                             (history["turns"][0]["id"],))
            history = app.history(conversation)
        call, = history["turns"][0]["tool_progress"]
        assert call["display_name"] == "工具调用"
        assert call["status"] == ("not_executed" if case == "rejected_fallback" else "completed")
        assert upstream.calls == ([] if case == "rejected_fallback" else ["/api/v1/query?query=up"])
        assert len(app.calls) == 2 and not app.reply_overflow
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


@pytest.mark.parametrize("changed", ["attempt_id", "worker_run_id"])
def test_admitted_tool_cannot_publish_terminal_progress_for_stale_claim(app: Harness, changed: str) -> None:
    upstream = PrometheusFixture()
    admitted, release = threading.Event(), threading.Event()

    def hold_result(_path: str) -> None:
        admitted.set()
        release.wait(12)

    upstream.on_request = hold_result
    try:
        configure_conversation_metric(app, upstream)
        app.env["FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS"] = "20"
        app.replies = [conversation_metric_reply()]
        app.start(worker=True)
        conversation = app.create()
        accepted = app.send(conversation, "读取服务指标。")
        assert accepted.status_code == 202
        turn_id = accepted.json()["id"]
        assert admitted.wait(12), app.log_text()
        running, = app.history(conversation)["turns"]
        call, = running["tool_progress"]
        assert call["status"] == "running"
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            new_id = uuid4()
            if changed == "worker_run_id":
                conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now()")
                conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (new_id,))
            conn.execute(psycopg.sql.SQL("UPDATE turns SET {}=%s WHERE id=%s").format(psycopg.sql.Identifier(changed)),
                         (new_id, turn_id))
        fenced = app.history(conversation)
        release.set()
        # Wait for the worker to acknowledge the job; then there must be no new
        # conversation event, reply, or state from the stale admitted call.
        deadline = time.monotonic() + 12
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as conn:
            while conn.execute("SELECT status FROM procrastinate_jobs").fetchone()[0] == "doing":
                assert time.monotonic() < deadline, app.log_text()
                time.sleep(0.025)
        assert app.history(conversation) == fenced
        assert fenced["turns"][0]["tool_progress"] == ([] if changed == "attempt_id" else [call])
        assert len(app.calls) == 1 and upstream.calls == ["/api/v1/query?query=up"]
    finally:
        release.set()
        upstream.close()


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
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT id FROM turn_evidence WHERE turn_id=%s", (turn_id,)).fetchall() == []
            assert conn.execute("SELECT call_index FROM tool_calls WHERE turn_id=%s", (turn_id,)).fetchall() == []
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


def _historical_report(conclusion: str, *, coverage: str = "Prometheus 即时查询") -> dict[str, Any]:
    return {
        "coverage": coverage, "certainty": "inconclusive", "conclusion": conclusion,
        "alternatives": ["其他原因未知"], "gaps": ["缺少现场观测"], "recommendations": ["补充指标与日志"],
        "risks": ["不构成根因确认"], "recovery_status": "未验证",
    }


def _historical_metric() -> LegacyEvidence:
    return LegacyEvidence(
        tool_name="prometheus_query", source="prometheus", target="query", query='up{job="api"}',
        value={"status": "success", "data": {"resultType": "vector", "result": [
            {"metric": {"job": "api", "representative_label": "x" * 1024}, "value": [1700000000, "1"]},
        ]}},
    )


@pytest.mark.parametrize("retirement", ["expired", "capacity"])
def test_historical_evidence_retention_preserves_report_and_reference(app: Harness, retirement: str) -> None:
    upstream = PrometheusFixture()
    try:
        app.env.update(FAULTLENS_PROMETHEUS_URL=upstream.url, FAULTLENS_EVIDENCE_RETENTION_SECONDS="3600",
                       FAULTLENS_EVIDENCE_RETENTION_MAX_BYTES="2048")
        app.start()
        capabilities = app.client.get("/api/prometheus")
        assert capabilities.status_code == 200 and capabilities.json()["configured"] is True
        assert "password" not in capabilities.text and "token" not in capabilities.text
        observation = _historical_metric()
        identifier = seed_legacy_completed_investigation(
            app, "服务为什么变慢？", report=_historical_report("当前快照不足以确定原因"), evidence=[observation],
        )
        evidence_id = str(observation.id)
        root = f"/api/investigations/{identifier}"
        path = f"{root}/evidence/{evidence_id}"
        snapshot = app.client.get(path)
        assert snapshot.status_code == 200
        assert snapshot.json()["query"] == observation.query and snapshot.json()["value"] == observation.value
        card, = app.client.get(f"{root}/evidence").json()["evidence"]
        assert card["available"] and card["id"] == evidence_id and "value" not in card
        report = app.client.get(root).json()["report"]
        assert report["evidence"] == [evidence_id]
        assert report["conclusion"] == "当前快照不足以确定原因"
        if retirement == "expired":
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("UPDATE investigation_evidence SET executed_at=now()-interval '2 hours' WHERE id=%s",
                             (observation.id,))
        else:
            seed_legacy_completed_investigation(
                app, "容量清理用的历史调查", report=_historical_report("Other result"),
                evidence=[LegacyEvidence("prometheus_query", "prometheus", "query",
                                         {"padding": [str(uuid4()) for _ in range(100)]})],
            )
        deadline = time.monotonic() + 5
        while (expired := app.client.get(path)).status_code != 410:
            assert time.monotonic() < deadline, expired.text
            time.sleep(0.05)
        reason = "超过配置保留期限" if retirement == "expired" else "超过配置保留容量"
        assert expired.json()["detail"] == "证据已清理：" + reason
        stale, = app.client.get(f"{root}/evidence").json()["evidence"]
        assert (stale["id"], stale["available"], stale["unavailable_reason"]) == (evidence_id, False, retirement)
        assert app.client.get(root).json()["report"] == report
        assert app.client.get(f"/api/investigations/{uuid4()}/evidence/{evidence_id}").status_code == 404
        assert app.client.get(f"{root}/evidence/{uuid4()}").status_code == 404
        conversation = app.create()
        referenced = app.send(conversation, "请解释历史调查", reference_ids=[identifier])
        assert referenced.status_code == 202, referenced.text
        history = app.history(conversation)
        reference, = history["messages"][0]["references"]
        assert reference["investigation_id"] == identifier and reference["report"] == report
        assert reference["evidence"] == [{"id": evidence_id, "available": False, "unavailable_reason": retirement}]
        assert not upstream.calls and not app.calls
    finally:
        upstream.close()


@pytest.mark.parametrize("retirement", ["expired", "capacity"])
def test_historical_report_retires_independently_and_preserves_reference_identity(app: Harness, retirement: str) -> None:
    app.env.update(FAULTLENS_REPORT_RETENTION_SECONDS="5" if retirement == "expired" else "3600",
                   FAULTLENS_REPORT_RETENTION_MAX_BYTES="2048", FAULTLENS_EVIDENCE_RETENTION_SECONDS="3600")
    app.start()
    observation = _historical_metric()
    report = _historical_report("现有信息不足以确定原因")
    identifier = seed_legacy_completed_investigation(app, "服务为什么变慢？", report=report, evidence=[observation])
    path = f"/api/investigations/{identifier}"
    expected = {**report, "evidence": [str(observation.id)]}
    detail = app.client.get(path).json()
    assert detail["status"] == "completed_inconclusive" and detail["report_available"] is True
    assert detail["source_message_id"] is None and detail["report"] == expected
    report_id = detail["report_id"]
    assert app.client.get("/api/conversations").json()["conversations"] == []
    conversation = app.create()
    referenced = app.send(conversation, "解释被引用的报告", reference_ids=[identifier])
    assert referenced.status_code == 202, referenced.text
    reference, = app.history(conversation)["messages"][0]["references"]
    assert reference["report_id"] == report_id and reference["report"] == expected
    if retirement == "capacity":
        seed_legacy_completed_investigation(
            app, "增加用于容量清理的报告",
            report={**report, "coverage": " ".join(str(uuid4()) for _ in range(80))},
        )
    deadline = time.monotonic() + 8
    while (detail := app.client.get(path).json())["report_available"]:
        assert time.monotonic() < deadline, detail
        time.sleep(0.05)
    assert detail["report_id"] == report_id and detail["report"] is None
    assert detail["report_unavailable_reason"] == retirement
    reference, = app.history(conversation)["messages"][0]["references"]
    assert reference["report_id"] == report_id and reference["report"] is None
    assert reference["report_unavailable_reason"] == retirement
    assert app.client.get(f"{path}/evidence/{observation.id}").json()["value"] == observation.value
    assert app.send(app.create(), "引用已清理的报告", reference_ids=[identifier]).status_code == 422
    assert not app.calls


def test_historical_evidence_read_auth_is_independent_of_model_egress(app: Harness) -> None:
    app.env["FAULTLENS_MODEL_ALLOW_EGRESS"] = "false"
    app.start()
    observation = _historical_metric()
    identifier = seed_legacy_completed_investigation(
        app, "只读取已保存证据", report=_historical_report("Use the saved snapshot"), evidence=[observation],
    )
    assert app.client.post("/api/investigations", json={"question": "不应发起模型调用", "submission_id": str(uuid4())}).status_code == 410
    assert app.send(app.create(), "不应发起模型调用").status_code == 403
    path = f"/api/investigations/{identifier}/evidence/{observation.id}"
    assert app.client.get(path, auth=None).status_code == 401
    response = app.client.get(path)
    assert response.status_code == 200 and response.json()["value"] == observation.value
    assert not app.calls


def test_conversation_series_discovery_pages_preserve_durable_evidence(app: Harness) -> None:
    """The model gets a card and two explicit pages; storage keeps the 218 KiB discovery."""
    from faultlens.tokens import load_tokenizer

    tokenizer = app.env["FAULTLENS_TOKENIZER_PATH"]
    counter = load_tokenizer(tokenizer)
    fixture = PrometheusFixture()
    series = [
        {"__name__": "http_requests_total", "job": "api", "instance": f"node-{index:04d}:8080",
         "route": f"/synthetic/{index:04d}", "description": "synthetic-series-" * 6}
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

    def read_first_page(body: dict[str, Any]) -> dict[str, Any]:
        card = json.loads(body["messages"][-1]["content"])
        assert card["kind"] == "evidence_reference"
        assert card["read_tool"] == "prometheus_read_evidence"
        assert card["requires_explicit_read"] is True and "data" not in card
        observed["evidence_id"], = card["evidence_ids"]
        return reply("read-series-first", card["read_tool"], {
            "evidence_id": observed["evidence_id"], "limit": 800,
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
            "evidence_id": observed["evidence_id"], "cursor": result["next_cursor"], "limit": 800,
        })

    report = "Two explicit pages were read. Unread series remain; root cause is undetermined."

    def finish_after_second_page(body: dict[str, Any]) -> dict[str, Any]:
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
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]}

    try:
        fixture.payload = payload
        app.env.update({
            "FAULTLENS_PROMETHEUS_URL": fixture.url,
            "FAULTLENS_TEST_TOKENIZER_PATH": tokenizer,
            "FAULTLENS_TOKENIZER_PATH": tokenizer,
            "FAULTLENS_MAX_INPUT_TOKENS": "9216",
            "FAULTLENS_MAX_OUTPUT_TOKENS": "128",
            "FAULTLENS_MODEL_CONTEXT_TOKENS": "9344",
            "FAULTLENS_TOKEN_RESERVE": "32",
            "FAULTLENS_MAX_CONTEXT_BYTES": "1048576",
            "FAULTLENS_MAX_RESPONSE_BYTES": "32768",
            "FAULTLENS_MODEL_TIMEOUT_SECONDS": "30",
        })
        app.replies = [
            reply("discover-series", "prometheus_discover", {"operation": "series", "match": ['{job="api"}']}),
            read_first_page, continue_page, finish_after_second_page,
        ]
        app.start(worker=True)
        app.wait_for_worker_startup(timeout=30)
        conversation = app.create()
        accepted = app.send(conversation, "Investigate API errors using saved series evidence.")
        assert accepted.status_code == 202, accepted.text
        turn, = app.history(conversation, "handed_off")["turns"]
        assert turn["id"] == accepted.json()["id"] and turn["result_type"] == "report"
        identifier = turn["investigation_id"]
        detail = app.client.get(f"/api/investigations/{identifier}")
        assert detail.status_code == 200 and detail.json()["report"] == report
        card, = detail.json()["evidence"]
        assert card["id"] == observed["evidence_id"] and card["available"] and "value" not in card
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
                "SELECT id,value FROM turn_evidence WHERE conversation_id=%s AND turn_id=%s",
                (conversation, turn["id"]),
            ).fetchall()
            intents = conn.execute(
                "SELECT assistant_step_seq,call_index,tool_name FROM tool_calls "
                "WHERE conversation_id=%s AND turn_id=%s ORDER BY assistant_step_seq,call_index",
                (conversation, turn["id"]),
            ).fetchall()
            context, = conn.execute("SELECT turn_checkpoint FROM turns WHERE id=%s", (turn["id"],)).fetchone()
        assert len(evidence_rows) == 1
        assert str(evidence_rows[0][0]) == observed["evidence_id"]
        assert evidence_rows[0][1]["data"] == series
        assert intents == [(0, 0, "prometheus_discover"), (2, 0, "prometheus_read_evidence"),
                           (4, 0, "prometheus_read_evidence")]
        assert context is None
        snapshot = app.client.get(f"/api/investigations/{identifier}/evidence/{observed['evidence_id']}")
        assert snapshot.status_code == 200 and snapshot.json()["value"]["data"] == series
        assert len(fixture.calls) == 1 and len(app.calls) == 4
    finally:
        fixture.close()
