from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from typing import Any
from uuid import uuid4

from test_conversation_http import Harness, app


class PrometheusFixture:
    """测试内标准 Prometheus HTTP API 替身，不安装本地 Prometheus。"""

    def __init__(self) -> None:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                owner.calls.append(self.path)
                if self.path.startswith("/api/v1/query"):
                    payload: Any = {"status": "success", "data": {"resultType": "vector", "result": [{"metric": {"job": "api"}, "value": [1700000000, "1"]}]}, "warnings": [], "infos": []}
                else:
                    payload = {"status": "success", "data": [], "warnings": [], "infos": []}
                encoded = json.dumps(owner.payload if owner.payload is not None else payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.calls: list[str] = []
        self.payload: dict[str, Any] | None = None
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


def test_agent_prometheus_query_persists_evidence_and_history_read_does_not_requery(app: Harness) -> None:
    fixture = PrometheusFixture()
    try:
        app.env["FAULTLENS_PROMETHEUS_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "create-prom", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务为何变慢？", "scope": "Prometheus"})},
            }]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-prom", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up{job=\"api\"}", "mode": "instant"})},
            }]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "report-prom", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                    "coverage": "Prometheus 即时查询", "certainty": "inconclusive", "conclusion": "当前快照不足以确定原因", "evidence": [],
                    "alternatives": ["仍存在其他原因"], "gaps": ["缺少更长时间范围与目标映射"], "recommendations": ["补充区间查询"],
                    "risks": ["单点快照不能证明根因"], "recovery_status": "未验证",
                })},
            }]}}]},
        ]
        app.start(worker=True)
        capabilities = app.client.get("/api/prometheus")
        assert capabilities.status_code == 200
        assert capabilities.json()["configured"] is True
        assert "password" not in capabilities.text and "token" not in capabilities.text
        conversation = app.create()
        assert app.send(conversation, "服务为什么变慢？").status_code == 202
        history = app.history(conversation, "handed_off")
        investigation_id = history["turns"][0]["investigation_id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", detail
        assert any(call["function"]["name"] == "prometheus_query" for call in app.calls[1]["body"]["tools"])
        assert len(fixture.calls) == 1
        evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence")
        assert evidence.status_code == 200
        assert len(evidence.json()["evidence"]) == 1
        evidence_id = evidence.json()["evidence"][0]["id"]
        snapshot = app.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
        assert snapshot.status_code == 200
        assert snapshot.json()["query"] == 'up{job="api"}'
        assert app.client.get(f"/api/investigations/{investigation_id}/evidence/{uuid4()}").status_code == 404
        assert len(fixture.calls) == 1
    finally:
        fixture.close()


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
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "create-cancel", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务为何变慢？", "scope": "Prometheus"})},
            }]}}]},
            lambda body: (model_started.set(), release_model.wait(5), {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "query-after-cancel", "type": "function", "function": {"name": "prometheus_query", "arguments": json.dumps({"query": "up", "mode": "instant"})},
            }]}}]})[-1],
        ]
        app.start(worker=True)
        conversation = app.create()
        assert app.send(conversation, "服务为什么变慢？").status_code == 202
        handoff = app.history(conversation, "handed_off")
        investigation_id = handoff["turns"][0]["investigation_id"]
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
        assert len(app.calls) == 2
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
        assert len(detail["tool_calls"]) == 2
    finally:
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
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
                "id": "create-supplement", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务为何变慢？", "scope": "Prometheus"})},
            }]}}]},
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
        app.start(worker=True)
        conversation = app.create()
        assert app.send(conversation, "服务为什么变慢？").status_code == 202
        handoff = app.history(conversation, "handed_off")
        investigation_id = handoff["turns"][0]["investigation_id"]
        assert request_started.wait(10)
        first_investigation_request = app.calls[1]["body"]
        assert all(message.get("content") != "请注意 14:00 开始出现超时" for message in first_investigation_request["messages"])
        supplement = app.send(conversation, "请注意 14:00 开始出现超时")
        assert supplement.status_code == 202, supplement.text
        assert app.history(conversation)["supplements"][0]["status"] == "pending_supplement"
        release_request.set()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
        second_investigation_request = app.calls[2]["body"]
        assert any(message.get("content") == "请注意 14:00 开始出现超时" for message in second_investigation_request["messages"])
        pending_history = app.history(conversation)
        assert pending_history["supplements"][0]["status"] == "included"
        assert all(message.get("content") != "请注意 14:00 开始出现超时" for message in first_investigation_request["messages"])
        assert app.env["FAULTLENS_TEST_TOKENIZER_PATH"] == tokenizer
    finally:
        release_request.set()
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
        assert [call["model_round"] for call in detail["tool_calls"]] == [1, 2]
        assert len(fixture.calls) == 1
    finally:
        fixture.close()
