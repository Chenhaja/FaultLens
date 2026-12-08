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
                encoded = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.calls: list[str] = []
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
