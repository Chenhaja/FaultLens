from __future__ import annotations

from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from typing import Any
from uuid import uuid4

import pytest

from test_conversation_http import Harness


class LokiFixture:
    """测试内标准 Loki HTTP API 替身，不安装本地 Loki。"""

    def __init__(self) -> None:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                owner.calls.append(self.path)
                owner.authorization_headers.append(self.headers.get("Authorization"))
                if self.path.startswith("/loki/api/v1/query_range"):
                    payload: Any = {"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"app": "api"}, "values": [["1700000000000000000", "timeout"]]}]}, "warnings": []}
                elif self.path.startswith("/loki/api/v1/index/stats"):
                    payload = {"status": "success", "data": {"streams": 1, "entries": 1, "bytes": 7}, "warnings": []}
                elif self.path.startswith("/loki/api/v1/labels"):
                    payload = {"status": "success", "data": ["app", "level"], "warnings": []}
                else:
                    payload = {"status": "success", "data": ["api"], "warnings": []}
                reply = (200, owner.payload if owner.payload is not None else payload)
                if owner.reply is not None:
                    reply = owner.reply(self.path, payload)
                if reply is None:
                    self.close_connection = True
                    return
                status, body = reply
                encoded = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.calls: list[str] = []
        self.authorization_headers: list[str | None] = []
        self.payload: dict[str, Any] | None = None
        self.reply: Callable[[str, dict[str, Any]], tuple[int, dict[str, Any]] | None] | None = None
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


@pytest.mark.parametrize("mixed_content", [False, True])
def test_agent_loki_logs_and_stats_persist_history_without_requery(tmp_path: Any, mixed_content: bool) -> None:
    app = Harness(tmp_path)
    fixture = LokiFixture()
    try:
        app.env["FAULTLENS_LOKI_URL"] = fixture.url
        app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
        app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
        app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
        app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
        def report_reply(body: dict[str, Any]) -> dict[str, Any]:
            evidence_ids = [
                evidence_id
                for message in body["messages"]
                if message.get("role") == "tool"
                for evidence_id in json.loads(message["content"]).get("evidence_ids", [])
            ]
            report = {"coverage": "Loki 日志与统计", "certainty": "inconclusive", "conclusion": "日志快照支持超时现象", "evidence": evidence_ids, "alternatives": ["仍有其他原因"], "gaps": ["时间范围有限"], "recommendations": ["继续观察"], "risks": ["快照不代表全量日志"], "recovery_status": "未验证"}
            return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}]}}]}

        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "logs", "type": "function", "function": {"name": "loki_query_logs", "arguments": json.dumps({"query": "{app=\\\"api\\\"}", "start": "2023-11-14T22:12:00+00:00", "end": "2023-11-14T22:13:00+00:00", "limit": 10})}}]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "stats", "type": "function", "function": {"name": "loki_query_stats", "arguments": json.dumps({"query": "{app=\\\"api\\\"}", "start": "2023-11-14T22:12:00+00:00", "end": "2023-11-14T22:13:00+00:00"})}}]}}]},
            report_reply,
        ]
        explanation = "先查询有界日志；这不是正式报告。" if mixed_content else None
        app.replies[0]["choices"][0]["message"]["content"] = explanation
        app.start(worker=True)
        capabilities = app.client.get("/api/loki")
        assert capabilities.status_code == 200
        assert capabilities.json()["configured"] is True
        assert capabilities.json()["bounds"]["max_entries"] == 1000
        assert "password" not in capabilities.text and "token" not in capabilities.text
        response = app.client.post("/api/investigations", json={"question": "查看日志", "submission_id": str(uuid4())})
        assert response.status_code == 202
        investigation_id = response.json()["id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail, ensure_ascii=False) + "\\n" + app.log_text()
        assert len(fixture.calls) == 2
        assert len(app.calls) == 3
        assert not app.reply_overflow
        replayed = next(message for message in app.calls[1]["body"]["messages"] if message.get("tool_calls"))
        assert replayed["content"] == explanation
        assert replayed["tool_calls"][0]["id"] == "logs"
        assert replayed["tool_calls"][0]["function"]["name"] == "loki_query_logs"
        assert detail["report"]["conclusion"] == "日志快照支持超时现象"
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["report"] == detail["report"]
        evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence").json()["evidence"]
        assert len(evidence) == 2
        assert set(detail["report"]["evidence"]) == {item["id"] for item in evidence}
        assert {item["source"] for item in evidence} == {"loki"}
        snapshots = {item["target"]: app.client.get(f"/api/investigations/{investigation_id}/evidence/{item['id']}").json() for item in evidence}
        assert snapshots["logs"]["value"]["data"]["result"] == [{"stream": {"app": "api"}, "values": [["1700000000000000000", "timeout"]]}]
        assert snapshots["stats"]["value"]["data"] == {"streams": 1, "entries": 1, "bytes": 7}
        assert len(fixture.calls) == 2
    finally:
        fixture.close()
        app.close()
