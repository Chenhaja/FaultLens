from __future__ import annotations

from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any

import pytest

from test_conversation_http import Harness, app  # noqa: F401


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
def test_conversation_loki_observation_replays_its_assistant_message_and_reads_saved_snapshots(
    app: Harness, mixed_content: bool,
) -> None:
    fixture = LokiFixture()
    try:
        app.env.update(FAULTLENS_LOKI_URL=fixture.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                       FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                       FAULTLENS_MAX_RESPONSE_BYTES="32768")
        arguments = {"query": '{app="api"}', "start": "2023-11-14T22:12:00+00:00",
                     "end": "2023-11-14T22:13:00+00:00"}
        explanation = "先查询有界日志；这不是正式报告。" if mixed_content else None
        report = "日志快照支持超时现象。"
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": explanation,
             "tool_calls": [{"id": name, "type": "function", "function": {"name": f"loki_query_{name}",
                            "arguments": json.dumps(args)}} for name, args in
                            [("logs", {**arguments, "limit": 10}), ("stats", arguments)]]}}]},
            {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
        ]
        app.start(worker=True)
        app.wait_for_worker_startup(timeout=30)
        capabilities = app.client.get("/api/loki")
        assert capabilities.status_code == 200 and capabilities.json()["configured"] is True
        assert capabilities.json()["bounds"]["max_entries"] == 1000
        assert "password" not in capabilities.text and "token" not in capabilities.text
        conversation = app.create()
        submission = app.send(conversation, "查看日志和索引统计")
        assert submission.status_code == 202, submission.text
        history = app.history(conversation, "handed_off")
        turn, = history["turns"]
        assert turn["id"] == submission.json()["id"] and turn["result_type"] == "report"
        assert len(app.calls) == 2 and not app.reply_overflow
        messages = app.calls[1]["body"]["messages"]
        replayed, = [message for message in messages if message.get("tool_calls")]
        assert replayed.get("content") == explanation
        assert [call["id"] for call in replayed["tool_calls"]] == ["logs", "stats"]
        results = {message["tool_call_id"]: json.loads(message["content"]) for message in messages
                   if message["role"] == "tool"}
        url = f"/api/investigations/{turn['investigation_id']}"
        detail = app.client.get(url).json()
        assert detail["report"] == report
        cards = {item["target"]: item for item in detail["evidence"]}
        assert set(cards) == {"logs", "stats"}
        snapshots = {}
        for target, card in cards.items():
            assert (card["id"], card["source"], card["available"]) == (results[target]["evidence_ids"][0], "loki", True)
            snapshot = app.client.get(f"{url}/evidence/{card['id']}")
            assert snapshot.status_code == 200
            snapshots[target] = snapshot.json()["value"]["data"]
        assert snapshots["logs"]["result"] == [
            {"stream": {"app": "api"}, "values": [["1700000000000000000", "timeout"]]},
        ]
        assert snapshots["stats"] == {"streams": 1, "entries": 1, "bytes": 7}
        assert app.client.get(url).json() == detail and app.history(conversation) == history
        assert sorted(path.split("?", 1)[0] for path in fixture.calls) == [
            "/loki/api/v1/index/stats", "/loki/api/v1/query_range",
        ]
        assert len(app.calls) == 2
    finally:
        fixture.close()
