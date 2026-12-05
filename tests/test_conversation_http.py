"""通过真实 API、PostgreSQL 与原生 Worker 验证普通会话。"""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Iterator
from uuid import uuid4

import httpx
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
import pytest

ROOT = Path(__file__).resolve().parents[1]
DSN = os.environ.get("FAULTLENS_TEST_DSN", "host=localhost dbname=faultlens_test user=postgres")
if not conninfo_to_dict(DSN).get("dbname", "").endswith("_test"):
    raise ValueError("产品测试必须使用库名以 _test 结尾的专用数据库")


def free_port() -> int:
    """取得本地测试端口。

    Returns:
        操作系统分配的端口。
    """
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def stream_reply(reply: Any) -> bytes:
    """编码外部模型替身的增量 SSE 响应。

    Args:
        reply: 完整模型产物或故障数据。

    Returns:
        含结束标记的上游 SSE 字节。
    """
    if not isinstance(reply, dict) or not reply.get("choices"):
        return b"data: {}\n\ndata: [DONE]\n\n"
    choice = reply["choices"][0]
    message = choice["message"]
    metadata = {key: value for key, value in reply.items() if key != "choices"}
    content = message.get("content")
    delta = {key: value for key, value in message.items() if key != "content"}
    chunks = [{**metadata, "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}]
    if isinstance(content, str):
        middle = len(content) // 2
        for part in (content[:middle], content[middle:]):
            chunks.append({"choices": [{"index": 0, "delta": {"content": part}, "finish_reason": None}]})
    chunks.append({"choices": [{"index": 0, "delta": {}, "finish_reason": choice.get("finish_reason")}]})
    return ("".join("data: " + json.dumps(chunk, ensure_ascii=False) + "\n\n" for chunk in chunks) + "data: [DONE]\n\n").encode()


class Harness:
    """管理本次隔离 schema、子进程及可审计模型服务。

    Args:
        tmp: pytest 独立日志目录。
    """

    def __init__(self, tmp: Path) -> None:
        """初始化测试资源，不访问现有业务库。"""
        self.schema = "test_" + uuid4().hex
        self.calls: list[dict[str, Any]] = []
        self.reply: Any = {"id": "completion-audit", "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "模型审计回答", "reasoning_content": "不应展示的推理"}}]}
        self.delay = 0.0
        self.active_calls = 0
        self.peak_calls = 0
        self.call_lock = threading.Lock()
        self.raw_reply: bytes | None = None
        self.chunk_delay = 0.0
        self.model_status = 200
        self.response_type = "text/event-stream"
        self.processes: list[subprocess.Popen[bytes]] = []
        self.logs: list[Any] = []
        self.tmp = tmp
        owner = self

        class Handler(BaseHTTPRequestHandler):
            """提供唯一替换边界：真实模型 HTTP 服务。"""

            def do_POST(self) -> None:
                """审计实际收到的 HTTP 模型调用。"""
                body = self.rfile.read(int(self.headers["Content-Length"]))
                owner.calls.append({"body": json.loads(body), "authorization": self.headers.get("Authorization"), "path": self.path})
                with owner.call_lock:
                    owner.active_calls += 1
                    owner.peak_calls = max(owner.peak_calls, owner.active_calls)
                try:
                    time.sleep(owner.delay)
                    payload = owner.raw_reply if owner.raw_reply is not None else stream_reply(owner.reply)
                    self.send_response(owner.model_status)
                    self.send_header("Content-Type", owner.response_type)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    try:
                        if owner.chunk_delay:
                            for byte in payload:
                                self.wfile.write(bytes([byte]))
                                self.wfile.flush()
                                time.sleep(owner.chunk_delay)
                        else:
                            self.wfile.write(payload)
                    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                        pass  # 超时用例中客户端已按合同断开连接。
                finally:
                    with owner.call_lock:
                        owner.active_calls -= 1

            def log_message(self, format: str, *args: Any) -> None:
                """禁止测试服务器把请求内容输出到日志。"""

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = free_port()
        self.origin = f"http://127.0.0.1:{self.port}"
        os.environ.setdefault("PGPASSFILE", str(Path.home() / ".pgpass"))
        self.env = dict({key: value for key, value in os.environ.items() if not key.startswith("FAULTLENS_")}, PYTHONPATH=str(ROOT / "src"), PYTHONUNBUFFERED="1", PYTHONNOUSERSITE="1",
            FAULTLENS_DATABASE_DSN=DSN + f" options='-c search_path={self.schema}'",
            FAULTLENS_AUTH_USER="test-user", FAULTLENS_AUTH_PASSWORD="test-password-secret",
            FAULTLENS_MODEL_URL=f"http://127.0.0.1:{self.server.server_port}/v1/chat/completions",
            FAULTLENS_MODEL_NAME="deepseek-flash", FAULTLENS_MODEL_API_KEY="model-secret-test",
            FAULTLENS_MODEL_THINKING="disabled", FAULTLENS_MODEL_ALLOW_EGRESS="true",
            FAULTLENS_PUBLIC_ORIGIN=self.origin, FAULTLENS_MODEL_TIMEOUT_SECONDS="2",
            FAULTLENS_MAX_INPUT_BYTES="2048", FAULTLENS_MAX_CONTEXT_BYTES="4096",
            FAULTLENS_MAX_INPUT_TOKENS="1024", FAULTLENS_MAX_OUTPUT_TOKENS="128",
            FAULTLENS_MODEL_CONTEXT_TOKENS="2048", FAULTLENS_TOKEN_RESERVE="32",
            FAULTLENS_TOKENIZER_PATH=str(ROOT / ".local" / "deepseek-v4"),
            FAULTLENS_MAX_RESPONSE_BYTES="4096", FAULTLENS_SENSITIVE_FIELDS='["private_field"]',
            FAULTLENS_SENSITIVE_PATTERNS='["PRIVATE-[0-9]+"]')
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.client = httpx.Client(base_url=self.origin, auth=("test-user", "test-password-secret"), headers={"Origin": self.origin}, timeout=5)

    def start(self, worker: bool = False) -> None:
        """显式迁移并启动真实产品进程。

        Args:
            worker: 是否同时启动独立原生 Worker。
        """
        result = subprocess.run([sys.executable, "-s", "-m", "faultlens.migrate"], env=self.env, cwd=ROOT, capture_output=True)
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        self.spawn("api", ["-m", "uvicorn", "faultlens.api:create_app", "--factory", "--host", "127.0.0.1", "--port", str(self.port), "--no-access-log"])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                if self.client.get("/api/conversations").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            if self.processes[0].poll() is not None:
                pytest.fail(self.log_text())
            threading.Event().wait(0.05)
        else:
            pytest.fail("API 启动超时 " + self.log_text())
        if worker:
            self.worker()

    def spawn(self, name: str, args: list[str]) -> None:
        """启动且仅管理本任务所属子进程。

        Args:
            name: 安全日志文件标识。
            args: Python 命令参数。
        """
        stream = (self.tmp / f"{name}-{len(self.processes)}.log").open("wb")
        self.logs.append(stream)
        self.processes.append(subprocess.Popen([sys.executable, "-s", *args], cwd=ROOT, env=self.env, stdout=stream, stderr=stream))

    def worker(self) -> None:
        """启动与 API 分离的原生 Worker。"""
        self.spawn("worker", ["-m", "faultlens.worker"])

    def create(self) -> str:
        """通过 HTTP 创建会话。

        Returns:
            会话标识。
        """
        response = self.client.post("/api/conversations")
        assert response.status_code == 201, response.text
        return str(response.json()["id"])

    def send(self, conversation: str, content: str = "请回答") -> httpx.Response:
        """通过产品边界提交消息。

        Args:
            conversation: 会话标识。
            content: 输入正文。

        Returns:
            实际 HTTP 响应。
        """
        return self.client.post(f"/api/conversations/{conversation}/messages", json={"content": content})

    def history(self, conversation: str, status: str | None = None) -> dict[str, Any]:
        """刷新读取历史，必要时等待处理达到指定状态。

        Args:
            conversation: 会话标识。
            status: 要等待的处理状态。

        Returns:
            HTTP 历史响应。
        """
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            response = self.client.get(f"/api/conversations/{conversation}")
            assert response.status_code == 200, response.text
            data: dict[str, Any] = response.json()
            if status is None or (data["turns"] and data["turns"][-1]["status"] == status):
                return data
            threading.Event().wait(0.05)
        pytest.fail("处理未达到 " + str(status) + " " + self.log_text())

    def log_text(self) -> str:
        """读取本测试自己的子进程日志。

        Returns:
            合并的日志文本。
        """
        return "\n".join(path.read_text(errors="replace") for path in self.tmp.glob("*.log"))

    def close(self) -> None:
        """回收本任务子进程并仅删除本次随机 schema。"""
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
        self.client.close()
        self.server.shutdown()
        self.server.server_close()
        for stream in self.logs:
            stream.close()
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))


@pytest.fixture
def app(tmp_path: Path) -> Iterator[Harness]:
    """为每个用例提供隔离的真实产品运行环境。

    Args:
        tmp_path: pytest 临时目录。

    Yields:
        测试资源管理器。
    """
    harness = Harness(tmp_path)
    try:
        yield harness
    finally:
        harness.close()


def test_authenticated_queued_without_worker(app: Harness) -> None:
    """认证覆盖页面与 API，HTTP 接收不调用模型。"""
    app.start()
    for path in ("/", "/assets/example.js", "/api/conversations", "/docs", "/openapi.json"):
        response = httpx.get(app.origin + path)
        assert response.status_code == 401
        assert response.headers["www-authenticate"] == "Basic"
    conversation = app.create()
    assert conversation in [item["id"] for item in app.client.get("/api/conversations").json()["conversations"]]
    response = app.send(conversation)
    assert response.status_code == 202
    assert response.json()["status"] == "queued"
    history = app.history(conversation)
    assert [message["content"] for message in history["messages"]] == ["请回答"]
    assert history["turns"][0]["user_message_id"] == response.json()["user_message_id"]
    assert app.calls == []


def test_worker_answer_context_and_refresh(app: Harness) -> None:
    """原生 Worker 实际调用模型，刷新只读，后续调用携带正式历史。"""
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "第一问").status_code == 202
    history = app.history(conversation, "succeeded")
    assert [(m["role"], m["content"], m["seq"]) for m in history["messages"]] == [("user", "第一问", 1), ("assistant", "模型审计回答", 2)]
    assert history["turns"][0]["assistant_message_id"] == history["messages"][1]["id"]
    assert "不应展示的推理" not in json.dumps(history, ensure_ascii=False)
    assert len(app.calls) == 1
    call = app.calls[0]
    assert call["path"] == "/v1/chat/completions"
    assert call["authorization"] == "Bearer model-secret-test"
    assert call["body"] == {"model": "deepseek-flash", "messages": [{"role": "user", "content": "第一问"}], "stream": True, "thinking": {"type": "disabled"}, "max_tokens": 128}
    assert app.history(conversation) == history
    assert len(app.calls) == 1
    app.reply["choices"][0]["message"]["content"] = "第二次模型回答"
    assert app.send(conversation, "第二问").status_code == 202
    updated = app.history(conversation, "succeeded")
    # 等待的是第二个已接收处理，不能把上一个成功误认作新成功。
    assert len(updated["messages"]) == 4
    assert app.calls[1]["body"]["messages"] == [{"role": "user", "content": "第一问"}, {"role": "assistant", "content": "模型审计回答"}, {"role": "user", "content": "第二问"}]
    assert updated["messages"][-1]["content"] == "第二次模型回答"


@pytest.mark.parametrize("reply", [
    {}, {"choices": []}, {"choices": [{"finish_reason": "length", "message": {"role": "assistant", "content": "截断"}}]},
    {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": " "}}]},
    {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": None}}]},
    {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "伪回答", "tool_calls": [{"id": "tool"}]}}]},
    {"choices": [{"finish_reason": "stop", "message": {"role": "user", "content": "错误角色"}}]},
    "不是对象",
])
def test_incomplete_artifact_fails_without_answer(app: Harness, reply: Any) -> None:
    """不完整或不支持的产物必须失败，刷新不生成兜底或自动重试。"""
    app.reply = reply
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert len(data["messages"]) == 1
    assert data["turns"][0]["assistant_message_id"] is None
    assert data["turns"][0]["error_code"] == "invalid_model_response"
    assert len(app.calls) == 1
    assert app.history(conversation) == data


def test_total_model_deadline_visible_failure(app: Harness) -> None:
    """外部调用总 deadline 到期后失败，无隐式重试。"""
    app.delay = 3
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "0.4"
    app.start(worker=True)
    conversation = app.create()
    started = time.monotonic()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert time.monotonic() - started < 4
    assert data["turns"][0]["error_code"] == "model_timeout"
    assert len(data["messages"]) == 1
    assert len(app.calls) == 1
    failure_logs = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
    model_failure = next(line for line in failure_logs if line["event"] == "model_failed")
    assert model_failure["exception_type"] == "ModelFailure"
    assert model_failure["stack"]
    assert "model-secret-test" not in app.log_text()


def test_input_limits_and_origin_reject_without_persistence(app: Harness) -> None:
    """输入限额、JSON 协议及固定 Origin 在入队前拒绝。"""
    app.start()
    conversation = app.create()
    assert app.send(conversation, "中" * 683).status_code == 413
    assert app.send(conversation, "   ").status_code == 422
    assert app.client.post(f"/api/conversations/{conversation}/messages", content="{}", headers={"Content-Type": "text/plain"}).status_code == 415
    assert app.client.post("/api/conversations", headers={"Origin": "https://attacker.invalid"}).status_code == 403
    assert app.client.post("/api/conversations", headers={"Origin": ""}).status_code == 403
    assert app.history(conversation)["messages"] == []
    assert app.history(conversation)["turns"] == []
    assert app.calls == []


def test_response_limit_fails_without_partial_answer(app: Harness) -> None:
    """响应体超过字节限额时不保存部分回答。"""
    app.reply["choices"][0]["message"]["content"] = "大" * 2000
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert data["turns"][0]["error_code"] == "response_limit"
    assert len(data["messages"]) == 1
    assert len(app.calls) == 1


def test_context_limit_refuses_egress_without_truncation(app: Harness) -> None:
    """模型输入容量不足时失败，不截断历史也不外发。"""
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "200"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "问" * 100).status_code == 202
    data = app.history(conversation, "failed")
    assert data["turns"][0]["error_code"] == "context_limit"
    assert data["messages"][0]["content"] == "问" * 100
    assert app.calls == []


@pytest.mark.parametrize("content,limit,status", [
    ("你好", 36, "succeeded"), ("你好", 35, "failed"),
    ("Hello world", 37, "succeeded"), ("Hello world", 36, "failed"),
    ("🙂🚀", 39, "succeeded"), ("🙂🚀", 38, "failed"),
])
def test_token_boundary_before_http(app: Harness, content: str, limit: int, status: str) -> None:
    """独立字面量边界含官方角色包装及 32 预留，超一时零模型调用。

    Args:
        app: 真实 HTTP、PG 与 Worker 测试环境。
        content: 已独立计量的输入字面量。
        limit: 包含协议预留的输入上限。
        status: 边界对应的预期处理状态。
    """
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = str(limit)
    # 容量恰好等于输入上限与输出上限之和，预留已含于输入，不重复相加。
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = str(limit + 128)
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, content).status_code == 202
    data = app.history(conversation, status)
    assert data["messages"][0]["content"] == content
    if status == "failed":
        assert data["turns"][-1]["error_code"] == "input_token_limit"
        assert len(data["messages"]) == 1
        assert app.calls == []
    else:
        assert len(app.calls) == 1
        assert app.calls[0]["body"]["max_tokens"] == 128


@pytest.mark.parametrize("limit,status", [(45, "succeeded"), (44, "failed")])
def test_history_token_boundary_without_truncation(app: Harness, limit: int, status: str) -> None:
    """三消息独立边界为 13 加 32，失败保留完整历史且不发第二次请求。

    Args:
        app: 真实 HTTP、PG 与 Worker 测试环境。
        limit: 包含协议预留的输入上限。
        status: 完整历史对应的预期处理状态。
    """
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = str(limit)
    # 容量恰好等于输入上限与输出上限之和，预留已含于输入，不重复相加。
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = str(limit + 128)
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "第一问").status_code == 202
    first = app.history(conversation, "succeeded")
    assert app.send(conversation, "第二问").status_code == 202
    data = app.history(conversation, status)
    assert data["messages"][:2] == first["messages"]
    assert data["messages"][2]["content"] == "第二问"
    if status == "failed":
        assert len(app.calls) == 1
        assert data["turns"][-1]["error_code"] == "input_token_limit"
        assert len(data["messages"]) == 3
    else:
        assert len(app.calls) == 2
        assert app.calls[1]["body"]["messages"] == [
            {"role": "user", "content": "第一问"},
            {"role": "assistant", "content": "模型审计回答"},
            {"role": "user", "content": "第二问"},
        ]


def test_egress_requires_explicit_permission(app: Harness) -> None:
    """部署明确禁止外发时，HTTP 可读但不能接受新输入。"""
    app.env["FAULTLENS_MODEL_ALLOW_EGRESS"] = "false"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 403
    assert app.history(conversation)["messages"] == []
    assert app.calls == []


def test_sensitive_content_sanitized_before_storage_and_egress(app: Harness) -> None:
    """已知秘密、配置字段与模式在输入、外发和输出持久化前处理。"""
    original = json.dumps({"question": "model-secret-test test-password-secret PRIVATE-123", "private_field": "customer-private-value"})
    app.reply["choices"][0]["message"]["content"] = 'model-secret-test PRIVATE-456\nprivate_field: output-private-value'
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, original).status_code == 202
    data = app.history(conversation, "succeeded")
    visible = json.dumps(data, ensure_ascii=False)
    outbound = json.dumps(app.calls[0]["body"], ensure_ascii=False)
    for secret in ("model-secret-test", "test-password-secret", "PRIVATE-123", "PRIVATE-456", "customer-private-value", "output-private-value"):
        assert secret not in visible
        assert secret not in outbound
        assert secret not in app.log_text()
    assert "[REDACTED]" in visible
    assert "[REDACTED]" in outbound
    assert '"event": "sensitive_processed"' in app.log_text()


def test_success_commit_fault_is_atomic_and_visible(app: Harness) -> None:
    """真实 PG 提交故障不得留下助手消息或伪成功，验收只读 HTTP。"""
    app.start()
    conversation = app.create()
    # 仅用数据库注入持久化故障，不从数据库读取业务结果进行验收。
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE FUNCTION reject_success() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='succeeded' THEN RAISE EXCEPTION 'test success write rejected'; END IF; RETURN NEW; END $$")
        conn.execute("CREATE TRIGGER reject_success BEFORE UPDATE ON turns FOR EACH ROW EXECUTE FUNCTION reject_success()")
    assert app.send(conversation).status_code == 202
    app.worker()
    data = app.history(conversation, "failed")
    assert len(data["messages"]) == 1
    assert data["turns"][0]["assistant_message_id"] is None
    assert data["turns"][0]["error_code"] == "internal_error"
    assert len(app.calls) == 1
    assert app.history(conversation) == data


def test_enqueue_fault_rolls_back_user_and_turn(app: Harness) -> None:
    """真实入队故障时 HTTP 明确失败，输入和处理全部回滚。"""
    app.start()
    conversation = app.create()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE FUNCTION reject_enqueue() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test enqueue rejected'; END $$")
        conn.execute("CREATE TRIGGER reject_enqueue BEFORE INSERT ON procrastinate_jobs FOR EACH ROW EXECUTE FUNCTION reject_enqueue()")
    response = app.send(conversation, "不得残留的输入")
    assert response.status_code == 503
    assert "test enqueue" not in response.text
    assert app.history(conversation)["messages"] == []
    assert app.history(conversation)["turns"] == []
    assert app.calls == []


def test_active_turn_gate_and_single_model_concurrency(app: Harness) -> None:
    """竞争提交只接收一个活动处理，单原生 Worker 的外部调用并发为一。"""
    app.delay = 0.6
    app.start()
    first, second = app.create(), app.create()
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(app.send, first, f"竞争输入{index}") for index in range(4)]
        codes = [future.result().status_code for future in futures]
    assert sorted(codes) == [202, 409, 409, 409]
    assert len(app.history(first)["messages"]) == 1
    assert app.send(second).status_code == 202
    assert app.calls == []
    app.worker()
    app.history(first, "running")
    assert app.send(first, "执行中不能再提交").status_code == 409
    assert len(app.history(first, "succeeded")["messages"]) == 2
    assert len(app.history(second, "succeeded")["messages"]) == 2
    assert len(app.calls) == 2
    assert app.peak_calls == 1


@pytest.mark.parametrize("name,value", [
    ("MODEL_TIMEOUT_SECONDS", "SECRET_CONFIG_NOT_A_NUMBER"),
    ("DATABASE_DSN", "SECRET_CONFIG_NOT_A_NUMBER"),
    ("MODEL_URL", "http://[SECRET_CONFIG_NOT_A_NUMBER]"),
    ("MODEL_THINKING", "auto"),
    ("MODEL_ALLOW_EGRESS", "yes"),
    ("CONVERSATION_CONCURRENCY", "0"),
    ("CONVERSATION_CONCURRENCY", "5"),
    ("MODEL_NAME", "audit-model"),
    ("MAX_INPUT_TOKENS", None),
    ("MAX_OUTPUT_TOKENS", None),
    ("MODEL_CONTEXT_TOKENS", None),
    ("TOKEN_RESERVE", None),
    ("TOKENIZER_PATH", None),
    ("MAX_INPUT_TOKENS", ""),
    ("MAX_OUTPUT_TOKENS", ""),
    ("MODEL_CONTEXT_TOKENS", ""),
    ("TOKEN_RESERVE", ""),
    ("MAX_INPUT_TOKENS", "SECRET_CONFIG_NOT_A_NUMBER"),
    ("MAX_OUTPUT_TOKENS", "0"),
    ("MODEL_CONTEXT_TOKENS", "-1"),
    ("TOKEN_RESERVE", "0"),
    ("TOKEN_RESERVE", "1.5"),
    ("TOKEN_RESERVE", "1025"),
    ("MAX_INPUT_TOKENS", "1921"),
    ("TOKENIZER_PATH", ""),
    ("TOKENIZER_PATH", "SECRET_CONFIG_NOT_A_NUMBER"),
    ("MODEL_API_KEY", ""),
])
def test_invalid_config_fails_startup_without_secret_leak(app: Harness, name: str, value: str | None) -> None:
    """不支持的配置立即退出，异常不得回显配置原值。"""
    if value is None:
        app.env.pop("FAULTLENS_" + name)
    else:
        app.env["FAULTLENS_" + name] = value
    result = subprocess.run([sys.executable, "-s", "-m", "uvicorn", "faultlens.api:create_app", "--factory", "--port", str(app.port)], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
    assert result.returncode != 0
    output = (result.stdout + result.stderr).decode(errors="replace")
    assert "SECRET_CONFIG_NOT_A_NUMBER" not in output
    assert app.calls == []


@pytest.mark.parametrize("output,context", [(393217, 500000), (128, 1000001)])
def test_token_profile_rejects_unsupported_capacity(app: Harness, output: int, context: int) -> None:
    """固定 profile 拒绝超出协议输出或本地支持容量的配置。

    Args:
        app: 隔离的产品环境。
        output: 需要拒绝的输出配置或有效对照输出。
        context: 本次配置的上下文容量。
    """
    app.env["FAULTLENS_MAX_OUTPUT_TOKENS"] = str(output)
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = str(context)
    result = subprocess.run([sys.executable, "-s", "-m", "faultlens.migrate"], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
    assert result.returncode != 0
    assert app.calls == []


@pytest.mark.parametrize("artifact", ["missing", "tokenizer.json", "tokenizer_config.json"])
def test_tokenizer_data_failure_prevents_startup(app: Harness, tmp_path: Path, artifact: str) -> None:
    """缺失或错摘要的两种 JSON 都不能启动，不联网、不回显原文。

    Args:
        app: 隔离的产品测试环境。
        tmp_path: 本用例的临时目录。
        artifact: 缺失工件标记或待破坏摘要的 JSON 名称。
    """
    destination = tmp_path / "broken-tokenizer"
    destination.mkdir()
    if artifact != "missing":
        for name in ("tokenizer.json", "tokenizer_config.json"):
            data = (ROOT / ".local" / "deepseek-v4" / name).read_bytes()
            (destination / name).write_bytes(b"SECRET_TOKENIZER_DATA" if name == artifact else data)
    app.env["FAULTLENS_TOKENIZER_PATH"] = str(destination)
    result = subprocess.run([sys.executable, "-s", "-m", "uvicorn", "faultlens.api:create_app", "--factory", "--port", str(app.port)], cwd=ROOT, env=app.env, capture_output=True, timeout=15)
    assert result.returncode != 0
    output = (result.stdout + result.stderr).decode(errors="replace")
    assert "SECRET_TOKENIZER_DATA" not in output
    assert app.calls == []


def test_structured_logs_have_context_and_no_content(app: Harness) -> None:
    """请求标识统一注入，阶段事件与统计齐全且没有输入输出原文。"""
    app.start(worker=True)
    conversation = app.create()
    response = app.send(conversation, "独特输入不得出现在日志ABC")
    assert response.status_code == 202
    app.history(conversation, "succeeded")
    lines = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
    required = {"timestamp", "level", "service", "environment", "logger", "event", "message"}
    assert all(required <= line.keys() for line in lines)
    request_events = [line for line in lines if line.get("request_id") == response.headers["x-request-id"]]
    assert {line["event"] for line in request_events} >= {"http_started", "http_completed"}
    assert {line["event"] for line in lines} >= {"turn_started", "turn_completed", "model_started", "model_completed"}
    assert any(line["event"] == "model_completed" and line["output_bytes"] > 0 and line["duration_ms"] >= 0 for line in lines)
    estimate = next(line for line in lines if line["event"] == "model_input_estimated")
    assert estimate["token_count_method"] == "estimated_deepseek_v4_text_chat_template_v1"
    assert estimate["estimated_input_tokens"] > 0
    assert estimate["token_reserve"] == 32
    assert estimate["max_output_tokens"] == 128
    assert estimate["estimated_input_tokens"] + estimate["token_reserve"] <= estimate["max_input_tokens"]
    assert "独特输入不得出现在日志ABC" not in app.log_text()
    assert "模型审计回答" not in app.log_text()
    assert "不应展示的推理" not in app.log_text()


def test_cross_origin_reads_and_bad_auth_are_rejected(app: Harness) -> None:
    """固定 Origin 也拒绝跨域读取，认证失败不读取或回显请求。"""
    app.start()
    assert app.client.get("/api/conversations", headers={"Origin": "https://attacker.invalid"}).status_code == 403
    assert app.client.get("/api/conversations", auth=("test-user", "wrong")).status_code == 401
    response = app.client.post("/api/conversations", auth=None, headers={"Authorization": "Basic malformed", "Content-Type": "text/plain"}, content="model-secret-test")
    assert response.status_code == 401
    assert "model-secret-test" not in response.text
    assert response.headers["cache-control"] == "no-store"
    assert "model-secret-test" not in app.log_text()


@pytest.mark.parametrize("body", [
    b'{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"\\ud800"}}]}',
    b'{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"\\u0000"}}]}',
    b'{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],"usage":NaN}',
    b'{"choices":',
])
def test_invalid_json_or_database_text_is_model_failure(app: Harness, body: bytes) -> None:
    """畸形 JSON、非法 Unicode 和不可持久化文本在模型边界失败。"""
    app.raw_reply = body
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert data["turns"][0]["error_code"] == "invalid_model_response"
    assert len(data["messages"]) == 1
    assert len(app.calls) == 1


@pytest.mark.parametrize("content", ["含有\x00空字节", "孤立代理\ud800"])
def test_unpersistable_input_is_rejected_before_enqueue(app: Harness, content: str) -> None:
    """不可持久化的输入在 HTTP 接收前拒绝，不留下业务记录。"""
    app.start()
    conversation = app.create()
    body = json.dumps({"content": content}).encode()
    response = app.client.post(f"/api/conversations/{conversation}/messages", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert app.history(conversation)["messages"] == []
    assert app.history(conversation)["turns"] == []
    assert app.calls == []


def test_complete_response_and_reasoning_saved_in_success_transaction(app: Harness) -> None:
    """用提交约束检查完整响应与助手消息同事务，业务验收仍只通过 HTTP。"""
    app.reply["usage"] = {"prompt_tokens": 17, "completion_tokens": 8, "total_tokens": 25, "prompt_cache_hit_tokens": 0}
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(sql.SQL("""CREATE FUNCTION assert_complete_response() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.status = 'succeeded' THEN
                    IF NEW.response IS DISTINCT FROM {}::jsonb OR NOT EXISTS (
                        SELECT 1 FROM messages WHERE id=NEW.assistant_message_id
                        AND role='assistant' AND content=NEW.response->'choices'->0->'message'->>'content'
                    ) THEN RAISE EXCEPTION 'complete response contract rejected'; END IF;
                END IF;
                RETURN NEW;
            END $$""").format(sql.Literal(psycopg.types.json.Jsonb(app.reply))))
        conn.execute("CREATE TRIGGER assert_complete_response BEFORE UPDATE ON turns FOR EACH ROW EXECUTE FUNCTION assert_complete_response()")
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    app.worker()
    data = app.history(conversation, "succeeded")
    assert data["messages"][-1]["content"] == app.reply["choices"][0]["message"]["content"]
    assert "reasoning_content" not in json.dumps(data)
    assert len(app.calls) == 1


def test_unsupported_response_media_type_fails(app: Harness) -> None:
    """不将协议之外的媒体类型误认成完整模型响应。"""
    app.response_type = "application/json"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert data["turns"][0]["error_code"] == "invalid_model_response"
    assert len(data["messages"]) == 1
    assert len(app.calls) == 1


def test_deployment_controls_worker_concurrency(app: Harness) -> None:
    """部署配置为二时允许跨会话并行，但第三个调用仍受名额保护。"""
    app.env["FAULTLENS_CONVERSATION_CONCURRENCY"] = "2"
    app.delay = 1
    app.start()
    conversations = [app.create() for _ in range(3)]
    for conversation in conversations:
        assert app.send(conversation).status_code == 202
    app.worker()
    for conversation in conversations:
        assert len(app.history(conversation, "succeeded")["messages"]) == 2
    assert len(app.calls) == 3
    assert app.peak_calls == 2
