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
from typing import Any, Callable, Iterator
from uuid import UUID, uuid4

import httpx
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
import pytest
from faultlens.context import READ_CONTEXT_TOOL
from faultlens.prompt import CORE_SYSTEM_PROMPT, REQUEST_CONTEXT_TYPE, render_production_request
from faultlens.tokens import load_tokenizer
from faultlens.http_health import HTTP_HEALTH_TOOL
from faultlens.investigations import ASK_USER_TOOL, CREATE_INVESTIGATION_TOOL, SUBMIT_REPORT_TOOL, TCP_TLS_TOOL, ReportValidationError, validate_report

ROOT = Path(__file__).resolve().parents[1]
DSN = os.environ.get("FAULTLENS_TEST_DSN", "host=localhost dbname=faultlens_test user=postgres")
if not conninfo_to_dict(DSN).get("dbname", "").endswith("_test"):
    raise ValueError("产品测试必须使用库名以 _test 结尾的专用数据库")


def runtime_items(request: dict[str, Any], kind: str) -> list[dict[str, Any]]:
    context = next(item for item in request["messages"] if item["role"] != "system")
    assert context["role"] == "user"
    payload = json.loads(context["content"])
    assert payload["type"] == REQUEST_CONTEXT_TYPE
    return [item for item in payload["items"] if item["kind"] == kind]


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
    if "tool_calls" in delta:
        delta["tool_calls"] = [{"index": index, **call} for index, call in enumerate(delta["tool_calls"])]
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
        self.replies: list[Any] | None = None
        self.reply_overflow = False
        self.delay = 0.0
        self.active_calls = 0
        self.peak_calls = 0
        self.call_lock = threading.Lock()
        self.raw_reply: bytes | Callable[[dict[str, Any]], bytes | None] | None = None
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
                    if owner.replies is None:
                        selected_reply = owner.reply
                    elif owner.replies:
                        selected_reply = owner.replies.pop(0)
                    else:
                        selected_reply = None
                        owner.reply_overflow = True
                try:
                    time.sleep(owner.delay)
                    if callable(selected_reply):
                        selected_reply = selected_reply(json.loads(body))
                    if selected_reply is None:
                        payload = b'data: {"error":{"message":"unexpected model call"}}\\n\\ndata: [DONE]\\n\\n'
                        status = 500
                    else:
                        if owner.raw_reply is None:
                            payload = stream_reply(selected_reply)
                        elif callable(owner.raw_reply):
                            payload = owner.raw_reply(json.loads(body)) or stream_reply(selected_reply)
                        else:
                            payload = owner.raw_reply
                        status = owner.model_status
                    self.send_response(status)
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
            FAULTLENS_PUBLIC_ORIGINS=json.dumps([self.origin]), FAULTLENS_MODEL_TIMEOUT_SECONDS="2",
            FAULTLENS_MAX_INPUT_BYTES="2048", FAULTLENS_MAX_CONTEXT_BYTES="4096",
            FAULTLENS_MAX_INPUT_TOKENS="1024", FAULTLENS_MAX_OUTPUT_TOKENS="128",
            FAULTLENS_MODEL_CONTEXT_TOKENS="2048", FAULTLENS_TOKEN_RESERVE="32",
            FAULTLENS_TOKENIZER_PATH=os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41")),
            FAULTLENS_MAX_RESPONSE_BYTES="4096", FAULTLENS_SENSITIVE_FIELDS='["private_field"]',
            FAULTLENS_SENSITIVE_PATTERNS='["PRIVATE-[0-9]+"]')
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.client = httpx.Client(base_url=self.origin, auth=("test-user", "test-password-secret"), headers={"Origin": self.origin}, timeout=5, trust_env=False)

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

    def worker(self, source: str | None = None) -> None:
        """Start the native Worker, optionally with a test-only entrypoint."""
        self.spawn("worker", ["-c", source] if source is not None else ["-m", "faultlens.worker"])

    def wait_for_worker_startup(self, timeout: float = 15) -> None:
        """Wait until this test's Worker has registered its execution identity."""
        deadline = time.monotonic() + timeout
        worker = self.processes[-1]
        while time.monotonic() < deadline:
            if worker.poll() is not None:
                pytest.fail(self.log_text())
            try:
                with psycopg.connect(self.env["FAULTLENS_DATABASE_DSN"]) as conn:
                    row = conn.execute(
                        "SELECT child_started FROM worker_runs ORDER BY started_at DESC LIMIT 1"
                    ).fetchone()
                if row is not None and row[0]:
                    return
            except psycopg.Error:
                pass
            threading.Event().wait(0.05)
        pytest.fail("Worker 启动超时 " + self.log_text())

    def create(self) -> str:
        """通过 HTTP 创建会话。

        Returns:
            会话标识。
        """
        response = self.client.post("/api/conversations")
        assert response.status_code == 201, response.text
        return str(response.json()["id"])

    def send(self, conversation: str, content: str = "请回答", submission_id: str | None = None, reference_ids: list[str] | None = None) -> httpx.Response:
        """通过产品边界提交消息。

        Args:
            conversation: 会话标识。
            content: 输入正文。
            submission_id: 同次提交的稳定身份；缺省代表主动新发送。

        Returns:
            实际 HTTP 响应。
        """
        return self.client.post(f"/api/conversations/{conversation}/messages", json={"content": content, "submission_id": submission_id or str(uuid4()), "reference_ids": reference_ids or []})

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
            assert response.status_code == 200, self.failure_diagnostics(response)
            data: dict[str, Any] = response.json()
            if status is None or (data["turns"] and data["turns"][-1]["status"] == status):
                return data
            threading.Event().wait(0.05)
        pytest.fail("处理未达到 " + str(status) + " " + self.log_text())

    def failure_diagnostics(self, response: httpx.Response) -> str:
        """Return sanitized diagnostics for a failed history request."""
        worker_states: list[dict[str, Any]] = []
        try:
            with psycopg.connect(self.env["FAULTLENS_DATABASE_DSN"]) as conn:
                worker_states = [
                    {"child_started": row[0], "exited": row[1], "exit_code": row[2], "reconciled": row[3]}
                    for row in conn.execute(
                        "SELECT child_started, exited_at IS NOT NULL, exit_code, "
                        "reconciled_at IS NOT NULL FROM worker_runs ORDER BY started_at DESC"
                    ).fetchall()
                ]
        except psycopg.Error as exc:
            worker_states = [{"database_error": type(exc).__name__}]
        secrets = [self.env.get("FAULTLENS_AUTH_PASSWORD"), self.env.get("FAULTLENS_MODEL_API_KEY")]
        logs = self.log_text()
        response_text = response.text
        for secret in (value for value in secrets if value):
            logs = logs.replace(secret, "<REDACTED>")
            response_text = response_text.replace(secret, "<REDACTED>")
        return json.dumps({
            "status_code": response.status_code,
            "response": response_text,
            "request_id": response.headers.get("X-Request-ID"),
            "worker_states": worker_states,
            "processes": [process.poll() for process in self.processes],
            "logs": "\\n".join(logs.splitlines()[-40:]),
        }, ensure_ascii=False, default=str)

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


def test_migration_is_idempotent_at_current_schema(app: Harness) -> None:
    """An already migrated schema remains accepted on subsequent migration runs."""
    for _ in range(2):
        result = subprocess.run(
            [sys.executable, "-s", "-m", "faultlens.migrate"],
            env=app.env, cwd=ROOT, capture_output=True,
        )
        assert result.returncode == 0, result.stderr.decode(errors="replace")
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        latest_version = max(int(path.name.split("_", 1)[0]) for path in (ROOT / "migrations").glob("*.sql"))
        assert conn.execute("SELECT version FROM faultlens_schema_version").fetchone() == (latest_version,)
        assert conn.execute("SELECT investigation_id, result FROM rcaeval_case_results").fetchall() == []


def test_upgrade_preserves_a_legacy_handoff_without_assistant_body(app: Harness) -> None:
    """Upgrading from before ReAct recovery keeps existing independent handoffs readable."""
    from procrastinate.schema import SchemaManager

    conversation_id, message_id, turn_id, investigation_id = (uuid4() for _ in range(4))
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            version = int(migration.name.split("_", 1)[0])
            if version > 34:
                break
            conn.execute(migration.read_text(encoding="utf-8"))
            conn.execute("UPDATE faultlens_schema_version SET version=%s", (version,))
        conn.execute("INSERT INTO conversations(id,next_seq) VALUES (%s,2)", (conversation_id,))
        conn.execute(
            "INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user','Legacy question',1)",
            (message_id, conversation_id),
        )
        turn_job, investigation_job = [conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) VALUES (%s,'test','{}') RETURNING id", (queue,)
        ).fetchone()[0] for queue in ("conversations", "investigations")]
        conn.execute(
            "INSERT INTO turns(id,conversation_id,user_message_id,job_id,status) VALUES (%s,%s,%s,%s,'queued')",
            (turn_id, conversation_id, message_id, turn_job),
        )
        conn.execute(
            "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,job_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,'queued','[]')",
            (investigation_id, conversation_id, message_id, turn_id, investigation_job),
        )
        conn.execute("UPDATE turns SET status='handed_off',investigation_id=%s WHERE id=%s", (investigation_id, turn_id))

    app.start()
    history = app.history(str(conversation_id), "handed_off")
    assert history["turns"][0]["investigation_id"] == str(investigation_id)
    assert history["turns"][0]["assistant_message_id"] is None
    assert [message["content"] for message in history["messages"]] == ["Legacy question"]
    assert app.calls == []


@pytest.mark.parametrize("started", [False, True], ids=["pending-task", "started-task"])
def test_admission_commit_failure_never_sends_model_request(app: Harness, started: bool) -> None:
    """准入事务真实提交失败后，旧调用退出才允许新发送。

    Args:
        app: 真实 API、PG 与可审计 HTTP 模型替身。
        started: 是否用 eager 调度将旧调用推进到首个挂起点。
    """
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE TABLE admission_parent (id integer PRIMARY KEY)")
        conn.execute("CREATE TABLE admission_probe (parent_id integer REFERENCES admission_parent(id) DEFERRABLE INITIALLY DEFERRED)")
    conversation = app.create()
    assert app.send(conversation, "提交失败的原消息").status_code == 202
    # 只在独立 Worker 的第一次准入 SELECT 后制造待提交约束违例；
    # 不替换事务管理器、COMMIT、队列或模型客户端。
    app.spawn("worker-commit-failure", ["-c", '''
import asyncio
from pathlib import Path
import sys
import psycopg
from faultlens import worker

original_execute = psycopg.Connection.execute
armed = True

def execute(self, query, params=None, **kwargs):
    """仅给真实准入事务添加延迟约束违例，保留原生提交路径。"""
    global armed
    result = original_execute(self, query, params, **kwargs)
    if armed and isinstance(query, str) and query.startswith("SELECT t.id,t.status FROM turns t JOIN worker_runs"):
        armed = False
        original_execute(self, "INSERT INTO admission_probe(parent_id) VALUES (%s)", (1,))
    return result

psycopg.Connection.execute = execute
if sys.argv[1] == "started":
    audit = Path(sys.argv[2])
    original_complete = worker.complete
    original_run = worker.run
    first_call = True

    async def audited_complete(settings, messages, *, tools=None):
        """仅给首次真实模型客户端加取消退出屏障，不替代模型产物。

        Args:
            settings: 产品部署配置。
            messages: 产品准入后的上下文。

        Returns:
            原模型客户端产物。
        """
        global first_call
        first = first_call
        first_call = False
        try:
            return await original_complete(settings, messages, tools=tools)
        except asyncio.CancelledError:
            if first:
                (audit / "cancel-received").touch()
            raise
        finally:
            if first:
                (audit / "cleanup-started").touch()
                while not (audit / "release-cleanup").exists():
                    await asyncio.sleep(0.01)
                (audit / "cleanup-exited").touch()

    def task_factory(loop, coro, context=None):
        """只让被审计模型任务立即启动，其他队列任务保持正常调度。

        Args:
            loop: 当前事件循环。
            coro: 待调度协程。
            context: 任务上下文。

        Returns:
            对应的异步任务。
        """
        if getattr(coro, "cr_code", None) is audited_complete.__code__:
            return asyncio.eager_task_factory(loop, coro, context=context)
        return asyncio.Task(coro, loop=loop, context=context)

    async def audited_run():
        """在真实 Worker 入口安装仅影响模型任务的调度探针。"""
        asyncio.get_running_loop().set_task_factory(task_factory)
        await original_run()

    worker.complete = audited_complete
    worker.run = audited_run
worker.main()
''', "started" if started else "pending", str(app.tmp)])
    if started:
        deadline = time.monotonic() + 10
        while not (app.tmp / "cleanup-started").exists():
            assert time.monotonic() < deadline, app.log_text()
            threading.Event().wait(0.02)
        assert (app.tmp / "cancel-received").exists()
        assert not (app.tmp / "cleanup-exited").exists()
        assert app.history(conversation)["turns"][-1]["status"] == "running"
        assert app.send(conversation, "取消清理未退出时的新发送").status_code == 409
        turn_id = app.history(conversation)["turns"][-1]["id"]
        assert app.client.post(f"/api/conversations/{conversation}/turns/{turn_id}/retry", json={"submission_id": str(uuid4())}).status_code == 409
        assert app.calls == []
        (app.tmp / "release-cleanup").touch()
    failed = app.history(conversation, "failed")
    if started:
        assert (app.tmp / "cleanup-exited").exists()
    assert failed["turns"][-1]["error_code"] == "internal_error"
    assert failed["turns"][-1]["can_retry"] is True
    assert all(message["role"] == "user" for message in failed["messages"])
    assert '"exception_type": "ForeignKeyViolation"' in app.log_text()
    assert app.calls == [], "准入提交失败不得留下脱管模型请求"
    assert app.send(conversation, "故障后的新发送").status_code == 202
    app.history(conversation, "succeeded")
    assert len(app.calls) == 1, "仅新处理允许外发，旧 task 不得在解锁后外发"
    assert app.peak_calls == 1


def test_submission_identity_precedes_busy_gate(app: Harness) -> None:
    """同身份重传复用接收结果，冲突与新发送均不绕过门禁。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
    """
    app.start()
    conversation = app.create()
    identity = str(uuid4())
    first = app.send(conversation, "相同文字", identity)
    assert first.status_code == 202, first.text
    repeated = app.send(conversation, "相同文字", identity)
    assert repeated.status_code == 202, repeated.text
    assert repeated.json() == first.json()
    conflict = app.send(conversation, "不同文字", identity)
    assert conflict.status_code == 409 and "身份" in conflict.text
    assert app.send(conversation, "相同文字").status_code == 409
    assert len(app.history(conversation)["messages"]) == 1
    assert app.calls == []
    app.worker()
    app.history(conversation, "succeeded")
    assert app.send(conversation, "相同文字", identity).json() == first.json()
    assert app.send(conversation, "相同文字").status_code == 202
    data = app.history(conversation, "succeeded")
    assert len([message for message in data["messages"] if message["role"] == "user"]) == 2
    assert len(app.calls) == 2


@pytest.mark.parametrize("winner", ["retry", "send"])
def test_retry_original_message_and_send_share_gate(app: Harness, winner: str) -> None:
    """主动重试不追加用户消息，与新发送双向互斥且不复活旧资格。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
        winner: 先接受的操作，用于验证两种提交顺序。
    """
    app.reply = {}
    app.start(worker=True)
    conversation = app.create()
    original_identity = str(uuid4())
    first = app.send(conversation, "原消息", original_identity).json()
    failed = app.history(conversation, "failed")
    assert failed["turns"][-1]["can_retry"] is True
    assert len(failed["messages"]) == 1 and len(app.calls) == 1
    app.delay = 0.7
    app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "主动重试模型产物"}}]}
    retry_id = str(uuid4())
    url = f"/api/conversations/{conversation}/turns/{first['id']}/retry"
    if winner == "retry":
        accepted = app.client.post(url, json={"submission_id": retry_id})
        assert accepted.status_code == 202, accepted.text
        assert accepted.json()["id"] != first["id"]
        assert accepted.json()["user_message_id"] == first["user_message_id"]
        assert app.send(conversation, "拒收草稿").status_code == 409
        assert app.client.post(url, json={"submission_id": retry_id}).json() == accepted.json()
        assert app.send(conversation, "原消息", original_identity).json() == first
        done = app.history(conversation, "succeeded")
        assert len(done["messages"]) == 2
    else:
        assert app.send(conversation, "后续消息").status_code == 202
        assert app.client.post(url, json={"submission_id": retry_id}).status_code == 409
        app.history(conversation, "succeeded")
        assert app.client.post(url, json={"submission_id": retry_id}).status_code == 409
    assert len(app.calls) == 2
    assert all(not turn["can_retry"] for turn in app.history(conversation)["turns"])


@pytest.mark.parametrize("running", [False, True])
def test_cancel_stops_worker_before_unlocking(app: Harness, running: bool) -> None:
    """排队取消零调用，在途取消真实停止后解锁且不生成回答或重试。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
        running: 是否等待外部模型请求已在途后取消。
    """
    app.delay = 5
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "10"
    app.start(worker=running)
    if running:
        app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    accepted = app.send(conversation)
    assert accepted.status_code == 202, accepted.text
    turn = accepted.json()
    if running:
        deadline = time.monotonic() + 10
        while not app.calls and time.monotonic() < deadline:
            threading.Event().wait(0.02)
        assert len(app.calls) == 1, app.log_text()
    cancel_started = time.monotonic()
    cancelled = app.client.post(f"/api/conversations/{conversation}/cancel")
    assert cancelled.status_code == 202, cancelled.text
    assert cancelled.json()["status"] in {"cancelling", "cancelled"}
    if not running:
        app.worker()
    data = app.history(conversation, "cancelled")
    if running:
        assert time.monotonic() - cancel_started < 2, "不能等待模型延迟或超时来冒充在途取消"
    assert len(data["messages"]) == 1
    assert data["turns"][-1]["can_retry"] is False
    assert data["turns"][-1]["error_code"] is None
    assert len(app.calls) == int(running)
    assert app.client.post(f"/api/conversations/{conversation}/turns/{turn['id']}/retry", json={"submission_id": str(uuid4())}).status_code == 409
    repeated = app.client.post(f"/api/conversations/{conversation}/cancel")
    assert repeated.status_code == 202
    app.delay = 0
    assert app.send(conversation, "取消后的新消息").status_code == 202
    done = app.history(conversation, "succeeded")
    assert len(done["messages"]) == 3
    assert len(app.calls) == int(running) + 1
    if running:
        events = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
        turn_events = {line["event"] for line in events if line.get("turn_id") == turn["id"]}
        assert "turn_cancelled" in turn_events
        assert not turn_events & {"turn_completed", "turn_failed"}


def test_cancel_before_model_admission_starts_no_call(app: Harness) -> None:
    """取消先于模型准入提交时，Worker 不得在准备阶段结束后发出调用。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
    """
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("CREATE FUNCTION pause_preparation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='generating' THEN PERFORM pg_sleep(1); END IF; RETURN NEW; END $$")
        conn.execute("CREATE TRIGGER pause_preparation BEFORE INSERT ON temporary_fragments FOR EACH ROW EXECUTE FUNCTION pause_preparation()")
    conversation = app.create()
    assert app.send(conversation).status_code == 202
    app.worker()
    app.history(conversation, "running")
    response = app.client.post(f"/api/conversations/{conversation}/cancel")
    assert response.status_code == 202 and response.json()["status"] == "cancelling"
    assert app.send(conversation, "停止前必须拒收").status_code == 409
    data = app.history(conversation, "cancelled")
    assert len(data["messages"]) == 1
    assert app.calls == []


def test_simultaneous_retry_and_send_accept_only_one(app: Harness) -> None:
    """真实 HTTP 并发竞争只接收重试或新发送之一，不追加隐式历史分支。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
    """
    app.reply = {}
    app.start(worker=True)
    conversation = app.create()
    first = app.send(conversation).json()
    app.history(conversation, "failed")
    app.delay = 0.7
    barrier = threading.Barrier(2)

    def retry_request() -> httpx.Response:
        """同时放行主动重试请求。"""
        barrier.wait()
        return app.client.post(f"/api/conversations/{conversation}/turns/{first['id']}/retry", json={"submission_id": str(uuid4())})

    def send_request() -> httpx.Response:
        """同时放行新发送请求。"""
        barrier.wait()
        return app.send(conversation, "竞争新消息")

    with ThreadPoolExecutor(max_workers=2) as executor:
        retrying = executor.submit(retry_request)
        sending = executor.submit(send_request)
        responses = [retrying.result(), sending.result()]
    assert sorted(response.status_code for response in responses) == [202, 409]
    data = app.history(conversation, "failed")
    assert len(data["turns"]) == 2
    assert len(app.calls) == 2
    assert len(data["messages"]) == (1 if responses[0].status_code == 202 else 2)


def test_concurrent_retransmission_and_strict_identity_protocol(app: Harness) -> None:
    """并发重传只接收一条消息，不保留无身份的旧提交协议。

    Args:
        app: 真实 API、PG 与 Worker 测试环境。
    """
    app.start()
    conversation = app.create()
    identity = str(uuid4())
    with ThreadPoolExecutor(max_workers=4) as executor:
        responses = list(executor.map(lambda _: app.send(conversation, "同次发送", identity), range(4)))
    assert all(response.status_code == 202 for response in responses)
    assert all(response.json() == responses[0].json() for response in responses)
    assert len(app.history(conversation)["messages"]) == 1
    assert app.client.post(f"/api/conversations/{conversation}/messages", json={"content": "旧协议"}).status_code == 422
    assert app.calls == []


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


def test_long_ordinary_conversation_summarizes_with_source_ids_and_keeps_history(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="1800", FAULTLENS_MODEL_CONTEXT_TOKENS="2400",
                   FAULTLENS_MAX_CONTEXT_BYTES="100000", FAULTLENS_MAX_RESPONSE_BYTES="20000")
    summaries: list[dict[str, Any]] = []

    def reply(request: dict[str, Any]) -> dict[str, Any]:
        if not request.get("tools"):
            summaries.append(request)
            content = "User statements: Release 1.2 was corrected to 1.3; these are not observed evidence."
        else:
            content = "Acknowledged. " + "ordinary background detail " * 40
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}

    app.reply = reply
    app.start(worker=True)
    conversation = app.create()
    originals = []
    for index in range(12):
        text = "Release 1.2 deployed." if index == 0 else "Correction: release 1.3, not 1.2." if index == 1 else f"Continue ordinary discussion {index}."
        accepted = app.send(conversation, text)
        assert accepted.status_code == 202
        originals.append((accepted.json()["user_message_id"], text))
        history = app.history(conversation, "succeeded")

    assert summaries
    summary_request = json.dumps(summaries[0], ensure_ascii=False)
    assert originals[0][0] in summary_request and originals[1][0] in summary_request
    assert "Release 1.2 deployed." in summary_request and "Correction:" in summary_request
    latest_request = app.calls[-1]["body"]
    assert "Release 1.2 was corrected to 1.3" in json.dumps(latest_request)
    assert all(message.get("id") is None for message in latest_request["messages"])
    assert not any(message.get("content") == originals[0][1] for message in latest_request["messages"])
    assert [(message["id"], message["content"]) for message in history["messages"] if message["role"] == "user"] == originals
    calls = len(app.calls)
    assert app.history(conversation) == history
    assert len(app.calls) == calls


def test_summary_failure_preserves_history_and_fails_when_it_no_longer_fits(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="1800", FAULTLENS_MODEL_CONTEXT_TOKENS="2400",
                   FAULTLENS_MAX_CONTEXT_BYTES="100000", FAULTLENS_MAX_RESPONSE_BYTES="20000")
    summary_requests: list[dict[str, Any]] = []

    def reply(request: dict[str, Any]) -> dict[str, Any]:
        if not request.get("tools"):
            summary_requests.append(request)
            return {}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "ordinary detail " * 40}}]}

    app.reply = reply
    app.start(worker=True)
    conversation = app.create()
    accepted_ids = []
    for index in range(20):
        before = len(summary_requests)
        accepted = app.send(conversation, f"Original user statement {index}. " + "context detail " * 100)
        assert accepted.status_code == 202
        accepted_ids.append(accepted.json()["user_message_id"])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            history = app.history(conversation)
            if history["turns"] and history["turns"][-1]["status"] in {"succeeded", "failed"}:
                break
            threading.Event().wait(0.05)
        assert history["turns"][-1]["status"] in {"succeeded", "failed"}, app.log_text()
        if history["turns"][-1]["status"] == "failed":
            assert history["turns"][-1]["error_code"] == "context_compaction_failed"
            assert len(summary_requests) - before <= 2
            break
        if len(summary_requests) > before:
            outbound = app.calls[-1]["body"]["messages"]
            assert outbound[2]["content"].startswith("Original user statement 0.")
            assert not runtime_items(app.calls[-1]["body"], "conversation_summary")
    else:
        pytest.fail("Conversation should fail explicitly when original context and bounded summaries cannot fit")
    assert [message["id"] for message in history["messages"] if message["role"] == "user"] == accepted_ids
    assert app.history(conversation) == history


def test_worker_answer_context_and_refresh(app: Harness) -> None:
    """原生 Worker 实际调用模型，刷新只读，后续调用携带正式历史。"""
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "第一问").status_code == 202
    history = app.history(conversation, "succeeded")
    assert [(m["role"], m["content"], m["seq"]) for m in history["messages"]] == [("user", "第一问", 1), ("assistant", "模型审计回答", 2)]
    assert history["turns"][0]["assistant_message_id"] == history["messages"][1]["id"]
    assert history["turns"][0]["investigation_id"] is None
    assert history["active_investigation"] is None
    assert "不应展示的推理" not in json.dumps(history, ensure_ascii=False)
    assert len(app.calls) == 1
    call = app.calls[0]
    assert call["path"] == "/v1/chat/completions"
    assert call["authorization"] == "Bearer model-secret-test"
    assert call["body"] == chat_request([{"role": "user", "content": "第一问"}])
    assert call["body"]["messages"][0] == {"role": "system", "content": CORE_SYSTEM_PROMPT}
    assert app.history(conversation) == history
    assert len(app.calls) == 1
    app.reply["choices"][0]["message"]["content"] = "第二次模型回答"
    assert app.send(conversation, "第二问").status_code == 202
    updated = app.history(conversation, "succeeded")
    assert len(updated["messages"]) == 4
    second_request = app.calls[1]["body"]
    assert second_request["messages"][:2] == call["body"]["messages"][:2]
    assert second_request["messages"][2:] == [{"role": "user", "content": "第一问"}, {"role": "assistant", "content": "模型审计回答"}, {"role": "user", "content": "第二问"}]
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
    app.wait_for_worker_startup()
    conversation = app.create()
    started = time.monotonic()
    assert app.send(conversation).status_code == 202
    data = app.history(conversation, "failed")
    assert time.monotonic() - started < 4
    assert data["turns"][0]["error_code"] == "model_timeout"
    assert data["turns"][0]["error_message"] == "处理失败，未保存助手回答（model_timeout）"
    assert len(data["messages"]) == 1
    assert len(app.calls) == 1
    deadline = time.monotonic() + 2
    while True:
        failure_logs = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
        turn_events = [line for line in failure_logs if line.get("turn_id") == data["turns"][0]["id"]]
        outcome = next((line for line in turn_events if line["event"] in {"turn_failed", "turn_completed", "turn_cancelled"}), None)
        if outcome is not None or time.monotonic() >= deadline:
            break
        threading.Event().wait(0.05)
    assert outcome is not None and outcome["event"] == "turn_failed", turn_events
    assert outcome["error_code"] == "model_timeout"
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


def chat_request(history: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "model": "deepseek-flash", "messages": render_production_request(history),
        "tools": [ASK_USER_TOOL, READ_CONTEXT_TOOL], "tool_choice": "auto", "stream": True,
        "thinking": {"type": "disabled"}, "max_tokens": 128,
    }


@pytest.mark.parametrize("content", ["Hello world", "🙂🚀"])
@pytest.mark.parametrize("offset,status", [(0, "succeeded"), (-1, "failed")])
def test_token_boundary_before_http(app: Harness, content: str, offset: int, status: str) -> None:
    """Count the full local wire request and reserve; one token over must not call."""
    counter = load_tokenizer(app.env["FAULTLENS_TOKENIZER_PATH"])
    estimated = counter.estimate(chat_request([{"role": "user", "content": content}]))
    limit = estimated + int(app.env["FAULTLENS_TOKEN_RESERVE"]) + offset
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


@pytest.mark.parametrize("offset,status", [(0, "succeeded"), (-1, "failed")])
def test_history_token_boundary_without_truncation(app: Harness, offset: int, status: str) -> None:
    """Reject a second request one token over the limit without deleting history."""
    history = [
        {"role": "user", "content": "第一问"},
        {"role": "assistant", "content": "模型审计回答"},
        {"role": "user", "content": "第二问"},
    ]
    expected = chat_request(history)
    counter = load_tokenizer(app.env["FAULTLENS_TOKENIZER_PATH"])
    limit = counter.estimate(expected) + int(app.env["FAULTLENS_TOKEN_RESERVE"]) + offset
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
        assert app.calls[1]["body"] == expected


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


@pytest.mark.parametrize("artifact", ["missing", "tokenizer.json"])
def test_tokenizer_data_failure_prevents_startup(app: Harness, tmp_path: Path, artifact: str) -> None:
    """缺失或错摘要的固定 V4.1 词表不能启动，不联网、不回显原文。

    Args:
        app: 隔离的产品测试环境。
        tmp_path: 本用例的临时目录。
        artifact: 缺失工件标记或待破坏摘要的 JSON 名称。
    """
    destination = tmp_path / "broken-tokenizer"
    destination.mkdir()
    if artifact != "missing":
        for name in ("tokenizer.json",):
            data = (Path(app.env["FAULTLENS_TOKENIZER_PATH"]) / name).read_bytes()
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
    assert estimate["token_count_method"] == "estimated_deepseek_v41_text_tools_reference_v1"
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
    body = json.dumps({"content": content, "submission_id": str(uuid4())}).encode()
    response = app.client.post(f"/api/conversations/{conversation}/messages", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert app.history(conversation)["messages"] == []
    assert app.history(conversation)["turns"] == []
    assert app.calls == []


def test_complete_response_and_reasoning_saved_in_success_transaction(app: Harness) -> None:
    """用提交约束检查完整响应与助手消息同事务，业务验收仍只通过 HTTP。"""
    app.reply["choices"][0]["message"]["content"] = "  模型审计回答\n"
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


def test_conversation_turn_delivers_question_without_second_job(app: Harness) -> None:
    question = "哪个集群出现错误？"
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [{
            "id": "same-turn-question", "type": "function", "function": {
                "name": "ask_user", "arguments": json.dumps({
                    "question": question,
                    "missing_information_significance": "集群范围决定查询目标。",
                }),
            },
        }],
    }}]}]
    app.start(worker=True)
    conversation = app.create()
    accepted = app.send(conversation, "调查服务错误")
    assert accepted.status_code == 202, accepted.text
    history = app.history(conversation, "handed_off")
    assert [(item["role"], item["content"]) for item in history["messages"]] == [
        ("user", "调查服务错误"), ("assistant", question),
    ]
    turn, = history["turns"]
    assert turn["id"] == accepted.json()["id"]
    assert turn["assistant_message_id"] == history["messages"][1]["id"]
    investigation = turn["investigation_id"]
    assert history["active_investigation"] == {"id": investigation, "status": "running", "waiting_question": None}
    assert turn["result_type"] == "handoff" and turn["report_id"] is None
    response = app.client.get(f"/api/investigations/{investigation}")
    assert response.status_code == 200, response.text
    detail = response.json()
    assert detail["status"] == "running" and detail["display_name"] == question
    assert detail["report"] is None and not detail["report_available"]
    assert detail["turns"] == [{
        "id": turn["id"], "result_type": "handoff", "user_message_id": turn["user_message_id"],
        "assistant_message_id": turn["assistant_message_id"], "assistant_content": question,
        "error_code": None, "error_message": None,
    }]
    for payload in (response.text, json.dumps(history, ensure_ascii=False)):
        assert "question_receipt" not in payload and "same-turn-question" not in payload
        assert "集群范围决定查询目标。" not in payload
    request, = app.calls
    assert {tool["function"]["name"] for tool in request["body"]["tools"]} >= {"ask_user"}
    assert "create_investigation" not in {tool["function"]["name"] for tool in request["body"]["tools"]}
    # Queue and checkpoint ownership are durable invariants without an HTTP read model.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
        assert conn.execute("SELECT result_type FROM investigation_turns WHERE investigation_id=%s AND turn_id=%s",
                            (investigation, turn["id"])).fetchone() == ("handoff",)
        checkpoint, = conn.execute("SELECT turn_checkpoint FROM turns WHERE id=%s", (turn["id"],)).fetchone()
    receipt = json.loads(checkpoint[-2]["content"])
    assert checkpoint[-2]["tool_call_id"] == receipt["call_id"] == "same-turn-question"
    assert receipt["question"] == question
    assert receipt["missing_information_significance"] == "集群范围决定查询目标。"
    UUID(receipt["question_id"])
    assert not app.reply_overflow


@pytest.mark.parametrize("name,arguments,error", [
    ("create_investigation", {"question": "哪项服务？", "scope": "用户陈述"}, "unsupported_tool_call"),
    ("ask_user", {"question": " ", "missing_information_significance": "需要限定范围。"}, "invalid_tool_arguments"),
])
def test_conversation_turn_rejects_unadmitted_tool_without_extra_model_call(
    app: Harness, name: str, arguments: dict[str, Any], error: str,
) -> None:
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": [{"id": "unadmitted-call", "type": "function", "function": {
            "name": name, "arguments": json.dumps(arguments),
        }}],
    }}]}]
    app.start(worker=True)
    conversation = app.create()
    accepted = app.send(conversation, "请检查")
    assert accepted.status_code == 202
    history = app.history(conversation, "failed")
    turn, = history["turns"]
    assert turn["id"] == accepted.json()["id"]
    assert turn["error_code"] == error
    assert turn["can_retry"] and turn["assistant_message_id"] is None
    assert history["active_investigation"] is None
    assert len(history["messages"]) == len(app.calls) == 1
    assert not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]


@pytest.mark.parametrize("own_source", [True, False], ids=["own-original", "foreign-original"])
def test_conversation_turn_reads_scoped_original_and_delivers_report(app: Harness, own_source: bool) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start(worker=True)
    conversation = app.create()
    source_conversation = conversation if own_source else app.create()
    accepted = app.send(source_conversation, "先前陈述：队列延迟 20 秒")
    assert accepted.status_code == 202, accepted.text
    source_id = accepted.json()["user_message_id"]
    app.history(source_conversation, "succeeded")
    report = "## 会话材料核查\n用户陈述不构成现场证据，原因仍未知。"
    read = {"id": "scoped-original", "type": "function", "function": {"name": "read_context_message",
            "arguments": json.dumps({"message_id": source_id, "offset": 0})}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
    ]
    accepted = app.send(conversation, f"请核查原始材料 {source_id} 并说明局限")
    assert accepted.status_code == 202, accepted.text
    data = app.history(conversation, "handed_off")
    turn = data["turns"][-1]
    assert turn["id"] == accepted.json()["id"]
    assert turn["result_type"] == "report" and turn["report_id"] is None
    assert data["messages"][-1]["content"] == report
    investigation = data["active_investigation"]
    assert investigation["status"] == "completed"
    assert investigation["id"] == turn["investigation_id"]
    detail = app.client.get(f"/api/investigations/{investigation['id']}")
    assert detail.status_code == 200, detail.text
    body = detail.json()
    assert body["status"] == "completed" and body["display_name"] == "会话材料核查"
    assert body["report"] == report and body["report_available"] and body["report_id"] is None
    assert body["turns"] == [{
        "id": turn["id"], "result_type": "report", "user_message_id": turn["user_message_id"],
        "assistant_message_id": turn["assistant_message_id"], "assistant_content": report,
        "error_code": None, "error_message": None,
    }]
    assert body["tool_calls"] == [] and body["evidence"] == []
    assert "scoped-original" not in detail.text and "reasoning_content" not in detail.text
    assert app.client.get(f"/api/investigations/{uuid4()}").status_code == 404
    assert len(app.calls) == 3 and not app.reply_overflow
    second_round = app.calls[-1]["body"]
    assert {schema["function"]["name"] for schema in second_round["tools"]} == {"ask_user", "read_context_message"}
    assistant, result = second_round["messages"][-2:]
    assert assistant == {"role": "assistant", "content": None, "tool_calls": [read]}
    assert result["role"] == "tool" and result["tool_call_id"] == read["id"]
    payload = json.loads(result["content"])
    if own_source:
        assert payload == {"message_id": source_id, "source": "user", "content": "先前陈述：队列延迟 20 秒",
                           "offset": 0, "next_offset": None, "complete": True, "kind": "original_message"}
    else:
        assert payload == {"message_id": source_id, "status": "unavailable"}
        assert "先前陈述：队列延迟 20 秒" not in json.dumps(second_round, ensure_ascii=False)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs ORDER BY id").fetchall() == [
            ("faultlens.answer",), ("faultlens.answer",),
        ]
        assert conn.execute("SELECT result_type FROM investigation_turns WHERE investigation_id=%s AND turn_id=%s",
                            (investigation["id"], turn["id"])).fetchone() == ("report",)


def test_conversation_turn_caps_tools_and_compensates_once(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768")
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, "检查用户陈述：队列延迟 20 秒")
    source_id = accepted.json()["user_message_id"]
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": f"read-{index}", "type": "function", "function": {"name": "read_context_message",
                "arguments": json.dumps({"message_id": source_id, "offset": 0})},
        }]}}]} for index in range(1, 30)
    ]
    report = "用户报告队列延迟，仍需核查延迟指标。"
    app.replies.extend([
        {"choices": [{"finish_reason": "length", "message": {"role": "assistant", "content": "截断正文"}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
    ])
    app.worker()
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == accepted.json()["id"]
    assert history["messages"][-1]["content"] == report
    assert history["active_investigation"]["status"] == "running"
    assert len(app.calls) == 31 and not app.reply_overflow
    assert all(call["body"]["tools"] for call in app.calls[:29])
    final_round, compensation = [call["body"] for call in app.calls[29:]]
    for request in (final_round, compensation):
        assert request["tools"] == []
        assert not any(message["role"] == "tool" or message.get("tool_calls") for message in request["messages"])
        history_item, = runtime_items(request, "turn_tool_history")
        assert history_item["data"][-1]["tool_call_id"] == "read-29"
        assert json.loads(history_item["data"][-1]["content"])["source"] == "user"
        assert request["messages"][-1] == {"role": "user", "content": "检查用户陈述：队列延迟 20 秒"}
    assert "final investigation report" in final_round["messages"][1]["content"]
    assert "brief handoff" in compensation["messages"][1]["content"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
        model_turn, checkpoint = conn.execute("SELECT model_turn,turn_checkpoint FROM turns WHERE id=%s",
                                             (turn["id"],)).fetchone()
    assert model_turn == 30
    assert checkpoint[-2]["role"] == "tool" and checkpoint[-2]["tool_call_id"] == "read-29"
    assert checkpoint[-1] == {"role": "assistant", "content": report}
    assert "brief handoff" not in json.dumps(checkpoint) and "final investigation report" not in json.dumps(checkpoint)
    assert "截断正文" not in json.dumps(checkpoint, ensure_ascii=False)


def test_investigation_persists_ask_user_and_stops_model_calls(app: Harness) -> None:
    """The still-supported independent POST exposes its durable legacy question and resume."""
    ask = {"id": "ask-user", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "哪个集群出现错误？", "missing_information_significance": "集群范围决定查询目标，不提供会导致证据无法关联。"})}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [ask]}}]},
    ]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start()
    accepted = app.client.post("/api/investigations", json={"question": "调查服务错误", "submission_id": str(uuid4())})
    assert accepted.status_code == 202, accepted.text
    identifier = accepted.json()["id"]
    assert app.client.get(f"/api/investigations/{identifier}").json()["status"] == "queued"
    assert app.calls == []
    app.worker()
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        if detail["status"] == "waiting_user":
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "waiting_user", json.dumps(detail) + "\\n" + app.log_text()
    assert detail["waiting_question"]["question"] == "哪个集群出现错误？"
    assert detail["waiting_question"]["missing_information_significance"] == "集群范围决定查询目标，不提供会导致证据无法关联。"
    progress = next(item for item in detail["responsiveness"] if item["call_id"] == "ask-user")
    assert progress["rationale"] and progress["observation"] and progress["next_step"]
    assert "等待你的回答" in progress["next_step"]
    question_id = detail["waiting_question"]["id"]
    assert len(app.calls) == 1
    stale = app.client.post(f"/api/investigations/{identifier}/answer", json={"question_id": str(uuid4()), "answer": "cluster-a"})
    assert stale.status_code == 409
    report = {"coverage": "用户补充了集群", "certainty": "inconclusive", "conclusion": "集群范围已明确但仍缺少现场证据", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少现场观测材料"], "recommendations": ["采集相关指标"], "risks": ["不构成根因确认"], "recovery_status": "未验证"}
    submit = {"id": "resume-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [submit]}}]}]
    resumed = app.client.post(f"/api/investigations/{identifier}/answer", json={"question_id": question_id, "answer": "cluster-a"})
    assert resumed.status_code == 202
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
    assert detail["report"] == report
    assert set(detail) == {
        "id", "conversation_id", "source_message_id", "status", "waiting_question", "failure_code", "failure_message",
        "draft", "report_id", "report", "report_available", "report_unavailable_reason", "related_investigations",
        "tool_calls", "responsiveness", "evidence",
    }
    assert detail["report_id"] and detail["report_available"] and detail["report_unavailable_reason"] is None
    resumed_messages = app.calls[-1]["body"]["messages"]
    assert resumed_messages[-2]["role"] == "tool" and resumed_messages[-2]["tool_call_id"] == "ask-user"
    assert json.loads(resumed_messages[-2]["content"])["status"] == "answered"
    assert resumed_messages[-1] == {"role": "user", "content": "cluster-a"}
    assert len(app.calls) == 2
    assert app.client.get("/api/conversations").json()["conversations"] == []


def test_investigation_context_compacts_between_completed_batches_not_while_waiting(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="4000", FAULTLENS_MODEL_CONTEXT_TOKENS="4200",
                   FAULTLENS_MAX_CONTEXT_BYTES="100000", FAULTLENS_MAX_RESPONSE_BYTES="20000")
    summaries: list[dict[str, Any]] = []
    counter = 0

    def reply(request: dict[str, Any]) -> dict[str, Any]:
        nonlocal counter
        if not request.get("tools"):
            summaries.append(request)
            return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "User statements and corrections retained; no observed evidence."}}]}
        counter += 1
        ask = {"id": f"ask-context-{counter}", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Please clarify scope. " + "Known background remains uncertain. " * 30, "missing_information_significance": "Scope determines what can be investigated."})}}
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [ask]}}]}

    app.reply = reply
    app.start(worker=True)
    response = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "Investigate this exact independent anchor."})
    assert response.status_code == 202, response.text
    identifier = response.json()["id"]
    for index in range(10):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{identifier}").json()
            if detail["status"] in {"waiting_user", "failed"}:
                break
            threading.Event().wait(0.05)
        assert detail["status"] == "waiting_user", str(detail) + "\\n" + app.log_text()
        before = len(app.calls)
        assert app.client.get(f"/api/investigations/{identifier}").json() == detail
        assert len(app.calls) == before, "Waiting and reading must not generate summaries"
        if index == 9:
            break
        answer = app.client.post(f"/api/investigations/{identifier}/answer", json={"question_id": detail["waiting_question"]["id"], "answer": f"User correction {index}: " + "scope detail provided by user " * 35})
        assert answer.status_code == 202
    assert summaries
    assert all(not request["tools"] for request in summaries)
    assert "Investigate this exact independent anchor." in json.dumps(app.calls[-1]["body"])


@pytest.mark.parametrize(("case", "error_code"), [
    ("single", None),
    ("multiple", "unsupported_tool_call"),
    ("other-tool", "unsupported_tool_call"),
    ("blank-scope", "invalid_investigation_tool_arguments"),
], ids=["single", "multiple", "other-tool", "blank-scope"])
def test_legacy_handoff_keeps_one_independent_investigation(app: Harness, case: str, error_code: str | None) -> None:
    """Accept one legacy handoff and reject incompatible tool requests before queuing."""
    create = {"id": "legacy-handoff", "type": "function", "function": {
        "name": "another_tool" if case == "other-tool" else "create_investigation",
        "arguments": json.dumps({"question": "Why is the service slow?", "scope": "  " if case == "blank-scope" else "User report only"}),
    }}
    calls = [create, {**create, "id": "second-legacy-handoff"}] if case == "multiple" else [create]
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": calls,
    }}]}]
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, "Why is the service slow?")
    assert accepted.status_code == 202
    if error_code is None:
        # Guard the legacy executor's durable input, not the new prompt envelope.
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("""CREATE FUNCTION require_handoff_source() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.model_context->0->>'id' IS DISTINCT FROM NEW.source_message_id::text
                    OR NEW.model_context->0->>'role' IS DISTINCT FROM 'user' THEN
                        RAISE EXCEPTION 'legacy model context lost its original source';
                    END IF;
                    RETURN NEW;
                END $$""")
            conn.execute("CREATE TRIGGER require_handoff_source BEFORE INSERT ON investigations FOR EACH ROW EXECUTE FUNCTION require_handoff_source()")
    app.worker('''
from procrastinate import App
from faultlens import worker
original = App.run_worker_async
async def conversation_only(self, **kwargs):
    return await original(self, **dict(kwargs, queues=["conversations"], wait=False))
App.run_worker_async = conversation_only
worker.main()
''')
    assert app.processes[-1].wait(timeout=20) == 0
    assert len(app.calls) == 1
    assert app.calls[0]["body"]["tools"] == [CREATE_INVESTIGATION_TOOL]

    if error_code is not None:
        rejected = app.history(conversation, "failed")
        assert rejected["turns"][0]["error_code"] == error_code
        assert rejected["turns"][0]["investigation_id"] is None
        assert rejected["active_investigation"] is None
        return
    history = app.history(conversation, "handed_off")
    identifier = history["turns"][0]["investigation_id"]
    assert identifier is not None
    assert history["active_investigation"]["id"] == identifier
    assert history["turns"][0]["assistant_message_id"] is None
    assert history["turns"][0]["observation"] == "调查已可靠排队。"
    assert [message["role"] for message in history["messages"]] == ["user"]
    investigation = app.client.get(f"/api/investigations/{identifier}")
    assert investigation.status_code == 200
    assert investigation.json()["status"] == "queued"
    # The legacy enqueue can commit before Harness returns; handed_off alone
    # does not prove that the originating job delivered its ReAct checkpoint.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        job_status, model_turn, checkpoint = conn.execute(
            "SELECT j.status, t.model_turn, t.turn_checkpoint "
            "FROM turns t JOIN procrastinate_jobs j ON j.id=t.job_id WHERE t.id=%s",
            (history["turns"][0]["id"],),
        ).fetchone()
    assert job_status == "succeeded", app.log_text()
    assert model_turn == 1
    receipt = checkpoint[-1]
    assert receipt["role"] == "tool"
    assert receipt["tool_call_id"] == "legacy-handoff"
    assert json.loads(receipt["content"]) == {"investigation_id": identifier, "status": "queued"}


def test_chat_handoff_creates_one_linked_investigation_report(app: Harness) -> None:
    """真实会话经受控工具交接后，Worker 保存同一份不确定正式报告。"""
    create_id = str(uuid4())
    create = {"id": create_id, "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "为何服务变慢？", "scope": "没有现场观测材料"})}}
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少观测材料"], "recommendations": ["补充相关时间范围的指标与日志"], "risks": ["不构成根因确认"], "recovery_status": "未验证"}
    submit = {"id": "call-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [submit]}}]},
    ]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为什么变慢？").status_code == 202
    history = app.history(conversation, "handed_off")
    investigation_id = history["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    else:
        pytest.fail("调查未进入终态 " + json.dumps(detail))
    assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
    assert detail["report"]["conclusion"] == report["conclusion"]
    assert detail["report_id"] == app.history(conversation, "handed_off")["turns"][0]["report_id"]
    assert len(history["messages"]) == 1
    assert len(app.calls) == 2
    assert app.calls[0]["body"]["tools"] == [CREATE_INVESTIGATION_TOOL]
    assert {tool["function"]["name"] for tool in app.calls[1]["body"]["tools"]} == {"tcp_tls_check", "http_health_check", "ask_user", "submit_report", "read_context_message"}



def test_handoff_repairs_a_prose_only_investigation_response(app: Harness) -> None:
    create = {"id": str(uuid4()), "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "为何服务变慢？", "scope": "没有现场观测材料"})}}
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "仍需更多证据", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少观测材料"], "recommendations": ["补充观测材料"], "risks": ["不构成根因确认"], "recovery_status": "未验证"}
    submit = {"id": "call-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "目前还需要总结。"}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [submit]}}]},
    ]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为什么变慢？").status_code == 202
    history = app.history(conversation, "handed_off")
    investigation_id = history["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", json.dumps(detail) + f" calls={len(app.calls)} overflow={app.reply_overflow} toolsets={[[tool['function']['name'] for tool in call['body'].get('tools', [])] for call in app.calls]}"
    assert detail["report"]["conclusion"] == report["conclusion"]
    assert len(app.calls) == 3
    assert [tool["function"]["name"] for tool in app.calls[2]["body"]["tools"]] == ["ask_user", "submit_report", "read_context_message"]
    assert app.reply_overflow is False


def test_handoff_fails_after_one_prose_report_repair(app: Harness) -> None:
    create = {"id": str(uuid4()), "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "为何服务变慢？", "scope": "没有现场观测材料"})}}
    prose = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "仍未提交工具报告。"}}]}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        prose,
        prose,
    ]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为什么变慢？").status_code == 202
    history = app.history(conversation, "handed_off")
    investigation_id = history["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"failed", "completed_conclusive", "completed_inconclusive"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "failed", json.dumps(detail) + "\\n" + app.log_text()
    assert detail["failure_code"] == "missing_agent_report"
    assert len(app.calls) == 3
    first, repair = (call["body"] for call in app.calls[1:])
    assert first["messages"][:2] == repair["messages"][:2]
    assert runtime_items(first, "report_missing") == []
    assert runtime_items(repair, "report_missing")[0]["data"] == {"status": "missing"}
    assert repair["messages"][-2]["content"] == "仍未提交工具报告。"
    assert {"tcp_tls_check", "http_health_check"}.isdisjoint(
        tool["function"]["name"] for tool in repair["tools"]
    )
    assert app.reply_overflow is False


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


def test_context_read_tool_schema_is_accepted_by_the_configured_token_profile() -> None:
    from faultlens.context import READ_CONTEXT_TOOL
    from faultlens.investigations import ASK_USER_TOOL, PROMETHEUS_TOOLS, LOKI_TOOLS, TEMPO_TOOLS, SUBMIT_REPORT_TOOL
    from faultlens.tokens import load_tokenizer

    tools = [*PROMETHEUS_TOOLS, *LOKI_TOOLS, *TEMPO_TOOLS, ASK_USER_TOOL, SUBMIT_REPORT_TOOL, READ_CONTEXT_TOOL]
    request = {
        "model": "deepseek-flash",
        "messages": [
            {"role": "system", "content": "Investigation."},
            {"role": "user", "content": "Investigate using original sources."},
        ],
        "tools": tools,
        "tool_choice": "auto",
        "stream": True,
        "thinking": {"type": "disabled"},
        "max_tokens": 128,
    }

    counter = load_tokenizer("D:/Repo/FaultLens/.local/deepseek-v41")
    assert counter.estimate(request) > 0


def test_investigation_can_explicitly_read_a_scoped_original_message(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    original_id: str | None = None
    read_issued = False

    def reply(request: dict[str, Any]) -> dict[str, Any]:
        nonlocal read_issued
        names = {tool["function"]["name"] for tool in request.get("tools", [])}
        if names == {CREATE_INVESTIGATION_TOOL["function"]["name"]}:
            latest_user = next(message["content"] for message in reversed(request["messages"]) if message.get("role") == "user")
            if latest_user.startswith("Investigate"):
                call = {"id": "create-source-read", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "Investigate original context", "scope": "conversation source"})}}
                return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [call]}}]}
            return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Acknowledged."}}]}
        if "read_context_message" in names and not read_issued:
            read_issued = True
            call = {"id": "read-original", "type": "function", "function": {"name": "read_context_message", "arguments": json.dumps({"message_id": original_id, "offset": 0})}}
            return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [call]}}]}
        report = {"coverage": "One original user statement", "certainty": "inconclusive", "conclusion": "Original user statement was explicitly read; no observed evidence", "evidence": [], "alternatives": ["unknown"], "gaps": ["no observation"], "recommendations": ["collect observations"], "risks": ["user statement is not field evidence"], "recovery_status": "not verified"}
        call = {"id": "submit-source-read", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [call]}}]}

    app.reply = reply
    app.start(worker=True)
    conversation = app.create()
    first = app.send(conversation, "Original source says release 1.3 was deployed.")
    assert first.status_code == 202
    original_id = first.json()["user_message_id"]
    app.history(conversation, "succeeded")
    assert app.send(conversation, "Investigate using the original source only.").status_code == 202
    handed = app.history(conversation, "handed_off")
    investigation_id = handed["turns"][-1]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    failures = [json.loads(line) for line in app.log_text().splitlines() if '"event": "investigation_failed"' in line]
    assert detail["status"] == "completed_inconclusive", (detail.get("failure_code"), [(event.get("error_code"), event.get("exception_type"), [(frame.get("file"), frame.get("line"), frame.get("function")) for frame in event.get("stack", [])[:8]]) for event in failures])
    read_result = json.loads(app.calls[-1]["body"]["messages"][-1]["content"])
    assert read_result["message_id"] == original_id
    assert read_result["source"] == "user"
    assert read_result["content"] == "Original source says release 1.3 was deployed."
    assert read_result["complete"] is True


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


def test_message_without_open_investigation_is_ordinary_turn(app: Harness) -> None:
    """没有开放调查时，普通提交仍进入会话 Worker。"""
    app.start(worker=True)
    conversation = app.create()
    response = app.send(conversation, "请总结当前情况")
    assert response.status_code == 202, response.text
    history = app.history(conversation, "succeeded")
    assert history["messages"][-1]["content"] == "模型审计回答"
    assert len(history["turns"]) == 1
    assert history["turns"][0]["investigation_id"] is None
    assert history["supplements"] == []
    assert len(app.calls) == 1


@pytest.mark.parametrize("stale_question", [False, True])
@pytest.mark.parametrize("rollback_answer", [False, True])
def test_waiting_question_can_be_answered_through_conversation_and_resume_original_investigation(app: Harness, stale_question: bool, rollback_answer: bool) -> None:
    """普通输入回答持久问题，并由真实队列继续同一调查。"""
    def tool(name: str, identity: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": identity, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]}}]}

    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.replies = [
        tool("create_investigation", "create-wait", {"question": "发布后为何变慢？", "scope": "用户背景"}),
        tool("ask_user", "ask-release", {"question": "发布发生在几点？", "missing_information_significance": "用于限定观测时间范围"}),
        tool("submit_report", "report-answer", {"coverage": "用户提供的发布背景", "certainty": "inconclusive", "conclusion": "发布在14点，尚缺现场观测", "evidence": [], "alternatives": ["其他原因"], "gaps": ["缺少观测"], "recommendations": ["查询指标"], "risks": ["用户陈述不构成证据"], "recovery_status": "未验证"}),
    ]
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "发布后服务慢").status_code == 202
    investigation_id = app.history(conversation, "handed_off")["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] == "waiting_user":
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "waiting_user", detail
    assert detail["waiting_question"]["question"] == "发布发生在几点？"
    assert detail["waiting_question"]["missing_information_significance"] == "用于限定观测时间范围"
    assert app.history(conversation)["active_investigation"]["waiting_question"] == detail["waiting_question"]
    if stale_question:
        assert app.replies is not None
        app.replies.insert(0, {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "另一会话仍能使用执行名额"}}]})
        other = app.create()
        assert app.send(other, "另一个普通问题").status_code == 202
        assert app.history(other, "succeeded")["messages"][-1]["content"] == "另一会话仍能使用执行名额"
        assert app.client.get(f"/api/investigations/{investigation_id}").json()["status"] == "waiting_user"
    calls_before_answer = len(app.calls)
    threading.Event().wait(0.2)
    assert len(app.calls) == calls_before_answer, "等待期间不得调用模型或压缩"
    original_question_id = str(uuid4()) if stale_question else detail["waiting_question"]["id"]
    answer_body = {"content": "发布在14点", "submission_id": str(uuid4()), "question_id": original_question_id, "investigation_id": investigation_id}
    if rollback_answer:
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("CREATE FUNCTION reject_answer_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.status='waiting_user' AND NEW.status='queued' THEN RAISE EXCEPTION 'fixture rollback'; END IF; RETURN NEW; END $$")
            conn.execute("CREATE CONSTRAINT TRIGGER reject_answer_commit AFTER UPDATE ON investigations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_answer_commit()")
        rejected = app.client.post(f"/api/conversations/{conversation}/messages", json=answer_body)
        assert rejected.status_code == 503, rejected.text
        rolled_back = app.history(conversation)
        assert rolled_back["active_investigation"]["status"] == "waiting_user"
        assert rolled_back["supplements"] == []
        assert all(message["content"] != "发布在14点" for message in rolled_back["messages"])
        # A rolled-back real defer must not wake the Worker or consume another response.
        threading.Event().wait(0.2)
        assert len(app.calls) == calls_before_answer
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("DROP TRIGGER reject_answer_commit ON investigations")
            conn.execute("DROP FUNCTION reject_answer_commit()")
    received = app.client.post(f"/api/conversations/{conversation}/messages", json=answer_body)
    assert received.status_code == 202, received.text
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", detail
    history = app.history(conversation)
    assert len(history["turns"]) == 1
    assert history["messages"][-1]["content"] == "发布在14点"
    assert history["messages"][-1]["investigation_id"] == investigation_id
    assert history["supplements"][0]["status"] == "included"
    answer_result = next(json.loads(item["content"]) for item in app.calls[-1]["body"]["messages"] if item.get("tool_call_id") == "ask-release")
    assert answer_result["status"] == ("supplement_received" if stale_question else "answered")
    assert answer_result["submitted_question_id"] == original_question_id
    assert not app.reply_overflow


def test_message_during_open_investigation_is_pending_supplement(app: Harness) -> None:
    """开放调查接收可幂等补充输入且不创建普通 turn。"""
    create = {"id": "create", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "为何服务变慢？", "scope": "没有现场观测材料"})}}
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少观测材料"], "recommendations": ["补充相关时间范围的指标与日志"], "risks": ["不构成根因确认"], "recovery_status": "未验证"}
    submit = {"id": "report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [submit]}}]},
    ]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为什么变慢？").status_code == 202
    initial = app.history(conversation, "handed_off")
    investigation_id = initial["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\\n" + app.log_text()
    with psycopg.connect(DSN + f" options='-c search_path={app.schema}'") as conn:
        conn.execute("UPDATE investigations SET status='running' WHERE id=%s", (investigation_id,))
    identity = str(uuid4())
    response = app.send(conversation, "请注意 14:00 开始出现超时", identity)
    assert response.status_code == 202, response.text
    accepted = response.json()
    assert accepted == {"status": "pending_supplement", "user_message_id": accepted["user_message_id"], "investigation_id": str(investigation_id)}
    assert app.send(conversation, "请注意 14:00 开始出现超时", identity).json() == accepted
    assert app.send(conversation, "再补充一个新情况", str(uuid4())).status_code == 409
    conflict = app.send(conversation, "冲突内容", identity)
    assert conflict.status_code == 409
    updated = app.history(conversation)
    assert len(updated["turns"]) == 1
    assert len(updated["messages"]) == 2
    assert updated["messages"][-1]["content"] == "请注意 14:00 开始出现超时"
    assert updated["messages"][-1]["investigation_id"] == str(investigation_id)
    assert updated["supplements"][0]["status"] == "pending_supplement"
    assert len(app.calls) == 2
def test_agent_service_ranking_is_delivered_with_report_in_session_and_detail(app: Harness) -> None:
    """One Agent submission preserves ordered service hypotheses in the formal report."""
    report = {
        "coverage": "用户提供的服务异常描述，尚无现场观测",
        "certainty": "inconclusive", "conclusion": "候选原因尚未确认",
        "evidence": [], "alternatives": ["其他服务也可能受影响"],
        "gaps": ["缺少现场观测"], "recommendations": ["核对候选服务指标"],
        "risks": ["排名是假设而非确定根因"], "recovery_status": "未验证",
        "service_ranking": ["checkoutservice", "paymentservice", "frontend"],
        "recovery_judgment": {"criterion_source": "用户描述", "scope": "相关服务", "status": "insufficient", "evidence": []},
    }
    create = {"id": "create-ranked", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务为何异常？", "scope": "用户描述"})}}
    submit = {"id": "submit-ranked", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [submit]}}]},
    ]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为何异常？").status_code == 202
    identifier = app.history(conversation, "handed_off")["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\n" + "\n".join(line for line in app.log_text().splitlines() if 'investigation_failed' in line)
    assert detail["report"] == report
    session = app.history(conversation)
    assert session["turns"][0]["report_id"] == detail["report_id"]
    # Session references and investigation detail must read the same formal source.
    app.replies = [{"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "这是尚未确认的服务排名"}}]}]
    assert app.send(conversation, "解释这份报告", reference_ids=[identifier]).status_code == 202
    session = app.history(conversation, "succeeded")
    reference = session["messages"][-2]["references"][0]
    assert reference["report_id"] == detail["report_id"]
    assert reference["report"] == report
    assert len(app.calls) == 3
    assert not app.reply_overflow


@pytest.mark.parametrize("repair_valid", [True, False])
@pytest.mark.parametrize("omit_recovery_status", [False, True, "ranking-string", "ranking-null", "ranking-object", "ranking-blank", "ranking-number", "ranking-duplicate"])
def test_invalid_investigation_report_gets_one_agent_repair(app: Harness, repair_valid: bool, omit_recovery_status: bool | str) -> None:
    """无效报告只允许 Agent 修正一次，不新增观测或由程序补报告。"""
    create = {"id": "create", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务慢", "scope": "无观测"})}}
    bad = {"coverage": "无观测", "certainty": "maybe", "conclusion": "未知", "evidence": [], "alternatives": [], "gaps": [], "recommendations": [], "risks": [], "recovery_status": "未验证"}
    good = {"coverage": "无现场材料", "certainty": "inconclusive", "conclusion": "信息不足", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["无指标"], "recommendations": ["补充指标"], "risks": ["不构成根因"], "recovery_status": "未验证"}
    incomplete = {key: value for key, value in good.items() if key != "recovery_status"}
    invalid = incomplete if omit_recovery_status else bad
    if isinstance(omit_recovery_status, str):
        rankings = {
            "ranking-string": "checkoutservice,paymentservice",
            "ranking-null": None,
            "ranking-object": [{"service": "checkoutservice", "rank": 1}],
            "ranking-blank": ["checkoutservice", "  "],
            "ranking-number": ["checkoutservice", 2],
            "ranking-duplicate": ["checkoutservice", "checkoutservice"],
        }
        invalid = {**good, "service_ranking": rankings[omit_recovery_status]}
    first = {"id": "report-1", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(invalid)}}
    second = {"id": "report-2", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(good if repair_valid else invalid)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [first]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [second]}}]},
    ]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, "服务为何变慢？").status_code == 202
    history = app.history(conversation, "handed_off")
    identifier = history["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert len(app.calls) == 3
    result = app.calls[2]["body"]["messages"][-1]
    assert result["role"] == "tool"
    assert json.loads(result["content"])["error_code"] == "report_validation_failed"
    assert app.calls[2]["body"]["messages"][:2] == app.calls[1]["body"]["messages"][:2]
    if repair_valid:
        assert detail["status"] == "completed_inconclusive"
        assert detail["report"]["conclusion"] == good["conclusion"]
        assert detail["report"]["recovery_status"] == good["recovery_status"]
    else:
        assert detail["status"] == "failed"
        assert detail["report_id"] is None
        assert detail["draft"] == invalid
        assert detail["failure_code"] == "report_validation_failed"


def test_reference_selector_excludes_incomplete_investigation(app: Harness) -> None:
    """调查尚未交付正式报告时，不出现在可引用候选中。"""
    app.start()
    response = app.client.post("/api/investigations", json={
        "question": "服务为何变慢？", "submission_id": str(uuid4()),
    })
    assert response.status_code == 202
    candidates = app.client.get("/api/investigations/references")
    assert candidates.status_code == 200
    assert candidates.json()["investigations"] == []
    rejected = app.client.post("/api/investigations", json={"question": "关联未完成调查", "submission_id": str(uuid4()), "reference_ids": [response.json()["id"]]})
    assert rejected.status_code == 422


def test_independent_investigation_is_idempotent_without_fake_chat_message(app: Harness) -> None:
    """独立调查重传复用身份，不创建伪造会话消息并交付同一正式报告。"""
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少现场观测"], "recommendations": ["补充指标与日志"], "risks": ["不构成根因确认"], "recovery_status": "未验证", "recovery_judgment": {"criterion_source": "Agent 根据用户描述提出的恢复判据", "scope": "用户所述服务及其恢复时间范围", "status": "insufficient", "evidence": []}}
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
        "id": "independent-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)},
    }]}}]}]
    app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "8192"
    app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "8320"
    app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "32768"
    app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "32768"
    app.start(worker=True)
    submission_id = str(uuid4())
    body = {"question": "服务为什么变慢？", "submission_id": submission_id}
    first = app.client.post("/api/investigations", json=body)
    replay = app.client.post("/api/investigations", json=body)
    conflict = app.client.post("/api/investigations", json={**body, "question": "数据库为何异常？"})
    assert first.status_code == 202
    assert replay.json()["id"] == first.json()["id"]
    assert conflict.status_code == 409
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{first.json()['id']}").json()
        if detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive"
    assert detail["report"]["recovery_judgment"] == report["recovery_judgment"]
    assert app.client.get("/api/conversations").json()["conversations"] == []
    create = {"id": submission_id, "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "服务为何变慢？", "scope": "没有现场材料"})}}
    report_call = {"id": "report-after-create", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)}}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [create]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [report_call]}}]},
    ]
    conversation = app.create()
    assert app.send(conversation, "服务为何变慢？").status_code == 202
    history = app.history(conversation, "handed_off")
    identifier = history["turns"][0]["investigation_id"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        linked = app.client.get(f"/api/investigations/{identifier}").json()
        if linked["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert linked["status"] == "completed_inconclusive", json.dumps(linked)
    assert len(app.calls) == 3
    candidates = app.client.get("/api/investigations/references").json()["investigations"]
    assert {row["id"] for row in candidates} == {first.json()["id"], identifier}
    original_report = app.client.get(f"/api/investigations/{first.json()['id']}").json()["report"]
    original_status = app.client.get(f"/api/investigations/{first.json()['id']}").json()["status"]
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{
        "id": "independent-followup-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)},
    }]}}]}]
    independent = app.client.post("/api/investigations", json={"question": "基于历史报告继续调查", "submission_id": str(uuid4()), "reference_ids": [first.json()["id"]]})
    assert independent.status_code == 202, independent.text
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        independent_detail = app.client.get(f"/api/investigations/{independent.json()['id']}").json()
        if independent_detail["status"] in {"completed_inconclusive", "failed"}:
            break
        threading.Event().wait(0.05)
    assert independent_detail["status"] == "completed_inconclusive", json.dumps(independent_detail)
    independent_request = app.calls[-1]["body"]
    independent_prompt = json.dumps(independent_request["messages"], ensure_ascii=False)
    assert first.json()["id"] in independent_prompt
    assert report["conclusion"] in independent_prompt
    independent_refs = runtime_items(independent_request, "referenced_reports")
    assert independent_refs[0]["source"] == "explicit_report_references"
    assert independent_refs[0]["data"][0]["investigation_id"] == first.json()["id"]
    assert len(app.calls) == 4
    assert not app.reply_overflow
    with psycopg.connect(DSN + f" options='-c search_path={app.schema}'") as conn:
        lineage = conn.execute("SELECT referenced_investigation_id,source_message_id FROM investigation_reference_lineage WHERE investigation_id=%s", (independent.json()["id"],)).fetchall()
    assert lineage == [(UUID(first.json()["id"]), None)]
    assert app.client.get(f"/api/investigations/{first.json()['id']}").json()["report"] == original_report
    assert app.client.get(f"/api/investigations/{first.json()['id']}").json()["status"] == original_status
    invalid_reference = app.send(app.create(), "引用未完成调查", reference_ids=[str(uuid4())])
    assert invalid_reference.status_code == 422
    with psycopg.connect(DSN + f" options='-c search_path={app.schema}'") as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("UPDATE investigation_reports SET content=content WHERE investigation_id=%s", (first.json()["id"],))
    assert app.client.get(f"/api/investigations/{first.json()['id']}").json()["report"] == original_report
    followup = app.create()
    app.replies = [{"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "历史报告解释"}}]}]
    reference_response = app.send(followup, "请解释这两个历史结果", reference_ids=[first.json()["id"], identifier])
    assert reference_response.status_code == 202, reference_response.text
    answered = app.history(followup, "succeeded")
    assert len(answered["messages"][0]["references"]) == 2
    request = app.calls[-1]["body"]
    reports = runtime_items(request, "referenced_reports")[0]["data"]
    assert {report["investigation_id"] for report in reports} == {first.json()["id"], identifier}
    assert request["messages"][0]["content"] == CORE_SYSTEM_PROMPT
    assert request["messages"][-1] == {"role": "user", "content": "请解释这两个历史结果"}
    assert app.client.get(f"/api/investigations/{first.json()['id']}").json()["report"] == original_report
    assert len(app.calls) == 5
    assert not app.reply_overflow


def test_report_certainty_wrong_type_fails_validation() -> None:
    """Malformed non-string certainty is a report-contract error, not an internal TypeError."""
    report = {
        "coverage": "仅有用户描述", "certainty": [], "conclusion": "不能判断",
        "evidence": [], "alternatives": ["存在其他解释"], "gaps": ["没有现场材料"],
        "recommendations": ["补充观测"], "risks": ["误判"], "recovery_status": "未验证",
    }
    with pytest.raises(ReportValidationError) as error:
        validate_report(report, set())
    assert (error.value.reason, error.value.field) == ("invalid_enum", "certainty")
    assert str(error.value) == "报告格式无效"


def test_report_tool_explains_required_alternatives_section() -> None:
    description = SUBMIT_REPORT_TOOL["function"]["description"]
    assert "alternatives" in description
    assert "非空字符串数组" in description
    assert "以下字段全部必填" in description


    report = {
        "coverage": "coverage", "certainty": "inconclusive", "conclusion": "conclusion",
        "evidence": [], "gaps": ["gap"], "recommendations": ["recommendation"],
        "risks": ["risk"], "recovery_status": "unknown",
    }
    with pytest.raises(ReportValidationError) as error:
        validate_report(report, set())
    assert (error.value.reason, error.value.field) == ("missing_field", "alternatives")


def test_report_validation_classifies_foreign_evidence_without_echoing_reference() -> None:
    report = {
        "coverage": "coverage", "certainty": "inconclusive", "conclusion": "conclusion",
        "evidence": ["private-evidence-id"], "alternatives": ["alternative"],
        "gaps": ["gap"], "recommendations": ["recommendation"], "risks": ["risk"],
        "recovery_status": "unknown",
    }
    with pytest.raises(ReportValidationError) as error:
        validate_report(report, set())
    assert (error.value.reason, error.value.field) == ("foreign_evidence", "evidence")
    assert "private-evidence-id" not in str(error.value)


@pytest.mark.parametrize("status", ["met", "not_met", "insufficient"])
def test_recovery_judgment_requires_authored_basis_and_known_status(status: str) -> None:
    """恢复判断明确来源和范围，且仅能引用已有调查材料。"""
    report = {
        "coverage": "恢复验证", "certainty": "inconclusive", "conclusion": "尚不能确认故障原因",
        "evidence": [], "alternatives": ["仍有其他解释"], "gaps": ["需要持续观察"],
        "recommendations": ["继续验证"], "risks": ["不代表结案"], "recovery_status": "待验证",
        "recovery_judgment": {"criterion_source": "Agent 根据用户处置目标拟定", "scope": "指定服务和用户给定时段", "status": status, "evidence": [] if status == "insufficient" else ["evidence-a"]},
    }
    assert validate_report(report, {"evidence-a"})["recovery_judgment"]["status"] == status
    report["recovery_judgment"]["status"] = "threshold_invented"
    with pytest.raises(ReportValidationError) as error:
        validate_report(report, {"evidence-a"})
    assert (error.value.reason, error.value.field) == ("invalid_enum", "recovery_judgment.status")
