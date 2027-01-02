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
from legacy_handoff_fixture import seed_legacy_completed_investigation, seed_legacy_independent_job
from faultlens.context import READ_CONTEXT_TOOL
from faultlens.prompt import CORE_SYSTEM_PROMPT, REQUEST_CONTEXT_TYPE, render_production_request
from faultlens.tokens import load_tokenizer
from faultlens.investigations import ASK_USER_TOOL, SUBMIT_REPORT_TOOL, ReportValidationError, validate_report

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

    def independent_detail(self, investigation: str) -> dict[str, Any]:
        """Wait for an independent investigation to deliver a report or fail."""
        deadline = time.monotonic() + 15
        while True:
            response = self.client.get(f"/api/investigations/{investigation}")
            assert response.status_code == 200, self.failure_diagnostics(response)
            detail: dict[str, Any] = response.json()
            if detail["status"] in {"completed_conclusive", "completed_inconclusive", "failed"}:
                return detail
            if time.monotonic() >= deadline:
                pytest.fail(f"Independent investigation did not settle: {detail['status']}\n{self.log_text()}")
            threading.Event().wait(0.05)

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


def test_upgrade_preserves_queued_turns_and_accepts_new_submission(app: Harness) -> None:
    from procrastinate.schema import SchemaManager

    conversation_id, message_id, turn_id = (uuid4() for _ in range(3))
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            version = int(migration.name.split("_", 1)[0])
            if version > 55:
                break
            conn.execute(migration.read_text(encoding="utf-8"))
            conn.execute("UPDATE faultlens_schema_version SET version=%s", (version,))
        conn.execute("INSERT INTO conversations(id,next_seq) VALUES (%s,2)", (conversation_id,))
        conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user','Queued at 055',1)",
                     (message_id, conversation_id))
        job_id, = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) VALUES ('conversations','faultlens.answer', %s) RETURNING id",
            (psycopg.types.json.Jsonb({"turn_id": str(turn_id)}),),
        ).fetchone()
        conn.execute("INSERT INTO turns(id,conversation_id,user_message_id,job_id,status) VALUES (%s,%s,%s,%s,'queued')",
                     (turn_id, conversation_id, message_id, job_id))

    app.start()
    previous = app.history(str(conversation_id), "queued")
    assert previous["turns"][0]["id"] == str(turn_id)
    assert previous["messages"][0]["content"] == "Queued at 055"
    fresh = app.create()
    assert app.send(fresh, "Queued after the upgrade").status_code == 202
    assert app.history(fresh, "queued")["messages"][0]["content"] == "Queued after the upgrade"
    assert not app.calls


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
    original_complete = worker.complete_conversation
    original_assemble = worker.assemble_claimed_turn
    original_run = worker.run
    first_call = True
    next_model_task = None

    def audited_assemble(**kwargs):
        turn = original_assemble(**kwargs)
        model = turn.model

        def model_request(messages, tools):
            global next_model_task
            # Track the coroutine submitted to the gate, not the nested client.
            next_model_task = model(messages, tools)
            return next_model_task

        turn.model = model_request
        return turn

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
        global next_model_task
        if coro is next_model_task:
            next_model_task = None
            return asyncio.eager_task_factory(loop, coro, context=context)
        return asyncio.Task(coro, loop=loop, context=context)

    async def audited_run():
        """在真实 Worker 入口安装仅影响模型任务的调度探针。"""
        asyncio.get_running_loop().set_task_factory(task_factory)
        await original_run()

    worker.complete_conversation = audited_complete
    worker.assemble_claimed_turn = audited_assemble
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
    assert app.calls[-1]["body"]["messages"][2:] == [
        {"role": "user", "content": text} for text in (["原消息"] if winner == "retry" else ["原消息", "后续消息"])
    ]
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
    assert app.calls[-1]["body"]["messages"][2:] == [
        {"role": "user", "content": "取消后的新消息"},
    ]
    if running:
        events = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
        turn_events = {line["event"] for line in events if line.get("turn_id") == turn["id"]}
        assert "turn_cancelled" in turn_events
        assert not turn_events & {"turn_completed", "turn_failed"}


def test_cancelled_observation_never_reaches_hot_history_when_late_audit_fails(app: Harness) -> None:
    from test_tempo_http import TempoFixture
    from test_turn_tempo_search import _tempo_reply, _trace_with_two_services

    tempo = TempoFixture()
    started, release = threading.Event(), threading.Event()

    def trace():
        started.set()
        assert release.wait(20), "test did not release the admitted observation"
        return 200, _trace_with_two_services()

    tempo.replies["/api/traces/trace-1"] = trace
    app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_TEMPO_TIMEOUT_SECONDS="25",
                   FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768")
    app.replies = [_tempo_reply(("cancelled-observation", "tempo_read_trace", {"trace_id": "trace-1"})), app.reply]
    try:
        app.start()
        conversation = app.create()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("""
                CREATE SEQUENCE rejected_late_audit;
                CREATE FUNCTION reject_late_audit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF OLD.status='cancelled' AND NEW.response IS DISTINCT FROM OLD.response THEN
                        PERFORM nextval('rejected_late_audit');
                        RAISE EXCEPTION 'test rejects the already fenced late audit';
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE CONSTRAINT TRIGGER reject_late_audit AFTER UPDATE ON turns
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_late_audit()
            """)
        assert app.send(conversation, "Cancelled original must not be replayed").status_code == 202
        app.worker()
        assert started.wait(15), app.log_text()
        cancelled = app.client.post(f"/api/conversations/{conversation}/cancel")
        assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling", cancelled.text
        release.set()
        assert app.history(conversation, "cancelled")["turns"][-1]["assistant_message_id"] is None
        assert app.send(conversation, "Independent next question").status_code == 202
        history = app.history(conversation, "succeeded")
        assert [turn["status"] for turn in history["turns"]] == ["cancelled", "succeeded"]
        assert [message["content"] for message in history["messages"]] == [
            "Cancelled original must not be replayed", "Independent next question", "模型审计回答",
        ]
        assert tempo.calls == [("/api/traces/trace-1", {})] and len(app.calls) == 2
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT last_value,is_called FROM rejected_late_audit").fetchone() == (1, True)
        assert '"event": "turn_delivery_persistence_failed"' in app.log_text()
        assert app.calls[-1]["body"]["messages"][-2]["content"].startswith('{"type":"faultlens_request_context"')
        assert app.calls[-1]["body"]["messages"][-1]["content"] == "Independent next question"
    finally:
        release.set()
        tempo.close()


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


def test_summary_failure_trims_old_mainline_without_rewriting_history(app: Harness) -> None:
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
    originals = []
    for index in range(10):
        before = len(app.calls)
        current = f"Original user statement {index}. " + "context detail " * 100
        accepted = app.send(conversation, current)
        assert accepted.status_code == 202
        originals.append((accepted.json()["user_message_id"], current))
        history = app.history(conversation, "succeeded")
        if summary_requests:
            assert len(app.calls) == before + 2  # One failed summary, one normal request, no retry.
            outbound = app.calls[-1]["body"]
            assert outbound["messages"][-1] == {"role": "user", "content": current}
            assert not any(m["content"] == originals[0][1] for m in outbound["messages"])
            assert not runtime_items(outbound, "conversation_summary")
            break
    else:
        pytest.fail("Long history should reach the summary and trim stages")
    assert [(message["id"], message["content"]) for message in history["messages"] if message["role"] == "user"] == originals
    assert app.history(conversation) == history


@pytest.mark.parametrize("durable_source", [True, False], ids=["lost-ack", "missing-source"])
def test_cold_session_only_reuses_summary_of_durable_turn_positions(app: Harness, durable_source: bool) -> None:
    from test_recovery_http import ONCE, supervised

    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="1800", FAULTLENS_MODEL_CONTEXT_TOKENS="1928",
                   FAULTLENS_MAX_CONTEXT_BYTES="100000", FAULTLENS_MAX_RESPONSE_BYTES="16000")
    marker = "Derived note of the delivered discussion."
    app.env["FAULTLENS_MAX_INPUT_BYTES"] = "8192"
    first_answer = "First assistant source. " + "ordinary background detail " * 160
    summary_calls = []

    def reply(request: dict[str, Any]) -> dict[str, Any]:
        if not request["tools"]:
            summary_calls.append(request)
            content = marker
        else:
            current = request["messages"][-1]["content"]
            content = first_answer if current == "First source question" else "Follow-up answer."
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}

    app.reply = reply
    app.start()
    conversation = app.create()
    # The formal transaction commits, but the adapter loses its return. The
    # next Turn uses the existing hot Session without a read or a retry.
    app.worker('''
from psycopg import OperationalError
from faultlens import worker
from faultlens.persistence.postgres import conversation_repository as repository
original = repository._deliver_turn
lose_once = True

def lose_ack(*args, **kwargs):
    global lose_once
    saved = original(*args, **kwargs)
    if lose_once:
        lose_once = False
        raise OperationalError('test: commit acknowledgement lost')
    return saved

repository._deliver_turn = lose_ack
worker.main()
''')
    assert app.send(conversation, "First source question").status_code == 202
    first = app.history(conversation, "succeeded")
    assert first["messages"][-1]["content"] == first_answer
    current = "Second source question. " + "context detail " * 320
    assert app.send(conversation, current).status_code == 202
    assert app.history(conversation, "succeeded")["messages"][-1]["content"] == "Follow-up answer."
    assert len(summary_calls) == 1 and len(app.calls) == 3
    assert "First assistant source." in summary_calls[0]["messages"][0]["content"]
    assert marker in app.calls[-1]["body"]["messages"][1]["content"]
    assert app.log_text().count('"event": "turn_delivery_persistence_failed"') == 1
    worker = app.processes[-1]
    worker.terminate()
    worker.wait(timeout=10)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        # The test observed its own Worker's exit; record that proof.
        conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s,reconciled_at=clock_timestamp()",
                     (worker.returncode,))
        if not durable_source:
            conn.execute("UPDATE turns SET status='failed',result_type='error',assistant_message_id=NULL,"
                         "response=NULL,error_code='model_http_error',error_message='Test source was not available' WHERE id=%s",
                         (first["turns"][0]["id"],))
            conn.execute("DELETE FROM messages WHERE id=%s", (first["messages"][-1]["id"],))
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="6000", FAULTLENS_MODEL_CONTEXT_TOKENS="6128")
    assert app.send(conversation, "Cold follow-up question").status_code == 202
    assert supervised(app, ONCE + "worker.main()").wait(25) == 0, app.log_text()
    assert app.history(conversation, "succeeded")["messages"][-1]["content"] == "Follow-up answer."
    assert len(app.calls) == 4 and len(summary_calls) == 1
    request = app.calls[-1]["body"]
    assert bool(runtime_items(request, "conversation_summary")) is durable_source
    assert any(item["content"] == "First source question" for item in request["messages"]) is not durable_source
    assert request["messages"][-1] == {"role": "user", "content": "Cold follow-up question"}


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
    turn_id = history["turns"][0]["id"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        checkpoint, model_turn = conn.execute(
            "SELECT turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,),
        ).fetchone()
        assert model_turn == 1
        assert checkpoint is None
        assert conn.execute("SELECT id FROM investigations").fetchall() == []
        assert conn.execute("SELECT task_name,args FROM procrastinate_jobs").fetchall() == [
            ("faultlens.answer", {"turn_id": turn_id}),
        ]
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


def test_worker_sessions_read_deltas_and_rebuild_after_switching_workers(app: Harness) -> None:
    """The real queue path keeps the conversation isolated and uses a bounded PG delta when hot."""
    app.start()
    conversation, other = app.create(), app.create()
    audit = app.tmp / "history-reads.jsonl"
    app.worker(f"""
import json
from pathlib import Path
import psycopg
from faultlens import worker

original_execute = psycopg.Connection.execute

def audit_execute(self, query, params=None, **kwargs):
    if isinstance(query, str):
        if 'FROM messages m LEFT JOIN canonical_report_retirements' in query:
            record = ['full_messages', str(params[0])]
        elif 'SELECT t.turn_seq,um.id AS user_id' in query:
            record = ['turns', str(params[0]), *params[1:]]
        elif 'SELECT m.id,m.role,m.content,m.seq FROM messages m' in query:
            record = ['legacy', str(params[0]), params[1]]
        else:
            record = None
        if record is not None:
            with Path({str(audit)!r}).open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(record) + '\\n')
    return original_execute(self, query, params, **kwargs)

psycopg.Connection.execute = audit_execute
worker.main()
""")
    for target, question in [(conversation, "Session A / first"), (other, "Session B / private"),
                             (conversation, "Session A / second")]:
        assert app.send(target, question).status_code == 202
        app.history(target, "succeeded")
    assert app.calls[2]["body"]["messages"][2:] == [
        {"role": "user", "content": "Session A / first"},
        {"role": "assistant", "content": "模型审计回答"},
        {"role": "user", "content": "Session A / second"},
    ]
    assert len(app.calls) == 3
    records = [json.loads(line) for line in audit.read_text(encoding="utf-8").splitlines()]
    assert [r for r in records if r[1] == conversation] == [
        ["legacy", conversation, 0], ["legacy", conversation, 2],
    ]
    worker = app.processes[-1]
    worker.terminate()
    worker.wait(timeout=10)
    # The test owns this short-lived child and has observed its actual exit.
    # Record that proof only in its isolated schema; don't bypass live ownership.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s,reconciled_at=clock_timestamp()",
                     (worker.returncode,))
    assert app.send(conversation, "Session A / cold").status_code == 202
    app.worker()
    app.history(conversation, "succeeded")
    assert len(app.calls) == 4
    assert app.calls[-1]["body"]["messages"][2:] == [
        *app.calls[2]["body"]["messages"][2:],
        {"role": "assistant", "content": "模型审计回答"},
        {"role": "user", "content": "Session A / cold"},
    ]


@pytest.mark.parametrize("read_fails", [False, True], ids=["capture", "read-timeout"])
def test_first_turn_freezes_snapshot_for_hot_and_cold_requests(app: Harness, read_fails: bool) -> None:
    from test_tempo_http import TempoFixture
    from test_turn_tempo_search import _tempo_reply, _trace_with_two_services

    tempo = TempoFixture()
    wrong_tempo = TempoFixture()
    tempo.trace_payload = _trace_with_two_services()
    wrong_tempo.trace_payload = _trace_with_two_services()
    source = app.tmp / "snapshot-source.txt"
    source.write_text("initial", encoding="utf-8")
    setup = f"""
from pathlib import Path
from faultlens import bootstrap, worker
from faultlens.context import request
source = Path({str(source)!r})
request.CORE_SYSTEM_PROMPT = 'System settings revision: ' + source.read_text(encoding='utf-8')
bootstrap.load_verified_service_mappings = lambda *_, archive_only=False: [{{'service': source.read_text(encoding='utf-8')}}]
"""
    pre_session = """
original = worker.run_claimed_attempt
async def without_sessions(assemble, **kwargs):
    return await original(assemble, **dict(kwargs, sessions=None))
worker.run_claimed_attempt = without_sessions
worker.main()
"""

    def stop_worker() -> None:
        worker = app.processes[-1]
        worker.terminate()
        worker.wait(timeout=10)
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s,reconciled_at=clock_timestamp() "
                         "WHERE exited_at IS NULL", (worker.returncode,))

    def seed_observation(conversation: str, caller: str, target: TempoFixture) -> None:
        assert target.trace_payload is not None
        target.trace_payload["batches"][0]["resource"]["attributes"][0]["value"]["stringValue"] = caller
        app.replies = [_tempo_reply(("sample", "tempo_read_trace", {"trace_id": "trace-1"})), app.reply]
        receipt = app.send(conversation, f"Observe {caller} once")
        assert receipt.status_code == 202, receipt.text
        settled = app.history(conversation, "handed_off")
        assert settled["turns"][-1]["result_type"] == "report"
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            deadline = time.monotonic() + 8
            while not conn.execute("SELECT 1 FROM turn_topology_batches WHERE turn_id=%s", (receipt.json()["id"],)).fetchone():
                assert time.monotonic() < deadline, app.log_text()
                threading.Event().wait(0.025)

    try:
        app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                       FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768")
        app.start()
        created = app.client.post("/api/conversations", json={"include_history_transcript": False})
        assert created.status_code == 201
        conversation = created.json()["id"]
        sibling, default_conversation = app.create(), app.create()
        app.worker(setup + pre_session)
        seed_observation(conversation, "initial", tempo)
        seed_observation(sibling, "sibling", tempo)
        stop_worker()
        app.env["FAULTLENS_TEMPO_URL"] = wrong_tempo.url
        app.worker(setup + pre_session)
        seed_observation(conversation, "wrong-connection", wrong_tempo)
        stop_worker()
        app.env["FAULTLENS_TEMPO_URL"] = tempo.url
        app.replies = None
        call_start = len(app.calls)
        app.worker(setup + "\nworker.main()\n")
        if read_fails:
            with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                conn.execute("LOCK TABLE topology_observations IN ACCESS EXCLUSIVE MODE")
                result = app.send(conversation, "First Session question")
                assert result.status_code == 202, result.text
                failed = app.history(conversation, "failed")
                assert len(app.calls) == call_start
                assert failed["turns"][-1]["error_code"] == "conversation_snapshot_unavailable"
                assert conn.execute("SELECT session_snapshot FROM conversations WHERE id=%s", (conversation,)).fetchone() == (None,)
            retry = app.client.post(f"/api/conversations/{conversation}/turns/{result.json()['id']}/retry",
                                    json={"submission_id": str(uuid4())})
            assert retry.status_code == 202, retry.text
        else:
            assert app.send(conversation, "First Session question").status_code == 202
        app.history(conversation, "succeeded")
        source.write_text("new material", encoding="utf-8")
        assert app.send(conversation, "Second Session question").status_code == 202
        app.history(conversation, "succeeded")
        stop_worker()
        app.worker(setup + "\nworker.main()\n")
        assert app.send(conversation, "Third Session question").status_code == 202
        app.history(conversation, "succeeded")
        assert app.send(default_conversation, "Unrelated question").status_code == 202
        app.history(default_conversation, "succeeded")
        calls = app.calls[call_start:]
        assert len(calls) == 4 and not app.reply_overflow
        for index, (call, version) in enumerate(zip(calls, ["initial"] * 3 + ["new material"], strict=True)):
            request = call["body"]
            assert request["messages"][0]["content"] == f"System settings revision: {version}"
            assert runtime_items(request, "verified_service_mappings")[0]["data"] == [{"service": version}]
            topology = runtime_items(request, "historical_topology")
            if index < 3:
                relation, = topology[0]["data"]
                assert [(edge["caller"], edge["callee"]) for edge in relation["edges"]] == [("initial", "payments")]
                assert relation["scope"] == "unknown"
            else:
                assert topology == []
            assert not runtime_items(request, "http_health_authorizations")
        assert tempo.calls == [("/api/traces/trace-1", {})] * 2
        assert wrong_tempo.calls == [("/api/traces/trace-1", {})]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT session_snapshot->'include_history_transcript' FROM conversations WHERE id=%s",
                                (conversation,)).fetchone() == (False,)
            assert conn.execute("SELECT session_snapshot->'include_history_transcript' FROM conversations WHERE id=%s",
                                (default_conversation,)).fetchone() == (True,)
    finally:
        tempo.close()
        wrong_tempo.close()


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


@pytest.mark.parametrize("fragment_fails", [False, True], ids=["formal-save-only", "both-final-writes"])
def test_success_commit_fault_is_atomic_and_keeps_last_durable_state(app: Harness, fragment_fails: bool) -> None:
    """Only one formal save is attempted; its rollback adds no public failure or fallback."""
    app.start()
    conversation = app.create()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        # A sequence observes commit attempts without rolling back its own count.
        conn.execute("CREATE SEQUENCE delivery_attempts")
        conn.execute("""
            CREATE FUNCTION reject_success() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.status = 'succeeded' THEN
                    PERFORM nextval('delivery_attempts');
                    RAISE EXCEPTION 'test success commit rejected';
                END IF;
                RETURN NEW;
            END $$
        """)
        conn.execute("""
            CREATE CONSTRAINT TRIGGER reject_success AFTER UPDATE ON turns
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_success()
        """)
        if fragment_fails:
            conn.execute("""
                CREATE FUNCTION reject_validated_fragment() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.phase='validated' THEN
                        RAISE EXCEPTION 'test validated fragment rejected';
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER reject_validated_fragment BEFORE INSERT ON temporary_fragments
                FOR EACH ROW EXECUTE FUNCTION reject_validated_fragment()
            """)
    assert app.send(conversation, "First question with unsaved answer").status_code == 202
    app.replies = [app.reply]
    app.worker()
    deadline = time.monotonic() + 10
    while '"event": "turn_delivery_persistence_failed"' not in app.log_text():
        if '"error_code": "internal_error"' in app.log_text() or time.monotonic() >= deadline:
            pytest.fail(app.log_text())
        threading.Event().wait(0.05)
    data = app.history(conversation, "running")
    assert [(item["role"], item["content"]) for item in data["messages"]] == [
        ("user", "First question with unsaved answer"),
    ]
    turn, = data["turns"]
    assert turn["assistant_message_id"] is None and turn["error_code"] is None and turn["error_message"] is None
    assert len(app.calls) == 1 and not app.reply_overflow
    assert app.history(conversation) == data
    # The failed transaction left the existing admission fence closed.
    assert app.send(conversation, "Must wait for the unresolved Turn").status_code == 409
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT last_value, is_called FROM delivery_attempts").fetchone() == (1, True)
    assert "test success commit rejected" not in app.log_text()
    assert app.log_text().count('"event": "turn_validated_fragment_persistence_failed"') == int(fragment_fails)
    assert "test validated fragment rejected" not in app.log_text()


@pytest.mark.parametrize("cold", [False, True], ids=["hot", "cold"])
@pytest.mark.parametrize("retry", [False, True], ids=["ordinary-send", "retry-without-safe-reply"])
def test_model_503_keeps_original_user_input_in_hot_and_cold_history(app: Harness, cold: bool, retry: bool) -> None:
    original, followup = "Original model-503 question", "Next ordinary question"
    app.model_status = 503
    app.start(worker=True)
    conversation = app.create()
    assert app.send(conversation, original).status_code == 202
    failed = app.history(conversation, "failed")
    turn, = failed["turns"]
    assert turn["error_code"] == "model_http_error" and turn["assistant_message_id"] is None
    assert len(app.calls) == 1
    if cold:
        worker = app.processes[-1]
        worker.terminate()
        worker.wait(timeout=10)
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s,reconciled_at=clock_timestamp()",
                         (worker.returncode,))
        app.worker()
    app.model_status = 200
    response = (app.client.post(f"/api/conversations/{conversation}/turns/{turn['id']}/retry",
                                json={"submission_id": str(uuid4())}) if retry else app.send(conversation, followup))
    assert response.status_code == 202, response.text
    done = app.history(conversation, "succeeded")
    expected = [original] if retry else [original, followup]
    assert [message["content"] for message in done["messages"] if message["role"] == "user"] == expected
    assert len(app.calls) == 2
    assert app.calls[-1]["body"]["messages"][2:] == [{"role": "user", "content": text} for text in expected]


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
    turn_id = response.json()["id"]
    deadline = time.monotonic() + 2
    while True:
        lines = [json.loads(line) for line in app.log_text().splitlines() if line.startswith("{")]
        if any(line.get("turn_id") == turn_id and line["event"] == "turn_completed" for line in lines):
            break
        assert time.monotonic() < deadline, "Worker did not log completion of the delivered Turn"
        threading.Event().wait(0.05)
    required = {"timestamp", "level", "service", "environment", "logger", "event", "message"}
    assert all(required <= line.keys() for line in lines)
    request_events = [line for line in lines if line.get("request_id") == response.headers["x-request-id"]]
    assert {line["event"] for line in request_events} >= {"http_started", "http_completed"}
    assert {line["event"] for line in lines} >= {"turn_started", "turn_completed", "model_started", "model_completed"}
    lifecycle = [line for line in lines if line["event"] in {"turn.started", "turn.finished"}]
    assert [line["event"] for line in lifecycle] == ["turn.started", "turn.finished"]
    assert all(line["logger"] == "faultlens.harness.harness" and line["turn_id"] == response.json()["id"]
               and line["attempt_id"] == lifecycle[0]["attempt_id"] for line in lifecycle)
    assert next(i for i, line in enumerate(lines) if line["event"] == "turn_completed") > lines.index(lifecycle[1])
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


@pytest.mark.parametrize("rejected_arguments", [
    None,
    {"question": "Unadmitted question?"},
    {"question": " ", "missing_information_significance": "Scope"},
], ids=["valid-first", "schema-rejection", "domain-rejection"])
def test_conversation_turn_delivers_question_without_second_job(app: Harness, rejected_arguments: dict[str, str] | None) -> None:
    question = "哪个集群出现错误？"

    def ask(call_id: str, arguments: dict[str, str]) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": call_id, "type": "function", "function": {"name": "ask_user", "arguments": json.dumps(arguments)},
            }],
        }}]}

    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768")
    app.replies = [] if rejected_arguments is None else [ask("rejected-question", rejected_arguments)]
    app.replies.append(ask("same-turn-question", {
        "question": question, "missing_information_significance": "集群范围决定查询目标。",
    }))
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
        assert "集群范围决定查询目标。" not in payload and "Unadmitted question?" not in payload
    assert len(app.calls) == (1 if rejected_arguments is None else 2)
    request = app.calls[0]["body"]
    assert {tool["function"]["name"] for tool in request["tools"]} == {"ask_user", "read_context_message"}
    # Queue, WAL and checkpoint ownership are durable invariants without an HTTP read model.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
        assert conn.execute("SELECT t.result_type FROM investigation_turns it JOIN turns t "
                            "ON (t.conversation_id,t.id)=(it.conversation_id,it.turn_id) "
                            "WHERE it.investigation_id=%s AND it.turn_id=%s",
                            (investigation, turn["id"])).fetchone() == ("handoff",)
        checkpoint, receipt = conn.execute(
            "SELECT turn_checkpoint,response->'question_receipt' FROM turns WHERE id=%s", (turn["id"],),
        ).fetchone()
        wal = conn.execute(
            "SELECT assistant_step_seq, call_index FROM tool_calls WHERE turn_id=%s AND tool_name='ask_user'", (turn["id"],),
        ).fetchall()
    assert checkpoint is None and receipt["call_id"] == "same-turn-question"
    assert "question" not in receipt
    assert receipt["missing_information_significance"] == "集群范围决定查询目标。"
    UUID(receipt["question_id"])
    if rejected_arguments is not None:
        rejected = {"status": "failed", "error_code": "invalid_arguments"}
        tool_message, = [item for item in app.calls[1]["body"]["messages"] if item["role"] == "tool"]
        assert tool_message["tool_call_id"] == "rejected-question"
        assert json.loads(tool_message["content"]) == rejected
    assert wal == [(0 if rejected_arguments is None else 2, 0)]
    assert not app.reply_overflow


def test_native_split_cancellation_preserves_history_and_starts_a_distinct_investigation(app: Harness) -> None:
    # Fit the running Investigation context and all four messages. Budget
    # rejection is covered separately; this test needs both calls in flight.
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")

    def question_reply(question: str, call_id: str) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": call_id, "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({
                    "question": question, "missing_information_significance": "Determines scope",
                })},
            }],
        }}]}

    def blocked_reply(started: threading.Event, release: threading.Event, call_id: str):
        def reply(_):
            started.set()
            release.wait(10)
            return question_reply("Uncommitted question", call_id)
        return reply

    first_started, first_release = threading.Event(), threading.Event()
    second_started, second_release = threading.Event(), threading.Event()
    app.replies = [
        question_reply("Which region?", "origin"),
        blocked_reply(first_started, first_release, "late-turn"),
        blocked_reply(second_started, second_release, "late-investigation"),
        question_reply("Which endpoint?", "successor"),
    ]
    app.start(worker=True)
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    try:
        opened = app.send(conversation, "Investigate an outage")
        assert opened.status_code == 202, opened.text
        origin = opened.json()["id"]
        investigation = app.history(conversation, "handed_off")["active_investigation"]["id"]
        investigation_url = f"/api/investigations/{investigation}"

        continuation = app.send(conversation, "Check EU")
        assert continuation.status_code == 202, continuation.text
        assert first_started.wait(10), app.log_text()
        turn_id = continuation.json()["id"]
        response = app.client.post(f"/api/conversations/{conversation}/turns/{turn_id}/cancel")
        assert response.status_code == 202 and response.json()["status"] == "cancelling"
        first_release.set()
        stopped = app.history(conversation, "cancelled")
        assert stopped["active_investigation"] == {"id": investigation, "status": "running", "waiting_question": None}
        assert stopped["turns"][-1]["assistant_message_id"] is None

        continuation = app.send(conversation, "Check US")
        assert continuation.status_code == 202, continuation.text
        assert second_started.wait(10), app.log_text()
        response = app.client.post(investigation_url + "/cancel")
        assert response.status_code == 202 and response.json() == {"id": investigation, "status": "cancelled"}
        second_release.set()
        stopped = app.history(conversation, "cancelled")
        assert stopped["active_investigation"] == {"id": investigation, "status": "cancelled", "waiting_question": None}
        assert [turn["status"] for turn in stopped["turns"]] == ["handed_off", "cancelled", "cancelled"]
        assert all(turn["assistant_message_id"] is None for turn in stopped["turns"][1:])
        assert [message["content"] for message in stopped["messages"]] == [
            "Investigate an outage", "Which region?", "Check EU", "Check US",
        ]
        cancelled_view = app.client.get(investigation_url).json()
        assert cancelled_view["status"] == "cancelled" and cancelled_view["report"] is None
        assert [turn["id"] for turn in cancelled_view["turns"]] == [origin]

        successor = app.send(conversation, "Investigate a different outage")
        assert successor.status_code == 202, successor.text
        distinct = app.history(conversation, "handed_off")["active_investigation"]
        assert distinct["status"] == "running" and distinct["id"] != investigation
        new_view = app.client.get(f"/api/investigations/{distinct['id']}").json()
        assert [turn["id"] for turn in new_view["turns"]] == [successor.json()["id"]]
        assert app.client.get(investigation_url).json() == cancelled_view
        assert len(app.calls) == 4 and not app.reply_overflow
        assert all(not runtime_items(call["body"], "running_investigation") for call in app.calls)
    finally:
        first_release.set()
        second_release.set()


def test_investigation_cancel_persists_when_sse_cannot_publish(app: Harness) -> None:
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [{
            "id": "origin", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({
                "question": "Which region?", "missing_information_significance": "Determines scope",
            })},
        }],
    }}]}]
    app.start(worker=True)
    conversation = app.create()
    accepted = app.send(conversation, "Investigate an outage")
    assert accepted.status_code == 202, accepted.text
    before = app.history(conversation, "handed_off")
    investigation = before["active_investigation"]["id"]
    event_path = f"/api/conversations/{conversation}/events"
    with app.client.stream("GET", event_path, params={"cursor": before["cursor"]}) as stream:
        assert stream.status_code == 200
        lines = stream.iter_lines()
        assert next(lines) == ": keepalive"
        # Fail an established subscriber's publication path, not durable
        # change recording in the transaction that accepts cancellation.
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("UPDATE change_scopes SET generation=gen_random_uuid() WHERE scope_id=%s", (conversation,))
        response = app.client.post(f"/api/investigations/{investigation}/cancel")
        assert response.status_code == 202 and response.json()["status"] == "cancelled"
        assert "event: reload_required" in list(lines)
    after = app.history(conversation)
    assert after["active_investigation"] == {"id": investigation, "status": "cancelled", "waiting_question": None}
    assert after["messages"] == before["messages"] and after["turns"] == before["turns"]
    assert len(app.calls) == 1 and not app.reply_overflow


@pytest.mark.parametrize("winner", ["cancel", "delivery"])
def test_conversation_handoff_and_cancel_share_the_turn_gate(app: Harness, winner: str) -> None:
    """Cancellation and formal handoff cannot both claim the same Turn."""
    model_started, release_model = threading.Event(), threading.Event()
    question = "哪个集群出现错误？"

    def reply(_: dict[str, Any]) -> dict[str, Any]:
        model_started.set()
        release_model.wait(10)
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": "handoff-race", "type": "function", "function": {
                "name": "ask_user", "arguments": json.dumps({
                    "question": question, "missing_information_significance": "限定范围。",
                }),
            }}],
        }}]}

    app.replies = [reply]
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, "请调查服务错误")
    assert accepted.status_code == 202, accepted.text
    turn_id = accepted.json()["id"]
    cancel_url = f"/api/conversations/{conversation}/turns/{turn_id}/cancel"
    try:
        if winner == "cancel":
            app.worker()
            assert model_started.wait(10), app.log_text()
            cancelled = app.client.post(cancel_url)
            assert cancelled.status_code == 202 and cancelled.json()["status"] == "cancelling"
            release_model.set()
            history = app.history(conversation, "cancelled")
            assert history["active_investigation"] is None
            assert history["turns"][0]["investigation_id"] is None
            assert history["turns"][0]["assistant_message_id"] is None
            assert [item["role"] for item in history["messages"]] == ["user"]
        else:
            dsn = app.env["FAULTLENS_DATABASE_DSN"]
            with psycopg.connect(dsn, autocommit=True) as gate:
                key = uuid4().int >> 65
                gate.execute("SELECT pg_advisory_lock(%s)", (key,))
                gate.execute(f"""
                    CREATE FUNCTION pause_handoff_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF EXISTS (SELECT 1 FROM turns WHERE conversation_id=NEW.conversation_id
                                   AND id=NEW.turn_id AND result_type='handoff') THEN
                            PERFORM pg_advisory_xact_lock({key});
                        END IF;
                        RETURN NEW;
                    END $$
                """)
                gate.execute("""
                    CREATE TRIGGER pause_handoff_delivery AFTER INSERT ON investigation_turns
                    FOR EACH ROW EXECUTE FUNCTION pause_handoff_delivery()
                """)
                app.worker()
                assert model_started.wait(10), app.log_text()
                release_model.set()
                deadline = time.monotonic() + 10
                while True:
                    paused, = gate.execute(
                        "SELECT count(*) FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid)) "
                        "AND wait_event='advisory' AND query LIKE 'INSERT INTO investigation_turns%%'",
                        (gate.info.backend_pid,),
                    ).fetchone()
                    if paused == 1:
                        break
                    assert time.monotonic() < deadline, app.log_text()
                    threading.Event().wait(0.02)
                with ThreadPoolExecutor(max_workers=1) as executor:
                    cancelling = executor.submit(app.client.post, cancel_url)
                    try:
                        deadline = time.monotonic() + 5
                        while True:
                            blocked, = gate.execute(
                                "SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid))>0 "
                                "AND query LIKE 'SELECT id FROM conversations WHERE id=%%FOR UPDATE'",
                                (),
                            ).fetchone()
                            if blocked:
                                break
                            assert time.monotonic() < deadline and not cancelling.done(), app.log_text()
                            threading.Event().wait(0.02)
                    finally:
                        gate.execute("SELECT pg_advisory_unlock(%s)", (key,))
                    cancelled = cancelling.result(timeout=10)
            assert cancelled.status_code == 202 and cancelled.json()["status"] == "handed_off"
            history = app.history(conversation, "handed_off")
            investigation = history["active_investigation"]
            assert investigation["status"] == "running" and investigation["waiting_question"] is None
            assert history["turns"][0]["investigation_id"] == investigation["id"]
            assert [item["content"] for item in history["messages"]] == ["请调查服务错误", question]
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
            assert conn.execute("SELECT count(*) FROM investigations").fetchone() == (int(winner == "delivery"),)
        assert len(app.calls) == 1 and not app.reply_overflow
    finally:
        release_model.set()


@pytest.mark.parametrize("name,arguments,error", [
    ("create_investigation", {"question": "哪项服务？", "scope": "用户陈述"}, "unsupported_tool_call"),
    ("submit_report", {"conclusion": "未经过正式交付的报告"}, "unsupported_tool_call"),
    ("http_health_check", {"approval_id": "untrusted-approval"}, "unsupported_tool_call"),
    ("tcp_tls_check", {"approval_id": "untrusted-approval"}, "unsupported_tool_call"),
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
    assert name not in {tool["function"]["name"] for tool in app.calls[0]["body"]["tools"]}
    assert not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
        assert conn.execute("SELECT count(*) FROM investigations").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM investigation_tool_calls").fetchone() == (0,)


def test_cold_session_replays_complete_batches_without_provider_id_collisions(app: Harness) -> None:
    from test_recovery_http import ONCE, supervised

    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="4096", FAULTLENS_MODEL_CONTEXT_TOKENS="4224",
                   FAULTLENS_MAX_CONTEXT_BYTES="16384")
    app.start()
    conversation = app.create()
    first_user = "First observation: queues were slow."
    first = app.send(conversation, first_user).json()
    calls = [{"id": call_id, "type": "function", "function": {"name": "read_context_message",
              "arguments": json.dumps({"message_id": source, "offset": 0})}}
             for call_id, source in [("provider-reused", first["user_message_id"]), ("bad-source", "not-a-uuid")]]
    batch = {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": "Reading the supplied record.", "tool_calls": calls,
    }}]}
    report = "Only a user statement was available; the second record could not be read."
    reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]}
    app.replies = [batch, reply]
    assert supervised(app, ONCE + "worker.main()").wait(timeout=25) == 0, app.log_text()
    assert app.history(conversation)["messages"][-1]["content"] == report
    first_round_results = app.calls[-1]["body"]["messages"][-2:]
    assert [item["role"] for item in first_round_results] == ["tool", "tool"]
    assert json.loads(first_round_results[0]["content"])["content"] == first_user
    assert json.loads(first_round_results[1]["content"])["status"] == "unavailable"

    newer = "Compare the historical record to this new question."
    assert app.send(conversation, newer).status_code == 202
    app.replies = [batch, app.reply]
    assert supervised(app, ONCE + "worker.main()").wait(timeout=25) == 0, app.log_text()
    assert len(app.calls) == 4 and not app.reply_overflow
    previous_user, assistant, first_tool, second_tool, final_reply, current = app.calls[2]["body"]["messages"][2:]
    assert previous_user == {"role": "user", "content": first_user}
    assert assistant["content"] == "Reading the supplied record."
    assert [c["function"] for c in assistant["tool_calls"]] == [c["function"] for c in calls]
    historical_ids = [call["id"] for call in assistant["tool_calls"]]
    assert len(set(historical_ids)) == 2 and set(historical_ids).isdisjoint({"provider-reused", "bad-source"})
    assert first_tool["role"] == second_tool["role"] == "tool"
    assert [first_tool["tool_call_id"], second_tool["tool_call_id"]] == historical_ids
    assert json.loads(first_tool["content"]) == {
        "status": "read", "archive_body_omitted": True, "message_id": first["user_message_id"],
    }
    assert json.loads(second_tool["content"]) == {
        "status": "unavailable", "archive_body_omitted": True, "message_id": "not-a-uuid",
    }
    assert json.dumps(app.calls[2]["body"], ensure_ascii=False).count(first_user) == 1
    assert final_reply == {"role": "assistant", "content": report}
    assert current == {"role": "user", "content": newer}
    assert app.calls[3]["body"]["messages"][-2:] == first_round_results
    assert [message["content"] for message in app.history(conversation)["messages"]] == [
        first_user, report, newer, "模型审计回答",
    ]


def test_conversation_turn_rejects_repeated_model_wire_id_before_next_request(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="4096", FAULTLENS_MODEL_CONTEXT_TOKENS="4224",
                   FAULTLENS_MAX_CONTEXT_BYTES="16384")
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, "Read the supplied context.")
    assert accepted.status_code == 202
    source_id = accepted.json()["user_message_id"]
    reply = {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
        "id": "repeated-wire-id", "type": "function", "function": {"name": "read_context_message",
            "arguments": json.dumps({"message_id": source_id, "offset": 0})},
    }]}}]}
    app.replies = [reply, reply]
    app.worker()

    history = app.history(conversation, "failed")
    turn, = history["turns"]
    assert turn["error_code"] == "invalid_model_request"
    assert turn["assistant_message_id"] is None and history["active_investigation"] is None
    assert len(app.calls) == 2 and not app.reply_overflow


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
    assert body["evidence"] == []
    call, = body["tool_calls"]
    assert call == {"id": str(UUID(call["id"])), "tool_name": "read_context_message", "model_turn": 1,
                    "call_index": 0, "status": "completed" if own_source else "failed", "result": {}}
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
        assert conn.execute("SELECT t.result_type FROM investigation_turns it JOIN turns t "
                            "ON (t.conversation_id,t.id)=(it.conversation_id,it.turn_id) "
                            "WHERE it.investigation_id=%s AND it.turn_id=%s",
                            (investigation["id"], turn["id"])).fetchone() == ("report",)


def test_conversation_can_reference_another_turn_report_without_inheriting_execution(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="4096", FAULTLENS_MODEL_CONTEXT_TOKENS="4224",
                   FAULTLENS_MAX_CONTEXT_BYTES="16384")
    app.start()
    source_conversation = app.create()
    accepted = app.send(source_conversation, "原始用户陈述：队列出现延迟。")
    assert accepted.status_code == 202, accepted.text
    source_id = accepted.json()["user_message_id"]
    tool_call = {"id": "original-read-id", "type": "function", "function": {"name": "read_context_message",
                 "arguments": json.dumps({"message_id": source_id, "offset": 0})}}
    report = "## 历史材料核查\n仅有用户陈述，尚未验证现场。"
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [tool_call]}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "这份历史报告未验证现场。"}}]},
    ]
    app.worker()
    delivered = app.history(source_conversation, "handed_off")
    investigation_id = delivered["active_investigation"]["id"]
    report_id = delivered["messages"][-1]["id"]
    assert delivered["messages"][-1]["content"] == report
    response = app.client.get("/api/investigations/references")
    assert response.status_code == 200, response.text
    assert response.json()["investigations"] == [{
        "id": investigation_id, "status": "completed", "report_id": report_id, "report": report,
    }]

    target = app.create()
    accepted_reference = app.send(target, "解释这份历史报告。", reference_ids=[investigation_id])
    assert accepted_reference.status_code == 202, accepted_reference.text
    history = app.history(target, "succeeded")
    assert history["active_investigation"] is None
    assert history["messages"][0]["references"] == [{
        "investigation_id": investigation_id, "status": "completed", "report_id": report_id,
        "report": report, "report_unavailable_reason": None, "evidence": [],
    }]
    assert len(app.calls) == 3 and not app.reply_overflow
    request = app.calls[-1]["body"]
    reference, = runtime_items(request, "referenced_reports")
    assert reference["data"] == [{
        "message_id": accepted_reference.json()["user_message_id"], "investigation_id": investigation_id,
        "status": "completed", "report_id": report_id, "report": report,
    }]
    assert not runtime_items(request, "running_investigation")
    assert not runtime_items(request, "tcp_tls_authorizations")
    assert not runtime_items(request, "http_health_authorizations")
    assert not any(item["role"] == "tool" or item.get("tool_calls") for item in request["messages"])
    assert "original-read-id" not in json.dumps(request, ensure_ascii=False)
    assert "原始用户陈述：队列出现延迟。" not in json.dumps(request, ensure_ascii=False)


def test_conversation_report_commit_fault_leaves_no_formal_delivery(app: Harness) -> None:
    """Reject the report transaction at COMMIT, after all delivery writes."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start()
    conversation = app.create()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("""
            CREATE FUNCTION reject_report_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT 1 FROM turns WHERE conversation_id=NEW.conversation_id
                           AND id=NEW.turn_id AND result_type='report') THEN
                    RAISE EXCEPTION 'fixture report delivery rollback';
                END IF;
                RETURN NEW;
            END $$
            """)
        conn.execute("""
            CREATE CONSTRAINT TRIGGER reject_report_delivery
            AFTER INSERT ON investigation_turns DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION reject_report_delivery()
            """)

    content = "请核查本条用户陈述：队列延迟 20 秒"
    accepted = app.send(conversation, content)
    assert accepted.status_code == 202, accepted.text
    turn_id = accepted.json()["id"]
    source_id = accepted.json()["user_message_id"]
    read = {"id": "read-before-report", "type": "function", "function": {"name": "read_context_message",
            "arguments": json.dumps({"message_id": source_id, "offset": 0})}}
    report = "队列延迟是用户陈述，不构成现场证据。"
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
    ]
    app.worker()

    deadline = time.monotonic() + 10
    while '"event": "turn_delivery_persistence_failed"' not in app.log_text():
        assert time.monotonic() < deadline, app.log_text()
        threading.Event().wait(0.05)
    history = app.history(conversation, "running")
    turn, = history["turns"]
    assert turn["id"] == turn_id and not turn["can_retry"]
    assert turn["assistant_message_id"] is None and turn["investigation_id"] is None
    assert "result_type" not in turn and turn["error_code"] is None
    assert history["active_investigation"] is None
    assert [(item["role"], item["content"]) for item in history["messages"]] == [("user", content)]
    assert app.history(conversation) == history
    assert len(app.calls) == 2 and not app.reply_overflow
    read_result = json.loads(app.calls[-1]["body"]["messages"][-1]["content"])
    assert read_result.get("message_id") == source_id and read_result.get("content") == content


def _queue_turn_with_context_reads(app: Harness, content: str) -> tuple[str, dict[str, Any]]:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768")
    app.start()
    conversation = app.create()
    response = app.send(conversation, content)
    assert response.status_code == 202, response.text
    accepted = response.json()
    source_id = accepted["user_message_id"]
    # Reading the submitted message counts as investigative work without any external observation.
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": f"read-{index}", "type": "function", "function": {"name": "read_context_message",
                "arguments": json.dumps({"message_id": source_id, "offset": 0})},
        }]}}]} for index in range(1, 30)
    ]
    return conversation, accepted


def test_conversation_turn_delivers_report_on_final_round_without_compensation(app: Harness) -> None:
    content = "检查用户陈述：队列延迟 20 秒"
    conversation, accepted = _queue_turn_with_context_reads(app, content)
    report = "## 队列延迟核查\n现有材料仅为用户陈述；原因未知，下一步核查延迟指标。"
    final_requested, release_final = threading.Event(), threading.Event()

    def final_reply(_: dict[str, Any]) -> dict[str, Any]:
        final_requested.set()
        if not release_final.wait(10):
            raise TimeoutError("test did not release the final report reply")
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]}

    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "10"
    app.replies.append(final_reply)
    app.worker()
    try:
        assert final_requested.wait(15), app.log_text()
        before = app.history(conversation, "running")
        (pending_turn,) = before["turns"]
        assert pending_turn["id"] == accepted["id"] and pending_turn["assistant_message_id"] is None
        assert before["active_investigation"] is None
        assert [(message["role"], message["content"]) for message in before["messages"]] == [("user", content)]
    finally:
        release_final.set()

    # The first terminal history read must contain the assistant body and completed Investigation together.
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == accepted["id"] and turn["result_type"] == "report" and turn["report_id"] is None
    assert turn["user_message_id"] == accepted["user_message_id"]
    assert [(message["id"], message["role"], message["content"]) for message in history["messages"]] == [
        (accepted["user_message_id"], "user", content),
        (turn["assistant_message_id"], "assistant", report),
    ]
    investigation_id = turn["investigation_id"]
    assert history["active_investigation"] == {"id": investigation_id, "status": "completed", "waiting_question": None}
    response = app.client.get(f"/api/investigations/{investigation_id}")
    assert response.status_code == 200, response.text
    view = response.json()
    assert view["id"] == investigation_id and view["status"] == "completed"
    assert view["display_name"] == "队列延迟核查" and view["report"] == report
    assert view["report_available"] and view["report_id"] is None
    assert view["turns"] == [{
        "id": accepted["id"], "result_type": "report", "user_message_id": accepted["user_message_id"],
        "assistant_message_id": turn["assistant_message_id"], "assistant_content": report,
        "error_code": None, "error_message": None,
    }]
    assert all(message["references"] == [] for message in history["messages"])
    assert view["evidence"] == view["related_investigations"] == []
    assert len(view["tool_calls"]) == 29
    for index, call in enumerate(view["tool_calls"], 1):
        assert call == {"id": str(UUID(call["id"])), "tool_name": "read_context_message", "model_turn": index,
                        "call_index": 0, "status": "completed", "result": {}}
    public = response.text + json.dumps(history, ensure_ascii=False)
    assert all(field not in public for field in ('"tool_call_id"', '"arguments"', '"turn_checkpoint"', '"message_id"'))
    assert all(f'"read-{index}"' not in public for index in range(1, 30))

    assert len(app.calls) == 30 and not app.reply_overflow
    requests = [call["body"] for call in app.calls]
    assert all(request["tools"] for request in requests[:-1])
    assert all(tool["function"]["name"] != "submit_report" for request in requests for tool in request["tools"])
    final_round = requests[-1]
    assert final_round["tools"] == [] and final_round["max_tokens"] == 128
    instruction, = [message["content"] for message in final_round["messages"]
                    if message["role"] == "system" and "final investigation report" in message["content"]]
    tool_history, = runtime_items(final_round, "turn_tool_history")
    last_read = tool_history["data"][-1]
    assert last_read["tool_call_id"] == "read-29"
    assert json.loads(last_read["content"]) == {
        "message_id": accepted["user_message_id"], "source": "user", "content": content,
        "offset": 0, "next_offset": None, "complete": True, "kind": "original_message",
    }

    # Neither the durable job count nor request-only checkpoint guidance has a public read model.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name FROM procrastinate_jobs").fetchall() == [("faultlens.answer",)]
        model_turn, checkpoint = conn.execute("SELECT model_turn,turn_checkpoint FROM turns WHERE id=%s",
                                             (accepted["id"],)).fetchone()
    assert model_turn == 30
    assert checkpoint is None


@pytest.mark.parametrize("compensation_succeeds", [True, False], ids=["handoff", "failed"])
def test_conversation_turn_compensates_once_after_truncated_final_round(app: Harness, compensation_succeeds: bool) -> None:
    conversation, accepted = _queue_turn_with_context_reads(app, "检查用户陈述：队列延迟 20 秒")
    report = "用户报告队列延迟，仍需核查延迟指标。"
    notice = "调查已达到最大迭代次数，无法继续执行工具。当前调查尚未完成，请根据已有结果继续处理。"
    app.replies.extend([
        {"choices": [{"finish_reason": "length", "message": {"role": "assistant", "content": "截断正文"}}]},
        {"choices": [{"finish_reason": "stop" if compensation_succeeds else "length", "message": {
            "role": "assistant", "content": report if compensation_succeeds else "截断交接",
        }}]},
    ])
    app.worker()
    history = app.history(conversation, "handed_off" if compensation_succeeds else "failed")
    turn, = history["turns"]
    assistant = history["messages"][-1]
    content = report if compensation_succeeds else notice
    assert turn["id"] == accepted["id"] and turn["assistant_message_id"] == assistant["id"]
    assert (assistant["role"], assistant["content"]) == ("assistant", content)
    if compensation_succeeds:
        assert turn["result_type"] == "handoff"
        assert history["active_investigation"]["status"] == "running"
    else:
        assert turn["error_code"] == "invalid_model_response" and turn["error_message"] == notice
        assert turn["investigation_id"] is None and history["active_investigation"] is None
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
    assert checkpoint is None


def test_conversation_turn_rejects_tool_returned_on_final_round_without_compensation(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768")
    app.start()
    conversation = app.create()
    content = "检查用户陈述：队列延迟 20 秒"
    accepted = app.send(conversation, content)
    assert accepted.status_code == 202, accepted.text
    source_id = accepted.json()["user_message_id"]
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": f"read-{index}", "type": "function", "function": {"name": "read_context_message",
                "arguments": json.dumps({"message_id": source_id, "offset": 0})},
        }]}}]} for index in range(1, 31)
    ]
    app.worker()

    history = app.history(conversation, "failed")
    turn, = history["turns"]
    assert turn["id"] == accepted.json()["id"]
    assert turn["error_code"] == "tools_returned_when_disabled"
    assert turn["assistant_message_id"] is None and turn["investigation_id"] is None
    assert turn["report_id"] is None and "result_type" not in turn
    assert history["active_investigation"] is None
    assert [(message["id"], message["role"], message["content"]) for message in history["messages"]] == [
        (source_id, "user", content),
    ]
    assert len(app.calls) == 30 and not app.reply_overflow
    assert all(call["body"]["max_tokens"] == 128 for call in app.calls)
    assert app.calls[29]["body"]["tools"] == []
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        wal = conn.execute(
            "SELECT assistant_step_seq,call_index,tool_name FROM tool_calls "
            "WHERE turn_id=%s ORDER BY assistant_step_seq,call_index", (turn["id"],),
        ).fetchall()
        model_turn, checkpoint = conn.execute(
            "SELECT model_turn,turn_checkpoint FROM turns WHERE id=%s", (turn["id"],),
        ).fetchone()
    assert wal == [(step, 0, "read_context_message") for step in range(0, 58, 2)]
    assert model_turn == 30 and checkpoint is None


@pytest.mark.parametrize("case", ["multiple", "other-tool", "blank-scope"])
def test_conversation_rejects_old_handoff_shapes_without_investigation_job(app: Harness, case: str) -> None:
    """The old handoff is not an option even when repeated or malformed."""
    create = {"id": "legacy-handoff", "type": "function", "function": {
        "name": "another_tool" if case == "other-tool" else "create_investigation",
        "arguments": json.dumps({"question": "Why is the service slow?", "scope": "  " if case == "blank-scope" else "User report only"}),
    }}
    calls = [create, {**create, "id": "second-legacy-handoff"}] if case == "multiple" else [create]
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": calls,
    }}]}]
    app.start(worker=True)
    conversation = app.create()
    accepted = app.send(conversation, "Why is the service slow?")
    assert accepted.status_code == 202, accepted.text
    rejected = app.history(conversation, "failed")
    turn, = rejected["turns"]
    assert turn["id"] == accepted.json()["id"]
    assert turn["error_code"] == "unsupported_tool_call"
    assert turn["assistant_message_id"] is None and turn["investigation_id"] is None
    assert rejected["active_investigation"] is None
    assert len(app.calls) == 1 and not app.reply_overflow
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name,args FROM procrastinate_jobs").fetchall() == [
            ("faultlens.answer", {"turn_id": turn["id"]}),
        ]


def test_new_independent_submission_is_gone_without_creating_work(app: Harness) -> None:
    app.start()
    body = {"question": "Why is checkout slow?", "submission_id": str(uuid4())}
    for _ in range(2):
        response = app.client.post("/api/investigations", json=body)
        assert response.status_code == 410, response.text
        assert "POST /api/conversations" in response.json()["detail"]
        assert "/api/conversations/{conversation_id}/messages" in response.json()["detail"]
    assert app.client.get("/api/conversations").json()["conversations"] == []
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT id FROM investigations").fetchall() == []
        assert conn.execute("SELECT id FROM turns").fetchall() == []
        assert conn.execute("SELECT id FROM messages").fetchall() == []
        assert conn.execute("SELECT id FROM procrastinate_jobs").fetchall() == []
    assert not app.calls


def test_legacy_answer_cannot_enqueue_but_ordinary_message_can(app: Harness) -> None:
    from legacy_handoff_fixture import seed_legacy_queued_handoff

    app.start()
    conversation = app.create()
    legacy_id = seed_legacy_queued_handoff(app, conversation, "Investigate checkout", scope="checkout")
    question_id = str(uuid4())
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(
            "UPDATE investigations SET status='waiting_user',waiting_question=%s WHERE id=%s",
            (psycopg.types.json.Jsonb({"id": question_id, "question": "Which region?",
                                      "missing_information_significance": "Limits scope", "tool_call_id": "q1"}), legacy_id),
        )
        before = conn.execute("SELECT id,task_name,status FROM procrastinate_jobs ORDER BY id").fetchall()

    answer = "Check the eastern region"
    retired = app.client.post(f"/api/investigations/{legacy_id}/answer", json={"question_id": question_id, "answer": answer})
    assert retired.status_code == 410, retired.text
    bound = app.client.post(f"/api/conversations/{conversation}/messages", json={
        "submission_id": str(uuid4()), "content": answer, "investigation_id": legacy_id, "question_id": question_id,
    })
    assert bound.status_code == 410, bound.text
    assert app.client.get(f"/api/investigations/{legacy_id}").json()["waiting_question"]["question"] == "Which region?"
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT id,task_name,status FROM procrastinate_jobs ORDER BY id").fetchall() == before
        assert conn.execute("SELECT count(*) FROM messages WHERE conversation_id=%s", (conversation,)).fetchone() == (1,)

    ordinary = app.send(conversation, answer)
    assert ordinary.status_code == 202, ordinary.text
    assert ordinary.json()["status"] == "queued"
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        jobs = conn.execute("SELECT task_name,args FROM procrastinate_jobs ORDER BY id").fetchall()
        assert jobs[-1] == ("faultlens.answer", {"turn_id": ordinary.json()["id"]})
        assert len(jobs) == len(before) + 1
    assert not app.calls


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


def test_investigation_is_a_display_group_not_model_context(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="4096", FAULTLENS_MODEL_CONTEXT_TOKENS="4224",
                   FAULTLENS_MAX_CONTEXT_BYTES="16384")
    app.start()
    conversation = app.create()

    def ask(wire_id: str, question: str) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": wire_id, "type": "function", "function": {
                "name": "ask_user", "arguments": json.dumps({
                    "question": question, "missing_information_significance": "Scope the investigation",
                }),
            }}],
        }}]}

    def prose(body: str) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": body}}]}

    def send(body: str, replies: list[Any], status: str) -> dict[str, Any]:
        app.replies.extend(replies)
        response = app.send(conversation, body)
        assert response.status_code == 202, response.text
        history = app.history(conversation, status)
        assert history["turns"][-1]["id"] == response.json()["id"]
        return history

    def group(investigation_id: str) -> dict[str, Any]:
        response = app.client.get(f"/api/investigations/{investigation_id}")
        assert response.status_code == 200, response.text
        return response.json()

    app.replies = []
    app.worker()
    baseline = send("Ordinary question before an investigation", [prose("Earlier answer")], "succeeded")
    assert baseline["active_investigation"] is None
    first = send("Investigate the slow service", [ask("group-first", "Which region?")], "handed_off")
    first_turn = first["turns"][-1]
    investigation = first["active_investigation"]["id"]
    assert first["active_investigation"]["status"] == "running"

    ordinary = send("A related definition, please", [prose("A short definition")], "succeeded")
    assert ordinary["active_investigation"] == first["active_investigation"]
    assert ordinary["turns"][-1]["investigation_id"] is None
    request = app.calls[-1]["body"]
    assert not runtime_items(request, "running_investigation")
    assert investigation not in json.dumps(request)
    dialogue = [m for m in request["messages"] if m["role"] != "tool" and not m.get("tool_calls")]
    assert [(m["role"], m["content"]) for m in dialogue[-5:]] == [
        ("user", "Ordinary question before an investigation"), ("assistant", "Earlier answer"),
        ("user", "Investigate the slow service"), ("assistant", "Which region?"),
        ("user", "A related definition, please"),
    ]

    second = send("In the EU", [ask("group-second", "Since when?")], "succeeded")
    second_turn = second["turns"][-1]
    assert second["active_investigation"] == first["active_investigation"]
    assert second_turn["investigation_id"] == investigation
    assert group(investigation)["status"] == "running"

    failure = send("An unavailable response", [{"choices": []}], "failed")
    failed_turn = failure["turns"][-1]
    assert failed_turn["investigation_id"] == investigation
    assert failure["active_investigation"] == first["active_investigation"]

    report = "## Regional findings\nThe region and time window are user statements."
    read = {"id": "group-read", "type": "function", "function": {"name": "read_context_message",
            "arguments": json.dumps({"message_id": first_turn["user_message_id"], "offset": 0})}}
    completed = send("Since 14:00, please finish the report", [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]},
        prose(report),
    ], "succeeded")
    report_turn = completed["turns"][-1]
    assert completed["active_investigation"]["id"] == investigation
    assert completed["active_investigation"]["status"] == "completed"
    assert completed["messages"][-1]["id"] == report_turn["assistant_message_id"]
    assert completed["messages"][-1]["content"] == report
    detail = group(investigation)
    assert detail["report"] == report and detail["status"] == "completed"
    assert [(turn["id"], turn["result_type"]) for turn in detail["turns"]] == [
        (first_turn["id"], "handoff"), (second_turn["id"], "handoff"),
        (failed_turn["id"], "failed"), (report_turn["id"], "report"),
    ]

    unlinked_failure = send("Another unavailable response", [{"choices": []}], "failed")
    assert unlinked_failure["turns"][-1]["investigation_id"] is None
    assert unlinked_failure["active_investigation"] == completed["active_investigation"]
    next_group = send("Investigate another symptom", [ask("group-next", "Which service?")], "handed_off")
    assert next_group["active_investigation"]["status"] == "running"
    assert next_group["active_investigation"]["id"] != investigation
    assert group(investigation) == detail
    assert len(app.calls) == 9 and not app.reply_overflow


def test_ordinary_message_continues_running_handoff_in_its_own_turn(app: Harness) -> None:
    """A native handoff uses ordinary message admission, not an investigation job or supplement."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192", FAULTLENS_MODEL_TIMEOUT_SECONDS="12")
    app.start()
    conversation = app.create()
    opening = "调查服务发布后变慢的原因"
    first = app.send(conversation, opening)
    assert first.status_code == 202, first.text
    origin = first.json()
    question = "超时从什么时候开始？"
    followup = "请注意 14:00 开始出现超时"
    report = "## 发布后超时核查\n用户称 14:00 起出现超时，原因仍待核实。"
    ask = {"id": "handoff-private-call", "type": "function", "function": {
        "name": "ask_user", "arguments": json.dumps({
            "question": question, "missing_information_significance": "仅供本轮执行的时间范围说明",
        }),
    }}
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": [ask],
    }}]}]
    app.worker()
    initial = app.history(conversation, "handed_off")
    investigation_id = initial["turns"][0]["investigation_id"]
    assert initial["active_investigation"] == {"id": investigation_id, "status": "running", "waiting_question": None}
    assert len(app.calls) == 1

    read = {"id": "continuation-read", "type": "function", "function": {
        "name": "read_context_message", "arguments": json.dumps({"message_id": origin["user_message_id"], "offset": 0}),
    }}
    continuation_started = threading.Event()
    release_continuation = threading.Event()

    def blocked_read(_request):
        continuation_started.set()
        assert release_continuation.wait(timeout=10)
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]}

    app.replies = [blocked_read, {"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": report,
    }}]}]
    identity = str(uuid4())
    response = app.send(conversation, followup, identity)
    assert response.status_code == 202, response.text
    accepted = response.json()
    assert accepted["status"] == "queued" and accepted["id"] != origin["id"]
    stale = {"content": "拒收草稿", "submission_id": str(uuid4()), "supplement_turn_id": accepted["id"]}
    try:
        assert continuation_started.wait(timeout=10), app.log_text()
        running = app.history(conversation, "running")
        assert app.send(conversation, "拒收草稿").status_code == 409
        assert app.client.post(f"/api/conversations/{conversation}/messages", json=stale).status_code == 410
        assert app.send(conversation, followup, identity).json() == accepted
        assert app.send(conversation, "冲突内容", identity).status_code == 409
        assert app.history(conversation) == running
        assert [(message["role"], message["content"]) for message in running["messages"]] == [
            ("user", opening), ("assistant", question), ("user", followup),
        ]
        assert "can_submit_supplement" not in running and "supplement_turn_id" not in running
    finally:
        release_continuation.set()

    history = app.history(conversation, "succeeded")
    assert app.client.post(f"/api/conversations/{conversation}/messages", json=stale).status_code == 410
    assert app.history(conversation) == history
    detail_response = app.client.get(f"/api/investigations/{investigation_id}")
    assert detail_response.status_code == 200, detail_response.text
    detail = detail_response.json()
    assert history["active_investigation"] == {"id": investigation_id, "status": "completed", "waiting_question": None}
    assert history["supplements"] == []
    assert [(turn["id"], turn["user_message_id"], turn["result_type"], turn["investigation_id"])
            for turn in history["turns"]] == [
        (origin["id"], origin["user_message_id"], "handoff", investigation_id),
        (accepted["id"], accepted["user_message_id"], "report", investigation_id),
    ]
    safe_history = [("user", opening), ("assistant", question), ("user", followup)]
    assert [(item["role"], item["content"]) for item in history["messages"]] == [*safe_history, ("assistant", report)]
    assert detail["status"] == "completed" and detail["report_available"] and detail["report"] == report
    # The origin's one-line handoff remains the title after later delivery.
    assert detail["display_name"] == question
    assert [(turn["id"], turn["assistant_content"]) for turn in detail["turns"]] == [
        (origin["id"], question), (accepted["id"], report),
    ]
    selector = app.client.get("/api/investigations/references")
    assert selector.status_code == 200, selector.text
    assert selector.json()["investigations"] == [{
        "id": investigation_id, "status": "completed",
        "report_id": history["turns"][-1]["assistant_message_id"], "report": report,
    }]
    # Unlike the public views, this assertion guards the storage contract:
    # only the assistant message owns prose; links carry no copied result.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        rows = conn.execute("""
            SELECT t.response,it.result_type,t.result_type,t.investigation_id FROM investigation_turns it
            JOIN turns t ON (t.conversation_id,t.id)=(it.conversation_id,it.turn_id)
            WHERE it.investigation_id=%s ORDER BY t.turn_seq
        """, (investigation_id,)).fetchall()
        assert conn.execute("SELECT display_name FROM investigations WHERE id=%s", (investigation_id,)).fetchone() == (None,)
    assert [stored[1:] for stored in rows] == [(None, "handoff", None), (None, "report", None)]
    assert question not in json.dumps(rows[0][0], ensure_ascii=False)
    assert report not in json.dumps(rows[1][0], ensure_ascii=False)
    receipt = rows[0][0]["question_receipt"]
    assert receipt["status"] == "question" and receipt["call_id"] == "handoff-private-call"
    UUID(receipt["question_id"])

    first_request, continuation, report_round = [call["body"] for call in app.calls]
    assert not app.reply_overflow
    assert runtime_items(first_request, "running_investigation") == []
    assert runtime_items(continuation, "running_investigation") == []
    assert runtime_items(continuation, "referenced_reports") == []
    previous, calls, tool, question_message, latest = continuation["messages"][-5:]
    assert [previous, question_message, latest] == [{"role": role, "content": content} for role, content in safe_history]
    control, = calls["tool_calls"]
    assert control["function"]["name"] == "ask_user"
    assert json.loads(control["function"]["arguments"])["question"] == "[Delivered as the assistant message.]"
    assert tool["tool_call_id"] == control["id"]
    assert json.loads(tool["content"]) == {"status": "question", "question_id": receipt["question_id"],
                                           "call_id": control["id"]}
    assert json.dumps(continuation, ensure_ascii=False).count(question) == 1
    assert {tool["function"]["name"] for tool in continuation["tools"]} == {"ask_user", "read_context_message"}
    tool_result = report_round["messages"][-1]
    assert tool_result["role"] == "tool" and tool_result["tool_call_id"] == read["id"]
    assert json.loads(tool_result["content"]) == {
        "kind": "original_message", "message_id": origin["user_message_id"], "source": "user",
        "content": opening, "offset": 0, "next_offset": None, "complete": True,
    }
    for payload in (detail_response.text, json.dumps(history, ensure_ascii=False),
                    json.dumps(continuation, ensure_ascii=False), json.dumps(report_round, ensure_ascii=False)):
        assert "handoff-private-call" not in payload and "question_receipt" not in payload
        assert "仅供本轮执行的时间范围说明" not in payload

    # The completed Investigation remains selected for history, not for execution.
    ordinary = "什么是指数退避？"
    answer = "指数退避是按指数增长的间隔重试。"
    app.replies.append({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": answer}}]})
    response = app.send(conversation, ordinary)
    assert response.status_code == 202, response.text
    fresh = response.json()
    assert fresh["status"] == "queued" and fresh["id"] not in {origin["id"], accepted["id"]}
    after = app.history(conversation, "succeeded")
    assert after["active_investigation"] == history["active_investigation"]
    assert after["supplements"] == []
    assert after["turns"][:-1] == history["turns"]
    turn = after["turns"][-1]
    assert (turn["id"], turn["user_message_id"]) == (fresh["id"], fresh["user_message_id"])
    assert turn["investigation_id"] is None and "result_type" not in turn
    assert after["messages"][:-2] == history["messages"]
    assert [(item["role"], item["content"]) for item in after["messages"][-2:]] == [
        ("user", ordinary), ("assistant", answer),
    ]
    assert app.client.get(f"/api/investigations/{investigation_id}").json() == detail

    assert len(app.calls) == 4 and not app.reply_overflow
    fresh_request = app.calls[-1]["body"]
    for kind in ("running_investigation", "referenced_reports", "turn_tool_history"):
        assert runtime_items(fresh_request, kind) == []
    fresh_history = [*safe_history, ("assistant", report), ("user", ordinary)]
    fresh_dialogue = [m for m in fresh_request["messages"] if m["role"] != "tool" and not m.get("tool_calls")]
    assert fresh_dialogue[-len(fresh_history):] == [
        {"role": role, "content": content} for role, content in fresh_history
    ]
    assert any(m.get("tool_call_id") == tool["tool_call_id"] for m in fresh_request["messages"])

    # The queue has no HTTP read model: inspect the actual submitted jobs, including any stray ones.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name,args FROM procrastinate_jobs ORDER BY id").fetchall() == [
            ("faultlens.answer", {"turn_id": origin["id"]}),
            ("faultlens.answer", {"turn_id": accepted["id"]}),
            ("faultlens.answer", {"turn_id": fresh["id"]}),
        ]


@pytest.mark.parametrize("retry", [False, True], ids=["new-input", "retry-original"])
def test_failed_report_compensation_reply_reaches_next_turn_as_assistant_history(app: Harness, retry: bool) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    question = "超时是从几点开始的？"
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "tool_calls": [{"id": "question-for-report", "type": "function", "function": {
            "name": "ask_user", "arguments": json.dumps({
                "question": question, "missing_information_significance": "用于限定查询范围。",
            }),
        }}],
    }}]}]
    app.start(worker=True)
    conversation = app.create()
    opening = "请调查队列超时"
    first = app.send(conversation, opening)
    assert first.status_code == 202, first.text
    initial = app.history(conversation, "handed_off")
    investigation = initial["active_investigation"]["id"]

    report_fragment = "不应交付的截断报告"
    handoff_fragment = "不应交付的截断交接"
    read = {"id": "read-before-truncated-report", "type": "function", "function": {
        "name": "read_context_message", "arguments": json.dumps({"message_id": first.json()["user_message_id"], "offset": 0}),
    }}
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [read]}}]},
        *[{"choices": [{"finish_reason": "length", "message": {"role": "assistant", "content": fragment}}]}
          for fragment in (report_fragment, handoff_fragment)],
    ]
    followup = "从 14:00 开始"
    accepted = app.send(conversation, followup)
    assert accepted.status_code == 202, accepted.text
    failed = app.history(conversation, "failed")
    turn = failed["turns"][-1]
    notice = failed["messages"][-1]
    assert (turn["id"], turn["result_type"], turn["assistant_message_id"]) == (
        accepted.json()["id"], "failed", notice["id"],
    )
    assert notice["role"] == "assistant" and notice["content"].strip()
    assert "最大迭代次数" not in notice["content"]
    assert turn["error_code"] == "invalid_model_response"
    assert failed["active_investigation"] == {"id": investigation, "status": "running", "waiting_question": None}
    assert [(item["role"], item["content"]) for item in failed["messages"]] == [
        ("user", opening), ("assistant", question), ("user", followup), ("assistant", notice["content"]),
    ]
    detail = app.client.get(f"/api/investigations/{investigation}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["status"] == "running" and detail.json()["report"] is None
    failed_result = detail.json()["turns"][-1]
    assert failed_result["result_type"] == "failed" and failed_result["assistant_content"] is None
    assert failed_result["error_message"] == turn["error_message"]
    assert failed_result["error_message"]
    assert len(app.calls) == 4 and not app.reply_overflow
    report_request, compensation = [call["body"] for call in app.calls[-2:]]
    assert report_request["tools"] and compensation["tools"] == []
    assert report_request["max_tokens"] == compensation["max_tokens"] == 128
    assert report_request["messages"][-1]["tool_call_id"] == read["id"]
    assert runtime_items(compensation, "turn_tool_history")[0]["data"][-1]["tool_call_id"] == read["id"]
    historical, = runtime_items(compensation, "historical_turn_tool_history")
    assert historical["source"] == "earlier_turns"
    prior, = historical["data"]
    assert prior["turn_seq"] == 1
    old_assistant, old_result = prior["messages"]
    assert old_assistant["tool_calls"][0]["function"]["name"] == "ask_user"
    assert old_assistant["tool_calls"][0]["id"] == old_result["tool_call_id"]
    prompt = "下一步可以怎么处理？"
    app.replies = [{"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": "核对超时发生前后的队列指标。",
    }}]}]
    next_turn = (app.client.post(f"/api/conversations/{conversation}/turns/{turn['id']}/retry",
                                json={"submission_id": str(uuid4())}) if retry else app.send(conversation, prompt))
    assert next_turn.status_code == 202, next_turn.text
    continued = app.history(conversation, "succeeded")
    assert continued["turns"][-1]["id"] == next_turn.json()["id"] != turn["id"]
    if retry:
        assert next_turn.json()["user_message_id"] == accepted.json()["user_message_id"]
        assert [m["content"] for m in continued["messages"] if m["role"] == "user"] == [opening, followup]
    assert continued["turns"][-2] == {**turn, "can_retry": False}
    assert len(app.calls) == 5 and not app.reply_overflow
    next_request = app.calls[-1]["body"]
    next_dialogue = [m for m in next_request["messages"] if m["role"] != "tool" and not m.get("tool_calls")]
    assert next_dialogue[-3:] == [
        {"role": "user", "content": followup},
        {"role": "assistant", "content": notice["content"]},
        {"role": "user", "content": "Retry the original user input associated with this attempt." if retry else prompt},
    ]
    if retry:
        assert sum(m.get("content") == followup for m in next_request["messages"]) == 1
    earlier_pair = [m for m in next_request["messages"] if m.get("tool_calls")]
    assert earlier_pair[0]["tool_calls"][0]["function"]["name"] == "ask_user"
    assert len(earlier_pair) == 2  # The failed Turn delivered its safe notice and prior complete batch.
    for payload in (detail.text, *(json.dumps(body, ensure_ascii=False) for body in (failed, compensation, next_request))):
        assert report_fragment not in payload and handoff_fragment not in payload


def test_independent_report_preserves_ordered_service_ranking_in_detail_and_chat_reference(app: Harness) -> None:
    """A legacy structured report keeps its ordering and identity when explicitly referenced."""
    report = {
        "coverage": "用户提供的服务异常描述，尚无现场观测",
        "certainty": "inconclusive", "conclusion": "候选原因尚未确认",
        "evidence": [], "alternatives": ["其他服务也可能受影响"],
        "gaps": ["缺少现场观测"], "recommendations": ["核对候选服务指标"],
        "risks": ["排名是假设而非确定根因"], "recovery_status": "未验证",
        "service_ranking": ["checkoutservice", "paymentservice", "frontend"],
        "recovery_judgment": {"criterion_source": "用户描述", "scope": "相关服务", "status": "insufficient", "evidence": []},
    }
    explanation = "这是尚未确认的服务排名"
    app.replies = [{"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": explanation}}]}]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start(worker=True)
    identifier = seed_legacy_completed_investigation(app, "服务为何异常？", report=report)
    detail = app.independent_detail(identifier)
    assert detail["status"] == "completed_inconclusive", detail
    assert detail["report_available"] and detail["report_id"] and detail["report"] == report
    assert detail["conversation_id"] is None and detail["source_message_id"] is None
    assert app.client.get("/api/conversations").json()["conversations"] == []

    # A real user can use the same ordered legacy report as report-only material in chat.
    conversation = app.create()
    question = "解释这份报告"
    reference_response = app.send(conversation, question, reference_ids=[identifier])
    assert reference_response.status_code == 202, reference_response.text
    session = app.history(conversation, "succeeded")
    assert [(item["role"], item["content"]) for item in session["messages"]] == [
        ("user", question), ("assistant", explanation),
    ]
    reference, = session["messages"][0]["references"]
    assert reference["investigation_id"] == identifier and reference["report_id"] == detail["report_id"]
    assert reference["report"] == report
    assert len(app.calls) == 1 and not app.reply_overflow
    item, = runtime_items(app.calls[0]["body"], "referenced_reports")
    assert item["source"] == "explicit_report_references"
    assert item["data"] == [{
        "message_id": reference_response.json()["user_message_id"], "investigation_id": identifier,
        "status": "completed_inconclusive", "report_id": detail["report_id"], "report": report,
    }]


def test_reference_selector_excludes_incomplete_investigation(app: Harness) -> None:
    """调查尚未交付正式报告时，不出现在可引用候选中。"""
    app.start()
    identifier = seed_legacy_independent_job(app, "服务为何变慢？")
    candidates = app.client.get("/api/investigations/references")
    assert candidates.status_code == 200
    assert candidates.json()["investigations"] == []
    rejected = app.client.post("/api/investigations", json={
        "question": "关联未完成调查", "submission_id": str(uuid4()), "reference_ids": [identifier],
    })
    assert rejected.status_code == 410
    conversation = app.create()
    rejected = app.send(conversation, "关联未完成调查", reference_ids=[identifier])
    assert rejected.status_code == 422
    assert app.history(conversation)["messages"] == []


def test_legacy_independent_submission_replays_without_fake_chat_message(app: Harness) -> None:
    """Historical submissions replay by their original fingerprint and retain provenance."""
    report = {"coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因", "evidence": [], "alternatives": ["其他原因未知"], "gaps": ["缺少观测"], "recommendations": ["补充指标与日志"], "risks": ["不构成根因确认"], "recovery_status": "未验证", "recovery_judgment": {"criterion_source": "Agent 根据用户描述提出的恢复判据", "scope": "用户所述服务及其恢复时间范围", "status": "insufficient", "evidence": []}}
    followup_report = {**report, "conclusion": "历史报告未验证恢复，仍需新观测"}
    app.start()
    body = {"question": "服务为什么变慢？", "submission_id": str(uuid4())}
    original_id = seed_legacy_completed_investigation(app, **body, report=report)
    with ThreadPoolExecutor(max_workers=4) as executor:
        replays = list(executor.map(lambda _: app.client.post("/api/investigations", json=body), range(4)))
    assert all(replay.status_code == 202 and replay.json() == {"id": original_id, "status": "completed_inconclusive"}
               for replay in replays)
    conflict = app.client.post("/api/investigations", json={**body, "question": "数据库为何异常？"})
    assert conflict.status_code == 409
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT task_name,args FROM procrastinate_jobs").fetchall() == [
            ("faultlens.investigate", {"investigation_id": original_id}),
        ]
    original = app.independent_detail(original_id)
    assert original["status"] == "completed_inconclusive" and original["report"] == report
    assert original["report_available"] and original["report_id"]
    assert original["conversation_id"] is None and original["source_message_id"] is None
    assert original["related_investigations"] == []
    assert app.client.get("/api/investigations/references").json()["investigations"] == [{
        "id": original_id, "status": original["status"], "report_id": original["report_id"], "report": report,
    }]
    assert app.client.get("/api/conversations").json()["conversations"] == []

    followup_body = {"question": "基于历史报告继续调查", "submission_id": str(uuid4()), "reference_ids": [original_id]}
    followup_id = seed_legacy_completed_investigation(app, **followup_body, report=followup_report)
    assert followup_id != original_id
    detail = app.independent_detail(followup_id)
    assert detail["status"] == "completed_inconclusive" and detail["report"] == followup_report
    assert detail["report_available"] and detail["report_id"] != original["report_id"]
    assert detail["conversation_id"] is None and detail["source_message_id"] is None
    assert detail["related_investigations"] == [{"referenced_investigation_id": original_id, "source_message_id": None}]
    replay = app.client.post("/api/investigations", json=followup_body)
    assert replay.status_code == 202 and replay.json() == {"id": followup_id, "status": "completed_inconclusive"}
    assert app.client.post("/api/investigations", json={**followup_body, "reference_ids": []}).status_code == 409
    assert app.client.get("/api/conversations").json()["conversations"] == []

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("UPDATE investigation_reports SET content=content WHERE investigation_id=%s", (original_id,))
    assert app.independent_detail(original_id) == original

    conversation = app.create()
    invalid_reference = app.send(conversation, "引用不存在的调查", reference_ids=[str(uuid4())])
    assert invalid_reference.status_code == 422
    assert app.history(conversation)["messages"] == []
    assert not app.calls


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
