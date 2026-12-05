"""全站认证的普通会话 HTTP 服务，禁止在 HTTP 路径调用模型。"""
import asyncio
from starlette.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from faultlens import realtime
from contextlib import asynccontextmanager
import base64
import binascii
import hmac
import logging
import time
import psycopg
from pathlib import Path
from typing import AsyncIterator
from uuid import UUID, uuid4

from fastapi import FastAPI, Request, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse
from procrastinate.exceptions import ConnectorException
from pydantic import BaseModel, ConfigDict
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.queue import create_queue
from faultlens import conversations
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.logging import configure_logging, request_id

logger = logging.getLogger("faultlens.api")


class MessageInput(BaseModel):
    """接收唯一正文内容，拒绝未知协议字段。

    Args:
        content: 用户正式文本。
    """

    model_config = ConfigDict(extra="forbid", strict=True)
    content: str


class SiteSecurity(BaseHTTPMiddleware):
    """让 API、SPA、资源和错误响应经过同一认证边界。

    Args:
        app: ASGI 应用。
        settings: 部署配置。
    """

    def __init__(self, app: object, settings: Settings) -> None:
        """保存认证配置，不输出其内容。

        Args:
            app: 下游 ASGI 应用。
            settings: 服务端认证及来源配置。
        """
        super().__init__(app)  # type: ignore[arg-type]
        self.settings = settings

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """统一认证、Origin 校验及禁止业务缓存。

        Args:
            request: 当前请求。
            call_next: 下游处理器。

        Returns:
            认证后的响应或安全拒绝响应。
        """
        token = request_id.set(uuid4().hex)
        started = time.monotonic()
        logger.info("HTTP 请求开始", extra={"event": "http_started", "method": request.method})
        try:
            try:
                response = await self._secured_request(request, call_next)
            except (psycopg.Error, ConnectorException):
                logger.exception("数据库操作失败，事务已回滚", extra={"event": "http_failed", "error_code": "database_error"})
                response = JSONResponse({"detail": "数据库操作失败"}, 503)
            except Exception:
                logger.exception("HTTP 请求发生非预期错误", extra={"event": "http_failed", "error_code": "internal_error"})
                response = JSONResponse({"detail": "服务处理失败"}, 500)
            response.headers["Cache-Control"] = "no-store"
            response.headers["X-Content-Type-Options"] = "nosniff"
            response.headers["X-Request-ID"] = request_id.get() or ""
            route = request.scope.get("route")
            logger.info("HTTP 请求结束", extra={"event": "http_completed" if response.status_code < 400 else "http_failed", "method": request.method, "path": getattr(route, "path", "/unmatched"), "status_code": response.status_code, "duration_ms": round((time.monotonic()-started)*1000)})
            return response
        finally:
            request_id.reset(token)

    async def _secured_request(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """先认证后读取请求体，禁止认证错误泄露业务信息。"""
        valid = False
        try:
            kind, encoded = request.headers.get("authorization", "").split(" ", 1)
            username, password = base64.b64decode(encoded, validate=True).decode().split(":", 1)
            valid = kind.lower() == "basic" and hmac.compare_digest(username.encode(), self.settings.auth_user.encode()) and hmac.compare_digest(password.encode(), self.settings.auth_password.encode())
        except (ValueError, UnicodeError, binascii.Error):
            pass
        if not valid:
            response: Response = JSONResponse({"detail": "需要认证"}, status_code=401, headers={"WWW-Authenticate": "Basic"})
        elif (request.headers.get("origin") is not None or request.method not in {"GET", "HEAD"}) and request.headers.get("origin") != self.settings.origin:
            response = JSONResponse({"detail": "来源不允许"}, status_code=403)
        else:
            response = await self._bounded_request(request, call_next)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    async def _bounded_request(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """在 JSON 解析前限制请求体内存，禁止压缩绕过。"""
        if request.method not in {"GET", "HEAD"}:
            if request.url.path.endswith("/messages") and request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
                return JSONResponse({"detail": "必须使用 JSON"}, 415)
            if request.headers.get("content-encoding", "identity") != "identity":
                return JSONResponse({"detail": "不支持压缩请求"}, 415)
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > self.settings.max_input * 6 + 512:
                    return JSONResponse({"detail": "请求超过限额"}, 413)
                body.extend(chunk)
            request._body = bytes(body)
        return await call_next(request)


def create_app() -> FastAPI:
    """构造全站受保护、使用独立连接池的 API。

    Returns:
        可交由 Uvicorn 工厂启动的应用。

    Raises:
        ValueError: 部署配置不完整或不支持。
    """
    configure_logging()
    settings = Settings.load()
    policy = SensitivePolicy(settings)
    queue, task = create_queue(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        """在当前进程管理连接池生命周期。"""
        app.state.pool = create_pool(settings)
        try:
            yield
        finally:
            app.state.pool.close()
            queue.close()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(SiteSecurity, settings=settings)

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request: Request, exc: RequestValidationError) -> Response:
        """只返回固定错误，避免校验异常回显敏感输入。

        Args:
            request: 当前请求。
            exc: 输入验证异常。

        Returns:
            固定的安全错误响应。
        """
        return JSONResponse({"detail": "输入格式无效"}, 422)

    @app.post("/api/conversations", status_code=201)
    def create(request: Request) -> dict[str, object]:
        """创建会话。

        Args:
            request: 当前请求。

        Returns:
            会话标识和创建时间。
        """
        return conversations.create_conversation(request.app.state.pool)

    @app.get("/api/conversations")
    def listing(request: Request) -> dict[str, object]:
        """列出会话。

        Args:
            request: 当前请求。

        Returns:
            会话列表。
        """
        return conversations.list_conversations(request.app.state.pool)

    @app.get("/api/conversations/{conversation_id}")
    def read(conversation_id: UUID, request: Request) -> dict[str, object]:
        """读取不含推理的历史。

        Args:
            conversation_id: 会话标识。
            request: 当前请求。

        Returns:
            正式消息和处理状态。
        """
        return conversations.history(request.app.state.pool, conversation_id)

    @app.get("/api/conversations/{conversation_id}/events")
    async def events(conversation_id: UUID, request: Request, cursor: str | None = None) -> Response:
        """接续当前会话视图，不绑定 Worker 生命周期。

        Args:
            conversation_id: 当前会话。
            request: 已认证请求。
            cursor: 初始游标，重连头优先。

        Returns:
            无长期数据库事务的 SSE 响应。

        Raises:
            HTTPException: 游标无效、跨范围或过期。
        """
        position = request.headers.get("last-event-id") or cursor
        if not position:
            raise HTTPException(400, "必须提供历史游标")
        await run_in_threadpool(realtime.read_batch, request.app.state.pool, conversation_id, position)

        async def stream() -> AsyncIterator[str]:
            """短事务增量读取后释放连接，断线只结束展示。"""
            current = position
            seen: dict[tuple[str, str], int] = {}
            while True:
                try:
                    changes, fragments = await run_in_threadpool(realtime.read_batch, request.app.state.pool, conversation_id, current)
                except HTTPException as exc:
                    yield realtime.event("reload_required", {"reason": "cursor_expired" if exc.status_code == 410 else "cursor_invalid"})
                    return
                for change in changes:
                    current = change.pop("cursor")
                    yield realtime.event("change", {**change, "reload": True}, current)
                for fragment in fragments:
                    key = (str(fragment["turn_id"]), str(fragment["attempt_id"]))
                    if fragment["sequence"] > seen.get(key, 0):
                        seen[key] = fragment["sequence"]
                        yield realtime.event("fragment", fragment)
                yield ": keepalive\n\n"
                await asyncio.sleep(0.2)

        return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no", "Cache-Control": "no-store"})

    @app.post("/api/conversations/{conversation_id}/messages", status_code=202)
    def send(conversation_id: UUID, body: MessageInput, request: Request) -> dict[str, object]:
        """原子接收用户输入并交给独立 Worker。

        Args:
            conversation_id: 会话标识。
            body: 正式输入。
            request: 当前请求。

        Returns:
            已排队处理及用户消息标识。
        """
        if not settings.allow_egress:
            raise HTTPException(403, "部署未许可模型外发")
        if not body.content.strip() or "\x00" in body.content:
            raise HTTPException(422, "输入为空或包含不可保存字符")
        try:
            size = len(body.content.encode("utf-8"))
        except UnicodeError:
            raise HTTPException(422, "输入编码无效") from None
        if size > settings.max_input:
            raise HTTPException(413, "输入超过限额")
        try:
            content, count = policy.process(body.content)
        except SensitiveFailure:
            raise HTTPException(422, "输入无法按部署规则安全处理") from None
        return conversations.submit(request.app.state.pool, task, conversation_id, content, count > 0)

    @app.get("/{path:path}")
    def static(path: str) -> Response:
        """在相同认证边界内提供构建后的 SPA。

        Args:
            path: 静态相对路径。

        Returns:
            已构建资源或显式不可用响应。
        """
        root = Path(__file__).resolve().parents[2] / "frontend" / "dist"
        candidate = (root / path).resolve()
        if not candidate.is_relative_to(root.resolve()) or path.startswith("api/"):
            return JSONResponse({"detail": "不存在"}, 404)
        if candidate.is_file():
            return FileResponse(candidate)
        if not Path(path).suffix and (root / "index.html").is_file():
            return FileResponse(root / "index.html")
        return JSONResponse({"detail": "静态资源尚未构建或不存在"}, 404)

    return app
