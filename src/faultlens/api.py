"""全站认证的普通会话与调查 HTTP 服务；HTTP 不调用模型。"""
import asyncio
from starlette.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from faultlens import realtime
from contextlib import asynccontextmanager
from datetime import datetime
import base64
import binascii
import hmac
import hashlib
import logging
import time
import psycopg
from pathlib import Path
from typing import Annotated, AsyncIterator, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, Request, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse
from procrastinate.exceptions import ConnectorException
from pydantic import BaseModel, ConfigDict, Field, StrictStr
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.investigation_view import canonical_evidence_detail, canonical_evidence_listing, canonical_investigation_detail
from faultlens.queue import create_queue
from faultlens import conversations
from faultlens import investigations, refresh as topology_refresh
from faultlens import tcp_handshake, tcp_tls, http_health
from faultlens.persistence.postgres import probe_approvals as approval_store
from faultlens.tools import probe_approvals
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.logging import configure_logging, request_id

logger = logging.getLogger("faultlens.api")


class TcpTlsApprovalInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    host: str = Field(min_length=1, max_length=253)
    port: int = Field(ge=1, le=65535)
    tls: bool


class ConversationTcpTlsApprovalInput(TcpTlsApprovalInput):
    safety_confirmed: bool


class HttpHealthAuthorizationInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    purpose: str = Field(min_length=1, max_length=500)
    safety_confirmed: bool
    method: str
    scheme: str
    host: str = Field(min_length=1, max_length=253)
    port: int = Field(ge=1, le=65535)
    path: str = Field(min_length=1, max_length=4096)
    parameters: list[list[StrictStr]] = Field(default_factory=list, max_length=64)
    credential_ref: str | None = Field(default=None, max_length=200)


class RefreshInput(BaseModel):
    """Exact service target and configured sources only, never arbitrary queries/URLs."""
    model_config = ConfigDict(extra="forbid", strict=True)
    scope: str = Field(min_length=1, max_length=200)
    target: str = Field(min_length=1, max_length=200)
    sources: list[Literal["tempo", "prometheus", "loki"]] = Field(min_length=1, max_length=3)
    start: Annotated[datetime, Field(strict=False)]
    end: Annotated[datetime, Field(strict=False)]
    limit: int = Field(default=20, ge=1, le=25)


class MessageInput(BaseModel):
    """接收带稳定身份的正文，拒绝未知协议字段。

    Args:
        content: 用户正式文本。
        submission_id: 同次发送跨网络重传沿用的身份。
    """

    model_config = ConfigDict(extra="forbid", strict=True)
    content: str
    submission_id: UUID = Field(strict=False)
    reference_ids: list[Annotated[UUID, Field(strict=False)]] = Field(default_factory=list, max_length=20)
    investigation_id: Annotated[UUID, Field(strict=False)] | None = None
    question_id: str | None = Field(default=None, min_length=1, max_length=64)
    supplement_turn_id: Annotated[UUID, Field(strict=False)] | None = None


class InvestigationInput(BaseModel):
    """接收不伪造会话消息的自然语言调查请求。"""

    model_config = ConfigDict(extra="forbid", strict=True)
    question: str
    submission_id: UUID = Field(strict=False)
    reference_ids: list[Annotated[UUID, Field(strict=False)]] = Field(default_factory=list, max_length=20)


class InvestigationAnswerInput(BaseModel):
    """接收必须明确关联当前待回答问题的用户回答。"""

    model_config = ConfigDict(extra="forbid", strict=True)
    question_id: str = Field(min_length=1, max_length=64)
    answer: str


class SubmissionInput(BaseModel):
    """接收主动重试的稳定操作身份。

    Args:
        submission_id: 同次重试跨网络重传沿用的身份。
    """

    model_config = ConfigDict(extra="forbid", strict=True)
    submission_id: UUID = Field(strict=False)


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
        elif (request.headers.get("origin") is not None or request.method not in {"GET", "HEAD"}) and request.headers.get("origin") not in self.settings.origins:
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
    queue, task, investigation_task = create_queue(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        """在当前进程管理连接池生命周期。"""
        app.state.pool = create_pool(settings)
        stop_cleanup = asyncio.Event()

        async def cleanup() -> None:
            """独立周期清理单批临时记录，失败显式记录后在下一周期重试。"""
            while not stop_cleanup.is_set():
                started = time.monotonic()
                logger.info("临时记录清理开始", extra={"event": "fragment_cleanup_started"})
                try:
                    count = await run_in_threadpool(realtime.cleanup_fragments, app.state.pool)
                except Exception:
                    logger.exception("临时记录清理失败", extra={"event": "fragment_cleanup_failed"})
                else:
                    logger.info("临时记录清理完成", extra={"event": "fragment_cleanup_completed", "count": count, "duration_ms": round((time.monotonic()-started)*1000)})
                try:
                    evidence_count = await run_in_threadpool(
                        investigations.cleanup_evidence, app.state.pool,
                        settings.evidence_retention_seconds, settings.evidence_retention_max_bytes,
                    )
                except Exception:
                    logger.exception("证据保留清理失败", extra={"event": "evidence_cleanup_failed"})
                else:
                    logger.info("证据保留清理完成", extra={"event": "evidence_cleanup_completed", "count": evidence_count, "duration_ms": round((time.monotonic()-started)*1000)})
                try:
                    report_count = await run_in_threadpool(
                        investigations.cleanup_reports, app.state.pool,
                        settings.report_retention_seconds, settings.report_retention_max_bytes,
                    )
                except Exception:
                    logger.exception("报告保留清理失败", extra={"event": "report_cleanup_failed"})
                else:
                    logger.info("报告保留清理完成", extra={"event": "report_cleanup_completed", "count": report_count, "duration_ms": round((time.monotonic()-started)*1000)})
                try:
                    await asyncio.wait_for(stop_cleanup.wait(), timeout=1)
                except TimeoutError:
                    continue

        cleanup_task = asyncio.create_task(cleanup())
        try:
            yield
        finally:
            stop_cleanup.set()
            await cleanup_task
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

    @app.post("/api/conversations/{conversation_id}/tcp-tls-authorizations", status_code=201)
    def approve_conversation_tcp_tls(
        conversation_id: UUID, body: ConversationTcpTlsApprovalInput, request: Request,
    ) -> dict[str, object]:
        try:
            host = probe_approvals.admit_tcp_tls(body.host, body.port, safety_confirmed=body.safety_confirmed)
        except tcp_tls.TcpTlsFailure as exc:
            raise HTTPException(422, exc.code) from None
        approval = approval_store.create_tcp_tls(
            request.app.state.pool, conversation_id, host=host, port=body.port, tls=body.tls,
        )
        if approval is None:
            raise HTTPException(404, "会话不存在")
        return approval

    @app.post("/api/conversations/{conversation_id}/http-health-authorizations", status_code=201)
    def approve_conversation_http_health(
        conversation_id: UUID, body: HttpHealthAuthorizationInput, request: Request,
    ) -> dict[str, object]:
        try:
            spec = probe_approvals.admit_http_health(
                purpose=body.purpose, safety_confirmed=body.safety_confirmed, method=body.method,
                scheme=body.scheme, host=body.host, port=body.port, path=body.path,
                parameters=body.parameters, credential_ref=body.credential_ref,
            )
        except http_health.HttpHealthFailure as exc:
            raise HTTPException(422, exc.code) from None
        approval = approval_store.create_http_health(request.app.state.pool, conversation_id, spec)
        if approval is None:
            raise HTTPException(404, "会话不存在")
        return approval

    @app.get("/api/conversations/{conversation_id}/{kind}-authorizations")
    def list_conversation_authorizations(
        conversation_id: UUID, kind: approval_store.ApprovalKind, request: Request,
    ) -> dict[str, object]:
        approvals = approval_store.list_approvals(request.app.state.pool, conversation_id, kind)
        if approvals is None:
            raise HTTPException(404, "会话不存在")
        return {"authorizations": approvals}

    @app.delete("/api/conversations/{conversation_id}/{kind}-authorizations/{authorization_id}", status_code=204)
    def revoke_conversation_authorization(
        conversation_id: UUID, kind: approval_store.ApprovalKind, authorization_id: UUID, request: Request,
    ) -> Response:
        if not approval_store.revoke_approval(request.app.state.pool, conversation_id, kind, authorization_id):
            raise HTTPException(404, "授权不存在")
        return Response(status_code=204)

    @app.post("/api/investigations", status_code=202)
    def create_independent_investigation(body: InvestigationInput, request: Request) -> dict[str, object]:
        """创建不插入伪造会话消息的独立调查。"""
        if not settings.allow_egress:
            raise HTTPException(403, "部署未许可模型外发")
        if not body.question.strip() or "\x00" in body.question:
            raise HTTPException(422, "调查问题为空或包含不可保存字符")
        try:
            encoded = body.question.encode("utf-8")
            safe_question, _ = policy.process(body.question)
        except (UnicodeError, SensitiveFailure):
            raise HTTPException(422, "调查问题无法按部署规则安全处理") from None
        if len(encoded) > settings.max_input:
            raise HTTPException(413, "调查问题超过限额")
        fingerprint = hashlib.sha256((body.question + "\0" + ",".join(sorted(str(item) for item in body.reference_ids))).encode("utf-8")).hexdigest()
        return investigations.create_independent(request.app.state.pool, investigation_task, body.submission_id,
            fingerprint, safe_question, body.reference_ids)

    @app.get("/api/investigations/references")
    def reference_candidates(request: Request) -> dict[str, object]:
        """List only completed investigations with delivered immutable reports."""
        return conversations.eligible_references(request.app.state.pool)

    @app.get("/api/investigations/{investigation_id}")
    def investigation_detail(investigation_id: UUID, request: Request) -> dict[str, object]:
        """读取调查状态及唯一正式报告。"""
        pool = request.app.state.pool
        canonical = canonical_investigation_detail(
            pool, investigation_id, retention_seconds=settings.evidence_retention_seconds, policy=policy,
        )
        return canonical if canonical is not None else investigations.detail(pool, investigation_id)

    @app.post("/api/investigations/{investigation_id}/answer", status_code=202)
    def answer_investigation(investigation_id: UUID, body: InvestigationAnswerInput, request: Request) -> dict[str, object]:
        """绑定当前稳定问题身份保存回答并原子唤醒调查。"""
        if not body.answer.strip() or "\x00" in body.answer:
            raise HTTPException(422, "回答为空或包含不可保存字符")
        try:
            encoded = body.answer.encode("utf-8")
            safe_answer, _ = policy.process(body.answer)
        except (UnicodeError, SensitiveFailure):
            raise HTTPException(422, "回答无法按部署规则安全处理") from None
        if len(encoded) > settings.max_input:
            raise HTTPException(413, "回答超过限额")
        return investigations.answer_question(request.app.state.pool, investigation_task, investigation_id, body.question_id, safe_answer)

    @app.post("/api/investigations/{investigation_id}/cancel", status_code=202)
    def cancel_investigation(investigation_id: UUID, request: Request) -> dict[str, object]:
        """接受调查取消，不把 HTTP 回执冒充已停止。"""
        return investigations.cancel(request.app.state.pool, investigation_id)

    @app.get("/api/prometheus")
    def prometheus_capabilities() -> dict[str, object]:
        """返回不含凭证的已部署 Prometheus 能力摘要。"""
        return {
            "configured": settings.prometheus_url is not None,
            "tools": list(investigations.PROMETHEUS_TOOL_NAMES) if settings.prometheus_url else [],
            "bounds": {
                "timeout_seconds": settings.prometheus_timeout,
                "max_response_bytes": settings.prometheus_max_response,
                "max_points": settings.prometheus_max_points,
            } if settings.prometheus_url else None,
        }

    @app.get("/api/loki")
    def loki_capabilities() -> dict[str, object]:
        """返回不含凭证的已部署 Loki 能力摘要。"""
        return {
            "configured": settings.loki_url is not None,
            "tools": list(investigations.LOKI_TOOL_NAMES) if settings.loki_url else [],
            "bounds": {
                "timeout_seconds": settings.loki_timeout,
                "max_response_bytes": settings.loki_max_response,
                "max_entries": settings.loki_max_entries,
                "max_points": settings.loki_max_points,
            } if settings.loki_url else None,
        }

    @app.get("/api/tempo")
    def tempo_capabilities() -> dict[str, object]:
        """返回不含凭证的已部署 Tempo 能力摘要。"""
        return {
            "configured": settings.tempo_url is not None,
            "tools": list(investigations.TEMPO_TOOL_NAMES) if settings.tempo_url else [],
            "bounds": {
                "timeout_seconds": settings.tempo_timeout,
                "max_response_bytes": settings.tempo_max_response,
                "max_traces": settings.tempo_max_traces,
            } if settings.tempo_url else None,
        }

    @app.post("/api/investigations/{investigation_id}/tcp-tls-authorizations", status_code=201)
    def approve_tcp_tls(investigation_id: UUID, body: TcpTlsApprovalInput, request: Request) -> dict[str, object]:
        """Explicitly approve one investigation-scoped host and port check."""
        try:
            return tcp_tls.approve(request.app.state.pool, investigation_id, body.host, body.port, body.tls)
        except tcp_tls.TcpTlsFailure as exc:
            raise HTTPException(409, exc.code) from None

    @app.delete("/api/investigations/{investigation_id}/tcp-tls-authorizations/{authorization_id}", status_code=204)
    def revoke_tcp_tls(investigation_id: UUID, authorization_id: UUID, request: Request) -> Response:
        """Revoke an exact investigation-scoped approval."""
        tcp_tls.revoke(request.app.state.pool, investigation_id, authorization_id)
        return Response(status_code=204)

    @app.get("/api/investigations/{investigation_id}/tcp-tls-authorizations")
    def list_tcp_tls(investigation_id: UUID, request: Request) -> dict[str, object]:
        """Read approvals and their durable execution history."""
        with request.app.state.pool.connection() as conn:
            rows = conn.execute("SELECT a.id,a.host,a.port,a.tls,a.created_at,a.revoked_at,c.status,c.result,c.created_at AS checked_at FROM tcp_tls_authorizations a LEFT JOIN tcp_tls_checks c ON c.authorization_id=a.id WHERE a.investigation_id=%s ORDER BY a.created_at,c.created_at", (investigation_id,)).fetchall()
            return {
                "checks": [dict(row) for row in rows],
                "limits": {
                    "max_tls_input_bytes": tcp_handshake.MAX_INPUT_BYTES,
                    "max_tls_output_bytes": tcp_handshake.MAX_OUTPUT_BYTES,
                    "operational_deadline_seconds": tcp_tls.MAX_TIMEOUT_SECONDS,
                    "max_concurrent_checks_per_investigation": tcp_tls.MAX_CONCURRENT_CHECKS_PER_INVESTIGATION,
                    "max_attempts_per_target": tcp_tls.MAX_ATTEMPTS_PER_TARGET,
                    "max_attempts_per_investigation": tcp_tls.MAX_TCP_ATTEMPTS_PER_INVESTIGATION,
                    "min_attempt_interval_per_target_seconds": tcp_tls.MIN_ATTEMPT_INTERVAL_SECONDS,
                    "min_attempt_interval_per_investigation_seconds": tcp_tls.MIN_TCP_ATTEMPT_INTERVAL_PER_INVESTIGATION_SECONDS,
                },
            }

    @app.get("/api/investigations/{investigation_id}/http-health-authorizations")
    def list_http_health(investigation_id: UUID, request: Request) -> dict[str, object]:
        """Read investigation-scoped HTTP approvals and bounded results."""
        return http_health.listing(request.app.state.pool, investigation_id)

    @app.post("/api/investigations/{investigation_id}/http-health-authorizations", status_code=201)
    def approve_http_health(investigation_id: UUID, body: HttpHealthAuthorizationInput, request: Request) -> dict[str, object]:
        """Approve one exact HTTP health request after explicit safety confirmation."""
        try:
            if any(len(pair) != 2 for pair in body.parameters):
                raise HTTPException(422, "HTTP 参数必须是名称和值")
            return http_health.approve(
                request.app.state.pool, investigation_id,
                purpose=body.purpose, safety_confirmed=body.safety_confirmed,
                method=body.method, scheme=body.scheme, host=body.host, port=body.port,
                path=body.path, parameters=tuple((pair[0], pair[1]) for pair in body.parameters),
                credential_ref=body.credential_ref,
            )
        except http_health.HttpHealthFailure as exc:
            raise HTTPException(422, exc.code) from None

    @app.delete("/api/investigations/{investigation_id}/http-health-authorizations/{authorization_id}", status_code=204)
    def revoke_http_health(investigation_id: UUID, authorization_id: UUID, request: Request) -> Response:
        """Revoke one exact HTTP authorization."""
        http_health.revoke(request.app.state.pool, investigation_id, authorization_id)
        return Response(status_code=204)

    @app.get("/api/investigations/{investigation_id}/evidence")
    def investigation_evidence(investigation_id: UUID, request: Request) -> dict[str, object]:
        """读取当前调查的已保存证据索引，不重新查询上游。"""
        pool = request.app.state.pool
        listing = investigations.evidence_listing(pool, investigation_id)
        known = {row["id"] for row in listing["evidence"]}
        canonical = canonical_evidence_listing(
            pool, investigation_id, retention_seconds=settings.evidence_retention_seconds, policy=policy,
        )
        return {**listing, "evidence": [*listing["evidence"], *(row for row in canonical if row["id"] not in known)]}

    @app.get("/api/investigations/{investigation_id}/evidence/{evidence_id}")
    def investigation_evidence_detail(investigation_id: UUID, evidence_id: UUID, request: Request) -> dict[str, object]:
        """读取单份历史证据快照，不重新查询上游。"""
        pool = request.app.state.pool
        try:
            return investigations.evidence_detail(pool, investigation_id, evidence_id)
        except HTTPException as exc:
            if exc.status_code != 404:
                raise
        snapshot, reason = canonical_evidence_detail(
            pool, investigation_id, evidence_id, retention_seconds=settings.evidence_retention_seconds, policy=policy,
        )
        if snapshot is not None:
            return snapshot
        if reason is not None:
            raise HTTPException(410, "证据已清理：" + ("超过配置保留期限" if reason == "expired" else "超过配置保留容量"))
        raise HTTPException(404, "证据不存在")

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
        started = time.monotonic()
        logger.info("实时订阅开始", extra={"event": "sse_started", "method": "GET", "path": "/api/conversations/{conversation_id}/events"})
        position = request.headers.get("last-event-id") or cursor
        try:
            if not position:
                raise HTTPException(400, "必须提供历史游标")
            await run_in_threadpool(realtime.read_batch, request.app.state.pool, conversation_id, position)
        except Exception:
            logger.exception("实时订阅首读失败", extra={"event": "sse_failed", "count": 0, "duration_ms": round((time.monotonic()-started)*1000)})
            raise

        async def stream() -> AsyncIterator[str]:
            """短事务释放连接，头发送后的错误只记录并结束流，不改写 JSON。"""
            current = position
            seen: dict[tuple[str, str], int] = {}
            count = 0
            failed = False
            try:
                while True:
                    try:
                        changes, fragments = await run_in_threadpool(realtime.read_batch, request.app.state.pool, conversation_id, current)
                    except HTTPException as exc:
                        failed = True
                        logger.exception("实时订阅游标失效", extra={"event": "sse_failed", "count": count, "duration_ms": round((time.monotonic()-started)*1000)})
                        yield realtime.event("reload_required", {"reason": "cursor_expired" if exc.status_code == 410 else "cursor_invalid"})
                        return
                    for change in changes:
                        current = change.pop("cursor")
                        count += 1
                        yield realtime.event("change", {**change, "reload": True}, current)
                    for fragment in fragments:
                        key = (str(fragment["turn_id"]), str(fragment["attempt_id"]))
                        if fragment["sequence"] > seen.get(key, 0):
                            seen[key] = fragment["sequence"]
                            count += 1
                            yield realtime.event("fragment", fragment)
                    yield ": keepalive\n\n"
                    await asyncio.sleep(0.2)
            except Exception:
                failed = True
                logger.exception("实时订阅读取失败，连接结束", extra={"event": "sse_failed", "count": count, "duration_ms": round((time.monotonic()-started)*1000)})
                # 响应头已经发送；只结束传输，由客户端从最后成功应用游标续接。
                return
            finally:
                if not failed:
                    logger.info("实时订阅结束", extra={"event": "sse_completed", "count": count, "duration_ms": round((time.monotonic()-started)*1000)})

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
        if body.supplement_turn_id is not None and (body.investigation_id is not None or body.question_id is not None or body.reference_ids):
            raise HTTPException(422, "本轮调查补充不能同时关联调查问题或引用报告")
        fingerprint_input = body.content + "\\0" + ",".join(sorted(str(item) for item in body.reference_ids))
        if body.investigation_id is not None or body.question_id is not None:
            fingerprint_input += f"\\0{body.investigation_id}\\0{body.question_id}"
        if body.supplement_turn_id is not None:
            # Domain-separate exact Turn submissions; keep unassociated and legacy digests unchanged.
            # The literal NUL prefix cannot occur in a validated message body.
            fingerprint_input = f"\x00supplement_turn:{body.supplement_turn_id}\x00{body.content}"
        return conversations.submit(
            request.app.state.pool, task, conversation_id, content, body.submission_id,
            hashlib.sha256(fingerprint_input.encode("utf-8")).hexdigest(), count > 0,
            body.reference_ids, investigation_task, body.investigation_id, body.question_id,
            supplement_turn_id=body.supplement_turn_id,
        )

    @app.post("/api/conversations/{conversation_id}/turns/{turn_id}/cancel", status_code=202)
    def cancel_turn(conversation_id: UUID, turn_id: UUID, request: Request) -> dict[str, object]:
        """Accept cancellation of exactly one ReAct Turn."""
        return conversations.cancel_turn(request.app.state.pool, conversation_id, turn_id)

    @app.post("/api/conversations/{conversation_id}/cancel", status_code=202)
    def cancel(conversation_id: UUID, request: Request) -> dict[str, object]:
        """接受会话处理取消，不以 HTTP 返回冒充本地已停止。

        Args:
            conversation_id: 会话身份。
            request: 已认证请求。

        Returns:
            取消进度。
        """
        return conversations.cancel(request.app.state.pool, conversation_id)

    @app.post("/api/conversations/{conversation_id}/turns/{turn_id}/retry", status_code=202)
    def retry(conversation_id: UUID, turn_id: UUID, body: SubmissionInput, request: Request) -> dict[str, object]:
        """主动重试失败原消息，不追加用户消息。

        Args:
            conversation_id: 会话身份。
            turn_id: 失败尝试身份。
            body: 稳定重试提交身份。
            request: 已认证请求。

        Returns:
            原子接收回执。

        Raises:
            HTTPException: 部署未批准模型外发或业务拒收。
        """
        if not settings.allow_egress:
            raise HTTPException(403, "部署未许可模型外发")
        return conversations.retry(request.app.state.pool, task, conversation_id, turn_id, body.submission_id)

    @app.post("/api/topology/refreshes", status_code=201)
    def create_topology_refresh(body: RefreshInput, request: Request) -> dict[str, object]:
        try:
            return topology_refresh.refresh(request.app.state.pool, settings,
                topology_refresh.RefreshRequest("manual", body.scope, body.target, tuple(body.sources), body.start, body.end, body.limit))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None

    @app.get("/api/topology/refreshes")
    def topology_refresh_results(request: Request, scope: str | None = None, target: str | None = None,
                                 investigation_id: UUID | None = None, limit: int = 50) -> dict[str, object]:
        try:
            if (investigation_id is None) == (scope is None or target is None):
                raise ValueError("provide investigation_id or both scope and target")
            return {"refreshes": topology_refresh.list_refresh_results(request.app.state.pool, settings,
                scope=scope, target=target, investigation_id=investigation_id, limit=limit)}
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None

    @app.get("/api/topology/refreshes/{refresh_id}/evidence/{evidence_id}")
    def topology_refresh_evidence(request: Request, refresh_id: UUID, evidence_id: UUID) -> dict[str, object]:
        evidence = topology_refresh.read_refresh_evidence(request.app.state.pool, settings, refresh_id, evidence_id)
        if evidence is None:
            raise HTTPException(404, "refresh evidence unavailable")
        return evidence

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
