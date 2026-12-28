"""独立原生 Worker；执行身份围栏与本机监督退出证明配合。"""
from __future__ import annotations

from contextlib import suppress
import asyncio
import json
import logging
import sys
import time
from typing import Any, cast
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from faultlens import investigations, tcp_tls, http_health, service_mappings, refresh as topology_refresh, topology
from faultlens.context import READ_CONTEXT_TOOL, compact_messages, identify_context, prepare_context, protocol_messages
from faultlens.investigation_graph import InvestigationState, build_investigation_graph, execution_config, tool_result_transition
from faultlens.harness import TurnInput, run_turn
from faultlens.investigation_view import deliver_turn
from faultlens.recovery import RecoveryCall, RecoveryDecision
from faultlens.react_loop import AgentRunInput, AgentRunStatus
from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.model import complete, ModelFailure, validate_response
from faultlens.prometheus import PrometheusFailure
from faultlens.loki import LokiFailure
from faultlens.tempo import TempoFailure
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.prompt import (
    missing_report_event, referenced_reports, render_production_request,
    request_context_message, runtime_item, split_investigation_context,
)
from faultlens.tool_pipeline import CallState, ToolCall, execute_batch, execute_call, user_progress
from faultlens.tool_registry import (
    CHAT_TOOLSET, ExecutionMode, ToolRegistry, ToolSet, build_default_registry,
    validate_tool_call, toolset_for_schemas,
)
from faultlens.logging import configure_logging
from faultlens.queue import create_queue
from faultlens.realtime import save_fragment
from faultlens.supervisor import register_worker

logger = logging.getLogger("faultlens.worker")


def _worker_tool_registry() -> ToolRegistry:
    """Compatibility entry point for the domain-owned declaration aggregate."""
    return build_default_registry()


def _tool_call_from_item(item: dict[str, Any], registry: ToolRegistry) -> ToolCall:
    function = item.get("function") if isinstance(item, dict) else None
    function = function if isinstance(function, dict) else {}
    call_id = item.get("id") if isinstance(item.get("id"), str) else "unknown"
    name = function.get("name") if isinstance(function.get("name"), str) else "unknown"
    raw_arguments = function.get("arguments")
    try:
        arguments = json.loads(raw_arguments) if isinstance(raw_arguments, str) else raw_arguments
    except (TypeError, ValueError):
        arguments = None
    try:
        mode = registry.get(name).execution_mode
    except ValueError:
        mode = ExecutionMode.SERIAL
    return ToolCall(call_id, name, arguments, mode=mode)


async def _execute_investigation_tool(
    call: ToolCall, registry: ToolRegistry, toolset: ToolSet, pool: Any,
    investigation_id: UUID, settings: Settings, policy: SensitivePolicy,
    *, model_round: int, observations_allowed: bool,
) -> Any:
    """Invoke the validated owning-domain executor for a live investigation call."""
    observation_names = set(investigations.PROMETHEUS_TOOL_NAMES) | set(investigations.LOKI_TOOL_NAMES) | set(investigations.TEMPO_TOOL_NAMES)
    declaration = validate_tool_call(registry, toolset, call.name, call.arguments)
    if call.name not in observation_names:
        return call.arguments
    try:
        return await asyncio.to_thread(
            declaration.executor, pool, investigation_id, call.call_id,
            call.name, call.arguments, settings, policy,
            model_round=model_round, observations_allowed=observations_allowed,
        )
    except (PrometheusFailure, LokiFailure, TempoFailure, SensitiveFailure, ValueError) as exc:
        code = exc.code if isinstance(exc, (PrometheusFailure, LokiFailure, TempoFailure)) else (
            "sensitive_processing_failed" if isinstance(exc, SensitiveFailure)
            else "invalid_observation_arguments"
        )
        return {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}

async def _admit_tool_call(
    pool: Any, investigation_id: UUID, model_round: int, item: dict[str, Any],
    registry: ToolRegistry, toolset: ToolSet, executor: Any, *, job_id: int, worker_run_id: UUID,
    call: ToolCall | None = None,
) -> ToolCall:
    """Run the shared admission/lifecycle boundary before domain execution."""
    function = item.get("function") if isinstance(item, dict) else None
    function = function if isinstance(function, dict) else {}
    call_id = item.get("id") if isinstance(item.get("id"), str) else "unknown"
    call = call or _tool_call_from_item(item, registry)

    def record(event: Any) -> None:
        if event.state is CallState.RUNNING:
            investigations.set_tool_lifecycle(pool, investigation_id, model_round, call_id, "running", worker_run_id=worker_run_id, job_id=job_id)
        elif event.state is CallState.FAILED:
            investigations.set_tool_lifecycle(
                pool, investigation_id, model_round, call_id, "failed", event.result,
             worker_run_id=worker_run_id, job_id=job_id)

    if call.name != "submit_report":
        investigations.record_user_progress(
            pool, investigation_id, model_round, call_id, call.name,
            job_id=job_id, worker_run_id=worker_run_id,
        )
    await execute_call(
        call, registry, toolset, executor,
        record=record, defer_settlement=True, propagate_executor_errors=True,
    )
    observation_names = set(investigations.PROMETHEUS_TOOL_NAMES) | set(investigations.LOKI_TOOL_NAMES) | set(investigations.TEMPO_TOOL_NAMES)
    if call.state is CallState.RUNNING and call.name in observation_names:
        result = call.result if isinstance(call.result, dict) else {"status": "failed", "error_code": "tool_execution_failed"}
        state = "failed" if result.get("status") in {"failed", "denied", "rejected"} else "completed"
        investigations.set_tool_lifecycle(
            pool, investigation_id, model_round, call_id, state, result,
            job_id=job_id, worker_run_id=worker_run_id,
        )
    if call.state is CallState.FAILED or call.name in observation_names:
        investigations.record_user_progress(
            pool, investigation_id, model_round, call_id, call.name, call.result,
            job_id=job_id, worker_run_id=worker_run_id,
        )
    return call


def _historical_topology_context(
    *, connection_id: str | None, observations: list[dict[str, Any]],
    mappings: list[dict[str, Any]], configured_connections: set[str],
) -> dict[str, Any]:
    """Project historical observations and verified mappings with their provenance."""
    connection_configured = connection_id in configured_connections
    relevant = [row for row in observations if connection_configured
                and row.get("connection_id") == connection_id]
    verified = [row for row in mappings if connection_configured
                and row.get("connection_id") == connection_id
                and row.get("status") == "verified" and row.get("scope") is None
                and row.get("evidence_id")]
    data = {
        "observations": [{key: row.get(key) for key in (
            "id", "connection_id", "scope", "source", "trace_id", "observed_start", "observed_end",
            "completeness", "trigger", "reason", "evidence_id", "evidence_available", "limitations", "absence", "edges",
        )} for row in relevant[:100]],
        "verified_mappings": [{key: row.get(key) for key in (
            "service", "source", "connection_id", "scope", "query_identifier", "status", "evidence_id", "recorded_at", "uncertainty",
        )} for row in verified[:100]],
    }
    return runtime_item("historical_topology", "topology_observations_and_service_mappings",
                        json.loads(json.dumps(data, ensure_ascii=False, default=str)))


def _authorization_snapshot(
    kind: str, grants: list[dict[str, Any]], policy: SensitivePolicy,
) -> dict[str, Any]:
    item = runtime_item(kind, "investigation_authorization_db", grants)
    safe_item, _ = policy.process(item)
    message = request_context_message([item])
    safe_message, _ = policy.process(message)
    if safe_item != item or safe_message != message:
        raise SensitiveFailure("授权快照包含不允许外发的内容")
    return item


def _http_health_authorization_message(pool: Any, investigation_id: UUID, policy: SensitivePolicy) -> dict[str, Any]:
    """Build a fail-closed, request-local HTTP authorization snapshot."""
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT a.id,a.spec,a.fingerprint FROM http_health_authorizations a "
            "JOIN investigations i ON i.id=a.investigation_id "
            "WHERE a.investigation_id=%s AND a.revoked_at IS NULL "
            'AND i.status IN (\'queued\',\'running\',\'waiting_user\') ORDER BY a.fingerprint COLLATE "C",a.id',
            (investigation_id,),
        ).fetchall()
    grants = [{"authorization_id": str(row["id"]), "fingerprint": row["fingerprint"], "spec": row["spec"]} for row in rows]
    return _authorization_snapshot("http_health_authorizations", grants, policy)


def _tcp_tls_authorization_message(pool: Any, investigation_id: UUID, policy: SensitivePolicy) -> dict[str, Any]:
    """Read current DB grants for one new decision; never add this to durable history."""
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT a.id,a.host,a.port,a.tls FROM tcp_tls_authorizations a "
            "JOIN investigations i ON i.id=a.investigation_id "
            "WHERE a.investigation_id=%s AND a.revoked_at IS NULL "
            "AND i.status IN ('queued','running','waiting_user') "
            "ORDER BY a.host COLLATE \"C\",a.port,a.tls,a.id",
            (investigation_id,),
        ).fetchall()
    grants = [{"authorization_id": str(row["id"]), "host": row["host"], "port": row["port"], "tls": row["tls"]} for row in rows]
    return _authorization_snapshot("tcp_tls_authorizations", grants, policy)


def _compact_investigation_messages(
    messages: list[dict[str, Any]], *, anchor_message_id: str | None,
    recent_limit: int,
) -> list[dict[str, Any]]:
    """Compact investigation history after the caller detects an over-budget request."""
    compacted = compact_messages(messages, anchor_message_id=anchor_message_id, recent_limit=recent_limit)
    return cast(list[dict[str, Any]], compacted["messages"])


async def run() -> None:
    """按部署并发运行原生 Worker，模型调用期间不持数据库事务。

    Raises:
        ValueError: 部署配置或数据库版本不支持。
        psycopg.Error: 持久化或队列访问失败。
    """
    configure_logging()
    settings = Settings.load()
    policy = SensitivePolicy(settings)
    pool = create_pool(settings)
    try:
        worker_run_id = register_worker(pool)
    except BaseException:
        pool.close()
        raise

    def owned(conn: Any, turn_id: str, attempt_id: UUID) -> dict[str, Any] | None:
        """在每个调用和写入边界检查 attempt 与未退出 worker 身份。"""
        row = conn.execute("SELECT t.id,t.status FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id WHERE t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s AND w.exited_at IS NULL AND w.reconciled_at IS NULL", (turn_id, attempt_id, worker_run_id)).fetchone()
        return dict(row) if row is not None else None

    def fail(turn_id: str, attempt_id: UUID, code: str) -> None:
        """仅在成功事务回滚后给当前领取持久化固定安全失败原因。"""
        with pool.connection() as conn:
            conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
            if owned(conn, turn_id, attempt_id) is None:
                return
            conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'", (turn_id, attempt_id, worker_run_id))
            conn.execute("UPDATE turns SET status='failed',error_code=%s,error_message=%s WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='running'", (code, "处理失败，未保存助手回答（" + code + "）", turn_id, attempt_id, worker_run_id))

    def settle_cancel(turn_id: str, attempt_id: UUID) -> None:
        """仅在本地调用已退出且仍持有当前身份时收敛取消。"""
        with pool.connection() as conn:
            conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
            if owned(conn, turn_id, attempt_id) is None:
                return
            conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'", (turn_id, attempt_id, worker_run_id))
        logger.info("会话处理已停止", extra={"event": "turn_cancelled", "turn_id": turn_id})

    async def call_until_stopped(turn_id: str, attempt_id: UUID, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None = None) -> dict[str, Any] | None:
        """轮询取消信号并等待异步调用退出，不等待远端停止证明。

        Args:
            turn_id: 当前处理尝试身份。
            attempt_id: 本次领取围栏身份。
            messages: 允许外发的正式上下文。

        Returns:
            完整模型产物；已取消时返回空，不生成替代内容。

        Raises:
            ModelFailure: 模型调用失败。
            RuntimeError: 处理记录缺失。
        """
        calling: asyncio.Task[dict[str, Any]] | None = None
        try:
            # 同一会话锁覆盖最后准入和任务创建；清理也必须覆盖事务提交失败。
            with pool.connection() as conn:
                conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
                turn = owned(conn, turn_id, attempt_id)
                if turn is None:
                    raise RuntimeError("处理记录缺失")
                if turn["status"] == "cancelling":
                    conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'", (turn_id, attempt_id, worker_run_id))
                    logger.info("调用准入前已取消", extra={"event": "turn_cancelled", "turn_id": turn_id})
                    return None
                if turn["status"] != "running":
                    raise RuntimeError("处理不再允许模型调用")
                calling = asyncio.create_task(complete(settings, messages, tools=tools))
            while True:
                done, _ = await asyncio.wait({calling}, timeout=0.05)
                with pool.connection() as conn:
                    turn = owned(conn, turn_id, attempt_id)
                if turn is None:
                    raise RuntimeError("处理记录缺失")
                if turn["status"] == "cancelling":
                    calling.cancel()
                    with suppress(asyncio.CancelledError):
                        await calling
                    settle_cancel(turn_id, attempt_id)
                    return None
                if done:
                    return await calling
        finally:
            if calling is not None and not calling.done():
                calling.cancel()
                with suppress(asyncio.CancelledError):
                    await calling

    async def execute(turn_id: str, job_id: int) -> None:
        """Claim and run an ordinary conversation Turn through Harness."""
        started = time.monotonic()
        context = {"turn_id": turn_id, "worker_run_id": str(worker_run_id), "job_id": job_id}
        attempt_id = uuid4()
        try:
            with pool.connection() as conn:
                conn.execute(
                    "SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id "
                    "WHERE t.id=%s FOR UPDATE OF c", (turn_id,),
                ).fetchone()
                turn = conn.execute(
                    "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s "
                    "WHERE id=%s AND job_id=%s AND status='queued' "
                    "AND EXISTS (SELECT 1 FROM worker_runs WHERE id=%s AND exited_at IS NULL "
                    "AND reconciled_at IS NULL) RETURNING conversation_id",
                    (attempt_id, worker_run_id, turn_id, job_id, worker_run_id),
                ).fetchone()
                if turn is None:
                    return
                conversation_id = turn["conversation_id"]
                messages = [
                    {"id": str(row["id"]), "role": row["role"], "content": row["content"]}
                    for row in conn.execute(
                        "SELECT id,role,content FROM messages WHERE conversation_id=%s ORDER BY seq",
                        (conversation_id,),
                    ).fetchall()
                ]
                summary_row = conn.execute(
                    "SELECT context_summary FROM conversations WHERE id=%s", (conversation_id,),
                ).fetchone()
                if summary_row is None:
                    raise RuntimeError("处理所属会话缺失")
                saved_summary = summary_row["context_summary"]
                referenced = conn.execute(
                    "SELECT m.id AS message_id,i.id AS investigation_id,i.status,r.id AS report_id,r.content AS report "
                    "FROM turns t JOIN message_investigation_references x ON x.message_id=t.user_message_id "
                    "JOIN messages m ON m.id=x.message_id JOIN investigations i ON i.id=x.investigation_id "
                    "JOIN investigation_reports r ON r.investigation_id=i.id WHERE t.id=%s ORDER BY x.investigation_id",
                    (turn_id,),
                ).fetchall()

            save_fragment(pool, turn_id, attempt_id, 1, "", "generating")
            safe_messages, input_count = policy.process(messages)
            reference_data: list[dict[str, Any]] = []
            if referenced:
                safe_reports, reference_count = policy.process([{
                    "message_id": str(row["message_id"]), "investigation_id": str(row["investigation_id"]),
                    "status": row["status"], "report_id": str(row["report_id"]), "report": row["report"],
                } for row in referenced])
                reference_data.append(referenced_reports(safe_reports))
                input_count += reference_count

            def chat_request(prepared: list[dict[str, Any]]) -> list[dict[str, Any]]:
                return render_production_request(prepared, data=reference_data)

            chat_registry = _worker_tool_registry()
            chat_tools = CHAT_TOOLSET.schemas(chat_registry)
            safe_messages, conversation_summary = await prepare_context(
                safe_messages, settings=settings,
                generate=lambda prompt: call_until_stopped(turn_id, attempt_id, prompt),
                saved_summary=saved_summary, tools=chat_tools, render_request=chat_request,
            )
            run_messages = protocol_messages(chat_request(safe_messages))
            sensitive_processed = input_count > 0

            async def model_call(current: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> dict[str, Any]:
                nonlocal sensitive_processed
                response = await call_until_stopped(turn_id, attempt_id, current, tools)
                if response is None:
                    raise ModelFailure("context_cancelled")
                safe_response, output_count = policy.process(response)
                sensitive_processed = sensitive_processed or output_count > 0
                return validate_response(safe_response)

            async def execute_tool(call: dict[str, Any]) -> Any:
                name = call.get("name")
                arguments = call.get("arguments")
                if name != "create_investigation" or not isinstance(arguments, dict):
                    raise ValueError("unsupported ordinary conversation tool")
                validate_tool_call(chat_registry, CHAT_TOOLSET, name, arguments)
                handoff_context = [item for item in run_messages if item.get("role") != "system"]
                result = investigations.handoff(
                    pool, investigation_task, conversation_id, UUID(turn_id), attempt_id,
                    worker_run_id, str(call.get("id", "")), arguments["question"], arguments["scope"],
                    handoff_context, sensitive_processed,
                )
                return result

            async def persist(messages_to_save: list[dict[str, Any]], result: Any) -> None:
                if conversation_summary is not None:
                    with pool.connection() as conn:
                        conn.execute(
                            "UPDATE conversations SET context_summary=%s WHERE id=%s",
                            (Jsonb(conversation_summary), conversation_id),
                        )
                await asyncio.to_thread(
                    deliver_turn, pool,
                    conversation_id if isinstance(conversation_id, UUID) else UUID(str(conversation_id)),
                    UUID(str(turn_id)), messages_to_save, result,
                )

            result = await run_turn(TurnInput(
                run=AgentRunInput(
                    run_messages, model_call, tools=chat_tools, execute_tool=execute_tool,
                    conversation_id=str(conversation_id), turn_id=turn_id,
                    worker_run_id=str(worker_run_id),
                ),
                deliver=persist, turn_id=turn_id, worker_run_id=str(worker_run_id),
            ))
            if result.status is AgentRunStatus.FAILED and result.error_code == "turn_delivery_failed":
                fail(turn_id, attempt_id, result.error_code)
                return
            logger.info("会话处理及 Turn 交付完成", extra={"event": "turn_completed", "duration_ms": round((time.monotonic()-started)*1000), **context})
        except ModelFailure as exc:
            if exc.code == "context_cancelled":
                settle_cancel(turn_id, attempt_id)
                return
            fail(turn_id, attempt_id, exc.code)
        except SensitiveFailure:
            fail(turn_id, attempt_id, "sensitive_processing_failed")
        except Exception:
            logger.exception("会话处理发生非预期错误", extra={"event": "turn_failed", "error_code": "internal_error", **context})
            fail(turn_id, attempt_id, "internal_error")
            raise

    async def execute_legacy_removed(turn_id: str, job_id: int) -> None:
        """Compatibility name retained only for old stack traces."""
        return await execute(turn_id, job_id)
    '''


        Args:
            turn_id: 处理标识。
            job_id: 原生领取的任务标识，拒绝旧 job 唤醒新处理。

        Raises:
            Exception: 非预期故障安全记录且保存失败后继续向原生队列传播。
        """
        started = time.monotonic()
        context = {"turn_id": turn_id, "worker_run_id": str(worker_run_id), "job_id": job_id}
        logger.info("会话处理开始", extra={"event": "turn_started", **context})
        try:
            attempt_id = uuid4()
            with pool.connection() as conn:
                conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
                turn = conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s AND job_id=%s AND status='queued' AND EXISTS (SELECT 1 FROM worker_runs WHERE id=%s AND exited_at IS NULL AND reconciled_at IS NULL) RETURNING conversation_id", (attempt_id, worker_run_id, turn_id, job_id, worker_run_id)).fetchone()
                if turn is None:
                    logger.info("处理已经领取或结束，不重复调用模型", extra={"event": "turn_completed", "count": 0, **context})
                    return
                conversation_id = turn["conversation_id"]
                messages = conn.execute("SELECT id,role,content FROM messages WHERE conversation_id=%s ORDER BY seq", (conversation_id,)).fetchall()
                summary_row = conn.execute("SELECT context_summary FROM conversations WHERE id=%s", (conversation_id,)).fetchone()
                if summary_row is None:
                    raise RuntimeError("处理所属会话缺失")
                saved_summary = summary_row["context_summary"]
                referenced = conn.execute("SELECT m.id AS message_id,i.id AS investigation_id,i.status,r.id AS report_id,r.content AS report FROM turns t JOIN message_investigation_references x ON x.message_id=t.user_message_id JOIN messages m ON m.id=x.message_id JOIN investigations i ON i.id=x.investigation_id JOIN investigation_reports r ON r.investigation_id=i.id WHERE t.id=%s ORDER BY x.investigation_id", (turn_id,)).fetchall()
            save_fragment(pool, turn_id, attempt_id, 1, "", "generating")
            safe_messages, input_count = policy.process(messages)
            reference_data: list[dict[str, Any]] = []
            if referenced:
                safe_reports, reference_count = policy.process([{
                    "message_id": str(row["message_id"]), "investigation_id": str(row["investigation_id"]),
                    "status": row["status"], "report_id": str(row["report_id"]), "report": row["report"],
                } for row in referenced])
                reference_data.append(referenced_reports(safe_reports))
                input_count += reference_count

            def chat_request(prepared: list[dict[str, Any]]) -> list[dict[str, Any]]:
                return render_production_request(prepared, data=reference_data)

            async def summarize_context(prompt: list[dict[str, Any]]) -> dict[str, Any]:
                try:
                    response = await call_until_stopped(turn_id, attempt_id, prompt)
                    if response is None:
                        raise ModelFailure("context_cancelled")
                    response, _ = policy.process(response)
                    return validate_response(response)
                except SensitiveFailure as exc:
                    raise ModelFailure("sensitive_processing_failed") from exc

            chat_registry = _worker_tool_registry()
            chat_toolset = CHAT_TOOLSET
            chat_tools = chat_toolset.schemas(chat_registry)
            safe_messages, conversation_summary = await prepare_context(
                safe_messages,
                settings=settings,
                generate=summarize_context,
                saved_summary=saved_summary,
                tools=chat_tools,
                render_request=chat_request,
            )
            response = await call_until_stopped(
                turn_id, attempt_id, protocol_messages(chat_request(safe_messages)), chat_tools,
            )
            if response is None:
                return
            if response["choices"][0]["finish_reason"] == "tool_calls":
                calls = response["choices"][0]["message"]["tool_calls"]
                try:
                    if len(calls) != 1:
                        raise ValueError("chat expects one tool call")
                    arguments = json.loads(calls[0]["function"]["arguments"])
                    validate_tool_call(chat_registry, chat_toolset, calls[0]["function"]["name"], arguments)
                except (ValueError, TypeError, KeyError) as exc:
                    raise ModelFailure("unsupported_tool_call") from exc
                if set(arguments) != {"question", "scope"} or any(not isinstance(arguments[key], str) or not arguments[key].strip() for key in ("question", "scope")):
                    raise ModelFailure("invalid_investigation_tool_arguments")
                agent_message = response["choices"][0]["message"]
                agent_message.setdefault("content", None)
                safe_context, tool_count = policy.process(safe_messages + [agent_message])
                safe_context = [{"runtime_data": item} for item in reference_data] + safe_context
                if conversation_summary is not None:
                    with pool.connection() as conn:
                        conn.execute("UPDATE conversations SET context_summary=%s WHERE id=%s", (Jsonb(conversation_summary), conversation_id))
                investigations.record_turn_progress(
                    pool, UUID(turn_id), attempt_id, worker_run_id, "create_investigation",
                )
                handoff_result = validate_tool_call(
                    chat_registry, chat_toolset, calls[0]["function"]["name"], arguments,
                ).executor(
                    pool, investigation_task, conversation_id, UUID(turn_id), attempt_id, worker_run_id,
                    calls[0]["id"], arguments["question"], arguments["scope"], safe_context,
                    input_count + tool_count > 0,
                )
                investigations.record_turn_progress(
                    pool, UUID(turn_id), attempt_id, worker_run_id, "create_investigation", handoff_result,
                )
                logger.info("调查已可靠创建并交接", extra={"event": "investigation_handed_off", "conversation_id": str(conversation_id), **context})
                return
            response, output_count = policy.process(response)
            response = validate_response(response)
            content = response["choices"][0]["message"]["content"]
            # 任意正则无法证明未结束前缀安全，只发布完整验证并脱敏后的正文。
            save_fragment(pool, turn_id, attempt_id, 2, content, "validated")
            with pool.connection() as conn:
                conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
                active = owned(conn, turn_id, attempt_id)
                if active is not None and active["status"] == "cancelling":
                    conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'", (turn_id, attempt_id, worker_run_id))
                    logger.info("取消后返回的产物不发布为回答", extra={"event": "turn_cancelled", **context})
                    return
                if active is None or active["status"] != "running":
                    raise RuntimeError("处理不再处于执行状态")
                row = conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s RETURNING next_seq-1 AS seq", (conversation_id,)).fetchone()
                if row is None:
                    raise RuntimeError("处理所属会话缺失")
                message_id = uuid4()
                conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'assistant',%s,%s)", (message_id, conversation_id, content, row["seq"]))
                if conversation_summary is not None:
                    conn.execute("UPDATE conversations SET context_summary=%s WHERE id=%s", (Jsonb(conversation_summary), conversation_id))
                conn.execute("UPDATE turns SET response=%s,assistant_message_id=%s,status='succeeded',sensitive_processed=sensitive_processed OR %s WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='running'", (Jsonb(response), message_id, input_count + output_count > 0, turn_id, attempt_id, worker_run_id))
        except (ModelFailure, SensitiveFailure) as exc:
            code = exc.code if isinstance(exc, ModelFailure) else "sensitive_processing_failed"
            fail(turn_id, attempt_id, code)
            logger.warning("会话处理失败，无重试或替代回答", exc_info=True, extra={"event": "turn_failed", "error_code": code, "duration_ms": round((time.monotonic()-started)*1000), **context})
            return
        except Exception:
            logger.exception("会话处理发生非预期错误", extra={"event": "turn_failed", "error_code": "internal_error", **context})
            fail(turn_id, attempt_id, "internal_error")
            raise
        logger.info("会话处理及完整产物保存完成", extra={"event": "turn_completed", "duration_ms": round((time.monotonic()-started)*1000), "count": 1, "output_bytes": len(content.encode()), **context})

    '''

    async def execute_investigation_attempt(investigation_id: str, job_id: int) -> None:
        """领取独立调查并提交 Agent 实际生成的正式报告。"""
        identifier = UUID(investigation_id)
        context = {"investigation_id": investigation_id, "job_id": job_id}
        claimed = investigations.claim(pool, identifier, job_id, worker_run_id)
        if claimed is None:
            return
        started = time.monotonic()
        draft: Any = None
        last_request_view: list[dict[str, Any]] | None = None
        last_context_snapshot: list[dict[str, Any]] | None = None
        last_context_diagnostics: dict[str, Any] = {}

        def settle_investigation_cancel() -> bool:
            """Settle only an actual cancellation still owned by this live attempt."""
            with pool.connection() as conn:
                row = conn.execute(
                    "UPDATE investigations SET status='cancelled' "
                    "WHERE id=%s AND job_id=%s AND worker_run_id=%s AND status='cancelling' "
                    "AND EXISTS (SELECT 1 FROM worker_runs WHERE id=%s AND exited_at IS NULL AND reconciled_at IS NULL) "
                    "RETURNING id",
                    (identifier, job_id, worker_run_id, worker_run_id),
                ).fetchone()
            if row is not None:
                investigations.set_pending_tool_lifecycle_unknown(pool, identifier, worker_run_id=worker_run_id, job_id=job_id)
            return row is not None

        try:
            tool_registry = _worker_tool_registry()
            def legacy_direct_reference_ids() -> set[str]:
                with pool.connection() as conn:
                    rows = conn.execute(
                        "SELECT referenced_investigation_id FROM investigation_reference_lineage "
                        "WHERE investigation_id=%s AND source_message_id IS NULL", (identifier,),
                    ).fetchall()
                return {str(row["referenced_investigation_id"]) for row in rows}

            source_id = claimed.get("source_message_id")
            history, saved_data = split_investigation_context(
                claimed["model_context"],
                direct_reference_ids=legacy_direct_reference_ids if source_id is None else None,
            )
            safe_context, input_count = policy.process(history)
            for item in saved_data:
                item["data"], data_count = policy.process(item["data"])
                input_count += data_count
            toolset = [*investigations.PROMETHEUS_TOOLS, *investigations.LOKI_TOOLS, *investigations.TEMPO_TOOLS, investigations.TCP_TLS_TOOL, http_health.HTTP_HEALTH_TOOL, investigations.ASK_USER_TOOL, investigations.SUBMIT_SERVICE_MAPPING_TOOL] if settings.prometheus_url or settings.loki_url or settings.tempo_url else [investigations.TCP_TLS_TOOL, http_health.HTTP_HEALTH_TOOL, investigations.ASK_USER_TOOL]
            historical_mappings: list[dict[str, Any]] = []
            historical_observations: list[dict[str, Any]] = []
            configured_connections = {value for value in (settings.tempo_url, settings.prometheus_url, settings.loki_url) if value}
            for mapping_source, configured in (("tempo", settings.tempo_url), ("prometheus", settings.prometheus_url), ("loki", settings.loki_url)):
                if configured:
                    with pool.connection() as conn:
                        historical_mappings.extend(row for row in service_mappings.list_mappings(
                            conn, connection_id=configured, scope=None, limit=100,
                        ) if row["source"] == mapping_source)
            if settings.tempo_url:
                with pool.connection() as conn:
                    historical_observations = topology.query_observations(
                        conn, connection_id=settings.tempo_url, scope=None, limit=100,
                    )
            topology_data: list[dict[str, Any]] = []
            if historical_mappings or historical_observations:
                snapshot = _historical_topology_context(
                    connection_id=settings.tempo_url, observations=historical_observations,
                    mappings=historical_mappings, configured_connections=configured_connections,
                )
                snapshot["data"], topology_count = policy.process(snapshot["data"])
                topology_data.append(snapshot)
                input_count += topology_count
            messages = [{"runtime_data": item} for item in saved_data] + identify_context(safe_context)
            anchor_message_id = str(source_id) if source_id is not None else None
            if anchor_message_id is None:
                source = next((item for item in messages if item.get("role") == "user"), None)
                anchor_message_id = source["id"] if source is not None else None
            missing_report = any(item["kind"] == "report_missing" for item in saved_data)
            repair_attempts = int(missing_report)
            model_round = claimed["model_round"]
            normal_model_turns = 0
            handoff_attempted = False
            pending_tool_call = claimed["pending_tool_call"]
            observations_allowed = not missing_report or pending_tool_call is not None
            supplement_seq = claimed["supplement_seq"]

            def unrepresented_supplements(candidate_messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
                context_message_ids = {item.get("id") for item in candidate_messages}
                return [item for item in investigations.pending_supplement_messages(pool, identifier) if str(item["user_message_id"]) not in context_message_ids]

            initial_supplements = unrepresented_supplements(messages)
            if initial_supplements and pending_tool_call is None:
                safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in initial_supplements])
                for safe_supplement, original in zip(safe_supplements, initial_supplements):
                    safe_supplement["id"] = str(original["user_message_id"])
                messages.extend(safe_supplements)
                input_count += supplement_count
                supplement_seq = max(item["seq"] for item in initial_supplements)

            if READ_CONTEXT_TOOL not in toolset:
                toolset.append(READ_CONTEXT_TOOL)
            # Configured advertisements can narrow, never expand, a flow's policy.
            toolset = list(toolset_for_schemas(
                "investigation", toolset,
            ).schemas(tool_registry))

            def report_repair_tools() -> list[dict[str, Any]]:
                """Converge with no production tools; report is assistant正文."""
                return []

            async def call_investigation_model(candidate: list[dict[str, Any]], tools: list[dict[str, Any]] | None = None) -> dict[str, Any]:
                """Admit under the cancellation gate; stop the local HTTP task promptly."""
                calling: asyncio.Task[dict[str, Any]] | None = None
                try:
                    with pool.connection() as conn:
                        state = conn.execute(
                            "SELECT status FROM investigations WHERE id=%s AND job_id=%s AND worker_run_id=%s FOR UPDATE",
                            (identifier, job_id, worker_run_id),
                        ).fetchone()
                        if state is None or state["status"] != "running":
                            raise ModelFailure("investigation_not_running")
                        calling = asyncio.create_task(complete(settings, candidate, tools=tools))
                    while True:
                        done, _ = await asyncio.wait({calling}, timeout=0.05)
                        if investigations.is_cancelled(pool, identifier):
                            raise ModelFailure("investigation_cancelled")
                        if done:
                            return await calling
                finally:
                    if calling is not None:
                        if not calling.done():
                            calling.cancel()
                        with suppress(asyncio.CancelledError):
                            await calling

            async def summarize_investigation(prompt: list[dict[str, Any]]) -> dict[str, Any]:
                try:
                    response = await call_investigation_model(protocol_messages(prompt))
                    response, _ = policy.process(response)
                    return validate_response(response)
                except SensitiveFailure as exc:
                    raise ModelFailure("sensitive_processing_failed") from exc

            def request_token_estimate(request_messages: list[dict[str, Any]]) -> int:
                payload: dict[str, Any] = {
                    "model": settings.model_name, "messages": request_messages,
                    "tools": toolset, "stream": True,
                    "thinking": {"type": settings.thinking},
                    "max_tokens": settings.max_output_tokens,
                }
                if toolset:
                    payload["tool_choice"] = "auto"
                return settings.token_counter.estimate(payload) + settings.token_reserve

            async def fit_context(snapshots: list[dict[str, Any]]) -> list[dict[str, Any]]:
                nonlocal messages, last_request_view, last_context_snapshot, last_context_diagnostics
                local_records = [item for item in messages if item.get("role") is None]
                original_history = identify_context([item for item in messages if item.get("role") is not None])
                original_messages = [*local_records, *original_history]
                runtime_data = [*snapshots, *topology_data, *(item["runtime_data"] for item in local_records)]

                def investigation_request(candidate: list[dict[str, Any]]) -> list[dict[str, Any]]:
                    return render_production_request(candidate, investigation=True, data=runtime_data)

                prepared, summary = await prepare_context(
                    original_history, settings=settings, generate=summarize_investigation,
                    tools=toolset, anchor_message_id=anchor_message_id,
                    render_request=investigation_request,
                )
                request_view = protocol_messages(investigation_request(prepared))
                originals = {item["id"]: item for item in original_history if item.get("role") == "tool"}
                prepared = [*local_records, *(
                    originals[item["id"]] if item.get("role") == "tool" and item.get("id") in originals else item
                    for item in prepared
                )]
                last_request_view = request_view
                last_context_snapshot = prepared
                last_context_diagnostics = {
                    "stage": "model_request", "durable_message_count": len(prepared),
                    "request_message_count": len(request_view),
                    "estimated_input_tokens": request_token_estimate(request_view),
                    "max_input_tokens": settings.max_input_tokens,
                    "token_reserve": settings.token_reserve,
                    "model_context_tokens": settings.model_context_tokens,
                    "tool_names": [item["function"]["name"] for item in toolset],
                    "compaction_completed": summary is not None or prepared != original_messages,
                    "summary_present": summary is not None,
                }
                if prepared != original_messages:
                    with pool.connection() as conn:
                        with conn.transaction():
                            row = conn.execute(
                                "UPDATE investigations SET model_context=%s WHERE id=%s AND job_id=%s AND status='running' AND pending_tool_call IS NULL RETURNING id",
                                (Jsonb(prepared), identifier, job_id),
                            ).fetchone()
                            if row is None:
                                raise ModelFailure("context_checkpoint_rejected")
                            investigations.archive_context(conn, identifier, original_messages)
                messages = prepared
                return request_view

            while True:
                if investigations.is_cancelled(pool, identifier):
                    with pool.connection() as conn:
                        conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status IN ('cancelling','running')", (identifier,))
                    return
                if pending_tool_call is None:
                    if missing_report:
                        toolset = report_repair_tools()
                        observations_allowed = False
                    snapshots = [
                        _tcp_tls_authorization_message(pool, identifier, policy),
                        _http_health_authorization_message(pool, identifier, policy),
                    ]
                    request_view = await fit_context(snapshots)
                    supplement_message_ids = []
                    for item in messages:
                        if item.get("id") is None:
                            continue
                        try:
                            supplement_message_ids.append(UUID(str(item["id"])))
                        except ValueError:
                            continue
                    await asyncio.to_thread(
                        investigations.freeze_supplements, pool, identifier, job_id,
                        supplement_message_ids, supplement_seq, messages,
                    )
                    response = await call_investigation_model(request_view, tools=toolset)
                    normal_model_turns += 1
                    if normal_model_turns == 30:
                        toolset = []
                    response, output_count = policy.process(response)
                    response = validate_response(response)
                else:
                    response = {"choices": [{"finish_reason": "tool_calls", "message": pending_tool_call}]}
                    output_count = 0
                if investigations.is_cancelled(pool, identifier):
                    with pool.connection() as conn:
                        conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status IN ('cancelling','running')", (identifier,))
                    return
                if response["choices"][0]["finish_reason"] != "tool_calls":
                    if handoff_attempted:
                        raise ModelFailure("missing_agent_report")
                    handoff_attempted = True
                    observations_allowed = False
                    toolset = []
                    messages.extend([
                        response["choices"][0]["message"],
                        {"runtime_data": missing_report_event()},
                    ])
                    late_supplements = unrepresented_supplements(messages)
                    if late_supplements:
                        safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in late_supplements])
                        for safe_supplement, original in zip(safe_supplements, late_supplements):
                            safe_supplement["id"] = str(original["user_message_id"])
                        messages.extend(safe_supplements)
                        input_count += supplement_count
                        supplement_seq = max(item["seq"] for item in late_supplements)
                    investigations.save_repair_transition(pool, identifier, job_id, messages, supplement_seq)
                    model_round += 1
                    continue
                calls = response["choices"][0]["message"]["tool_calls"]
                # Keep the owning declaration (schema, executor and execution mode)
                # authoritative. Configuration selects names; it must not redeclare tools.
                registry = tool_registry
                active_set = toolset_for_schemas("investigation", toolset)
                observation_names = set(investigations.PROMETHEUS_TOOL_NAMES) | set(investigations.LOKI_TOOL_NAMES) | set(investigations.TEMPO_TOOL_NAMES)

                async def execute_pipeline_domain(call: ToolCall) -> Any:
                    return await _execute_investigation_tool(
                        call, registry, active_set, pool, identifier, settings, policy,
                        model_round=model_round, observations_allowed=observations_allowed,
                    )
                validation_errors: list[dict[str, Any]] = []
                try:
                    active_set.validate(registry)
                    for tool_call in calls:
                        try:
                            call_arguments = json.loads(tool_call["function"]["arguments"])
                            validate_tool_call(
                                registry, active_set, tool_call["function"]["name"], call_arguments,
                            )
                        except (ValueError, TypeError, KeyError):
                            validation_errors.append(tool_call)
                except (ValueError, TypeError, KeyError) as exc:
                    raise ModelFailure("unsupported_investigation_tool") from exc
                if validation_errors and any(
                    item["function"]["name"] != "submit_report" for item in validation_errors
                ) and (
                    len(calls) == 1 or any(item["function"]["name"] not in observation_names for item in calls)
                ):
                    raise ModelFailure("unsupported_investigation_tool")
                if len(calls) != 1 and (not calls or any(item["function"]["name"] not in observation_names for item in calls)):
                    raise ModelFailure("unsupported_investigation_tool")
                agent_message = response["choices"][0]["message"]
                agent_message.setdefault("content", None)
                if pending_tool_call is None:
                    investigations.save_pending_tool_call(pool, identifier, job_id, agent_message, model_round, worker_run_id=worker_run_id)
                pending_tool_call = agent_message
                admitted_calls: dict[str, ToolCall] = {}
                items_by_id = {item.get("id"): item for item in calls}
                pipeline_calls = [_tool_call_from_item(item, registry) for item in calls]

                pipeline_errors: list[Exception] = []

                async def admit_in_pipeline(tool_call: ToolCall) -> ToolCall:
                    item = items_by_id.get(tool_call.call_id)
                    if item is None:
                        tool_call.state = CallState.FAILED
                        tool_call.result = {"status": "failed", "error_code": "unknown_tool_call"}
                        return tool_call
                    try:
                        admitted = await _admit_tool_call(
                            pool, identifier, model_round, item, registry, active_set,
                            execute_pipeline_domain, job_id=job_id, worker_run_id=worker_run_id,
                            call=tool_call,
                        )
                    except Exception as exc:
                        pipeline_errors.append(exc)
                        raise
                    admitted_calls[admitted.call_id] = admitted
                    return admitted

                await execute_batch(
                    pipeline_calls,
                    execute_pipeline_domain,
                    concurrency_limit=max(1, settings.conversation_concurrency),
                    runner=admit_in_pipeline,
                )
                if pipeline_errors:
                    # Batch isolation must not turn persistence or ownership failures
                    # into usable tool results and permit another model request.
                    raise pipeline_errors[0]
                # The pipeline returns calls in model order; keep the map for
                # existing report and domain-specific continuation branches.
                invalid_calls = {
                    call_id: admitted for call_id, admitted in admitted_calls.items()
                    if admitted.state is CallState.FAILED
                }
                executable_calls = [item for item in calls if item.get("id") not in invalid_calls]
                call = calls[0]
                name = call["function"]["name"]
                if name == "submit_report" and call.get("id") in invalid_calls:
                    # Only parsed finite dictionaries may enter domain report repair.
                    raise ModelFailure("invalid_investigation_tool_arguments")
                first_admitted = admitted_calls.get(call.get("id"))
                arguments = first_admitted.arguments if first_admitted is not None else {}
                invalid_tool_messages = [
                    {"role": "tool", "tool_call_id": call_id,
                     "content": json.dumps(admitted.result, ensure_ascii=False)}
                    for call_id, admitted in invalid_calls.items()
                ]
                if not executable_calls and name != "submit_report":
                    messages.extend([agent_message, *invalid_tool_messages])
                    if len(calls) == 1:
                        investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    else:
                        investigations.save_tool_batch_transition(
                            pool, identifier, job_id, messages,
                            [item["id"] for item in calls], supplement_seq,
                         worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name != "submit_report" and call.get("id") in invalid_calls:
                    call = executable_calls[0]
                    name = call["function"]["name"]
                    arguments = admitted_calls[call["id"]].arguments
                if name == "submit_service_mapping":
                    allowed = {"service", "source", "query_identifier", "status", "evidence_id", "uncertainty"}
                    required = allowed - {"evidence_id"}
                    if (set(arguments) - allowed or not required.issubset(arguments)
                            or any(not isinstance(arguments.get(key), str) or not arguments[key].strip()
                                   for key in required)):
                        raise ModelFailure("invalid_service_mapping_arguments")
                    source = arguments["source"]
                    mapping_connection: str | None = {"tempo": settings.tempo_url, "prometheus": settings.prometheus_url,
                                  "loki": settings.loki_url}.get(source)
                    if not mapping_connection:
                        raise ModelFailure("service_mapping_source_unavailable")
                    mapping_evidence_id = None
                    if arguments.get("evidence_id") is not None:
                        try:
                            mapping_evidence_id = UUID(arguments["evidence_id"])
                        except (ValueError, TypeError) as exc:
                            raise ModelFailure("invalid_service_mapping_arguments") from exc
                    try:
                        with pool.connection() as conn:
                            mapping_id = validate_tool_call(registry, active_set, name, arguments).executor(
                                conn, service=arguments["service"], connection_id=mapping_connection,
                                scope=None, source=source, query_identifier=arguments["query_identifier"],
                                status=arguments["status"], evidence_id=mapping_evidence_id,
                                uncertainty=arguments["uncertainty"],
                                expected_investigation_id=identifier,
                            )
                    except ValueError:
                        mapping_result = {"status": "rejected", "reason": "evidence or mapping validation failed"}
                    else:
                        mapping_result = {"status": "saved", "mapping_id": str(mapping_id),
                                       "mapping_status": arguments["status"], "scope": "unknown",
                                       "scope_uncertainty": "unknown; not inferred"}
                    messages = tool_result_transition(messages, agent_message, call["id"], mapping_result)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name == "read_context_message":
                    if set(arguments) != {"message_id", "offset"} or not isinstance(arguments["message_id"], str) or type(arguments["offset"]) is not int or arguments["offset"] < 0:
                        raise ModelFailure("invalid_context_read_arguments")
                    tool_result = await asyncio.to_thread(
                        validate_tool_call(registry, active_set, name, arguments).executor, pool, identifier,
                        arguments["message_id"], arguments["offset"],
                    )
                    investigations.record_user_progress(
                        pool, identifier, model_round, call["id"], name, tool_result,
                        job_id=job_id, worker_run_id=worker_run_id,
                    )
                    messages = tool_result_transition(messages, agent_message, call["id"], tool_result)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name == "ask_user":
                    if set(arguments) != {"question", "missing_information_significance"} or any(not isinstance(arguments[key], str) or not arguments[key].strip() for key in ("question", "missing_information_significance")):
                        raise ModelFailure("invalid_ask_user_arguments")
                    receipt = validate_tool_call(registry, active_set, name, arguments).executor(
                        arguments, call["id"],
                    )
                    investigations.record_user_progress(
                        pool, identifier, model_round, call["id"], name, receipt,
                        job_id=job_id, worker_run_id=worker_run_id,
                    )
                    messages = tool_result_transition(messages, agent_message, call["id"], receipt)
                    investigations.save_tool_transition(
                        pool, identifier, job_id, messages, call["id"], supplement_seq,
                        lifecycle_state="completed", lifecycle_result=receipt,
                        worker_run_id=worker_run_id,
                    )
                    pending_tool_call = None
                    model_round += 1
                    return
                if name == "http_health_check":
                    if not observations_allowed:
                        raise ModelFailure("observation_not_allowed")
                    if set(arguments) != {"authorization_id", "fingerprint"} or not isinstance(arguments.get("authorization_id"), str) or not isinstance(arguments.get("fingerprint"), str):
                        raise ModelFailure("invalid_http_health_arguments")
                    try:
                        authorization_id = UUID(arguments["authorization_id"])
                    except ValueError as exc:
                        raise ModelFailure("invalid_http_health_arguments") from exc
                    if investigations.is_cancelled(pool, identifier):
                        return
                    saved = await asyncio.to_thread(investigations.saved_http_health_result, pool, identifier, call["id"], arguments, model_round=model_round)
                    if saved is None:
                        try:
                            tool_result = await asyncio.to_thread(validate_tool_call(registry, active_set, name, arguments).executor, pool, identifier, authorization_id, arguments["fingerprint"], model_round=model_round, call_id=call["id"], worker_run_id=worker_run_id)
                        except http_health.HttpHealthFailure as exc:
                            if exc.code in {"operation_in_progress", "worker_owner_lost", "call_identity_conflict"}:
                                raise
                            tool_result = {"status": "denied", "error_code": exc.code, "network_view": "worker"}
                    else:
                        tool_result = saved
                    evidence_id = await asyncio.to_thread(investigations.record_http_health_evidence, pool, identifier, call["id"], arguments, tool_result, model_round=model_round)
                    if not await asyncio.to_thread(investigations.execution_owner_active, pool, identifier, job_id, worker_run_id):
                        return
                    tool_result = {key: value for key, value in tool_result.items() if key not in {"body", "response_body"}}
                    tool_result["evidence_ids"] = [evidence_id]
                    messages = tool_result_transition(messages, agent_message, call["id"], tool_result)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    investigations.record_user_progress(pool, identifier, model_round, call["id"], name, tool_result, job_id=job_id, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name == "tcp_tls_check":
                    if not observations_allowed:
                        # Repair may read existing material, never create a new probe.
                        raise ModelFailure("observation_not_allowed")
                    if set(arguments) != {"authorization_id", "host", "port", "tls"} or not isinstance(arguments.get("authorization_id"), str) or not isinstance(arguments.get("host"), str) or not isinstance(arguments.get("port"), int) or isinstance(arguments.get("port"), bool) or not isinstance(arguments.get("tls"), bool):
                        raise ModelFailure("invalid_tcp_tls_arguments")
                    try:
                        authorization_id = UUID(arguments["authorization_id"])
                    except ValueError as exc:
                        raise ModelFailure("invalid_tcp_tls_arguments") from exc
                    if investigations.is_cancelled(pool, identifier):
                        return
                    saved_tcp_result = await asyncio.to_thread(investigations.saved_tcp_tls_result, pool, identifier, call["id"], arguments, model_round=model_round)
                    if saved_tcp_result is None:
                        try:
                            tool_result = await asyncio.to_thread(validate_tool_call(registry, active_set, name, arguments).executor, pool, identifier, authorization_id, arguments["host"], arguments["port"], arguments["tls"], model_round=model_round, call_id=call["id"], worker_run_id=worker_run_id)
                        except tcp_tls.TcpTlsFailure as exc:
                            if exc.code in {"operation_in_progress", "worker_owner_lost", "call_identity_conflict"}:
                                raise
                            tool_result = {"status": "denied", "error_code": exc.code, "host": arguments["host"], "port": arguments["port"], "tls": arguments["tls"], "network_view": "worker"}
                    else:
                        tool_result = saved_tcp_result
                    evidence_id = await asyncio.to_thread(investigations.record_tcp_tls_evidence, pool, identifier, call["id"], arguments, tool_result, model_round=model_round)
                    if not await asyncio.to_thread(investigations.execution_owner_active, pool, identifier, job_id, worker_run_id):
                        return
                    if investigations.is_cancelled(pool, identifier):
                        with pool.connection() as conn:
                            conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status='cancelling'", (identifier,))
                        return
                    tool_result["evidence_ids"] = [evidence_id]
                    investigations.record_user_progress(pool, identifier, model_round, call["id"], name, tool_result, job_id=job_id, worker_run_id=worker_run_id)
                    messages = tool_result_transition(messages, agent_message, call["id"], tool_result)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name in observation_names:
                    batch_results: list[dict[str, Any]] = list(invalid_tool_messages)
                    refresh_acquisitions: list[dict[str, Any]] = []
                    for batch_call in executable_calls:
                        batch_name = batch_call["function"]["name"]
                        batch_arguments = admitted_calls[batch_call["id"]].arguments
                        if investigations.is_cancelled(pool, identifier):
                            return
                        admitted = admitted_calls[batch_call["id"]]
                        tool_result = admitted.result if isinstance(admitted.result, dict) else {
                            "status": "failed", "error_code": "tool_execution_failed", "evidence_ids": [], "requeried": False,
                        }
                        if tool_result.get("status") == "failed":
                            tool_result = await asyncio.to_thread(
                                investigations.record_tool_failure, pool, identifier,
                                batch_call["id"], batch_name, batch_arguments, tool_result,
                                model_round=model_round,
                            )
                        if tool_result.get("returned_after_cancel") or investigations.is_cancelled(pool, identifier):
                            return
                        result_message = {"role": "tool", "tool_call_id": batch_call["id"], "content": json.dumps(tool_result, ensure_ascii=False)}
                        batch_results.append(result_message)
                        refresh_source = "tempo" if batch_name in investigations.TEMPO_TOOL_NAMES else "loki" if batch_name in investigations.LOKI_TOOL_NAMES else "prometheus"
                        # read_evidence only re-presents an already collected observation;
                        # its original refresh was recorded with the acquisition call.
                        if not batch_name.endswith("_read_evidence"):
                            refresh_acquisitions.append({"source": refresh_source, "call_id": batch_call["id"], "model_round": model_round})
                    if refresh_acquisitions:
                        await asyncio.to_thread(
                            topology_refresh.refresh, pool, settings,
                            topology_refresh.RefreshRequest("investigation", None, None,
                                tuple(dict.fromkeys(item["source"] for item in refresh_acquisitions)), None, None),
                            acquired=refresh_acquisitions, investigation_id=identifier,
                            operation_key=json.dumps([[item["model_round"], item["call_id"]] for item in refresh_acquisitions]),
                        )
                    results_by_id = {item["tool_call_id"]: item for item in batch_results}
                    messages = [*messages, agent_message, *(results_by_id[item["id"]] for item in calls)]
                    new_supplements = unrepresented_supplements(messages)
                    if new_supplements:
                        safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in new_supplements])
                        for safe_supplement, original in zip(safe_supplements, new_supplements):
                            safe_supplement["id"] = str(original["user_message_id"])
                        messages.extend(safe_supplements)
                        input_count += supplement_count
                        supplement_seq = max(item["seq"] for item in new_supplements)
                    lifecycle_call_ids = [item["id"] for item in calls]
                    if len(lifecycle_call_ids) > 1 or invalid_calls:
                        investigations.save_tool_batch_transition(
                            pool, identifier, job_id, messages, lifecycle_call_ids, supplement_seq, worker_run_id=worker_run_id)
                    else:
                        investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name != "submit_report":
                    raise ModelFailure("unsupported_investigation_tool")
                draft, report_count = policy.process(arguments)
                try:
                    investigations.validate_report(draft, investigations.evidence_ids(pool, identifier))
                except ValueError as exc:
                    if repair_attempts:
                        raise
                    repair_attempts = 1
                    observations_allowed = False
                    toolset = report_repair_tools()
                    investigations.save_draft(pool, identifier, job_id, draft)
                    validation_result: dict[str, Any] = {
                        "status": "failed", "error_code": "report_validation_failed",
                    }
                    if isinstance(exc, investigations.ReportValidationError):
                        validation_result["reason"] = exc.reason
                        validation_result["field"] = exc.field
                    messages = tool_result_transition(messages, agent_message, call["id"], validation_result)
                    if invalid_tool_messages:
                        messages.extend(item for item in invalid_tool_messages if item["tool_call_id"] != call["id"])
                    supplements = unrepresented_supplements(messages)
                    if supplements:
                        safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in supplements])
                        for safe_supplement, original in zip(safe_supplements, supplements):
                            safe_supplement["id"] = str(original["user_message_id"])
                        messages.extend(safe_supplements)
                        input_count += supplement_count
                        supplement_seq = max(item["seq"] for item in supplements)
                    investigations.save_tool_transition(
                        pool, identifier, job_id, messages, call["id"], supplement_seq,
                        lifecycle_state="failed",
                        lifecycle_result={"status": "failed", "error_code": "report_validation_failed"},
                     worker_run_id=worker_run_id)
                    for sibling_id, sibling_call in invalid_calls.items():
                        if sibling_id != call["id"]:
                            investigations.set_tool_lifecycle(
                                pool, identifier, model_round, sibling_id, "failed", sibling_call.result,
                             worker_run_id=worker_run_id, job_id=job_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                report_id = validate_tool_call(registry, active_set, name, arguments).executor(
                    pool, identifier, job_id, draft, investigations.evidence_ids(pool, identifier),
                    worker_run_id=worker_run_id)
                if report_id is None:
                    new_supplements = unrepresented_supplements(messages)
                    if not new_supplements:
                        raise ModelFailure("pending_supplement_not_loaded")
                    messages = tool_result_transition(messages, agent_message, call["id"], {"status": "report_deferred", "reason": "新补充尚未进入当前报告响应"})
                    safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in new_supplements])
                    for safe_supplement, original in zip(safe_supplements, new_supplements):
                        safe_supplement["id"] = str(original["user_message_id"])
                    messages.extend(safe_supplements)
                    input_count += supplement_count
                    supplement_seq = max(item["seq"] for item in new_supplements)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"], supplement_seq, worker_run_id=worker_run_id)
                    pending_tool_call = None
                    model_round += 1
                    continue
                logger.info("Agent 调查报告已验证并保存", extra={
                    "event": "investigation_completed", "report_id": str(report_id),
                    "sensitive_processed": input_count + output_count + report_count > 0,
                    "count": 1, "duration_ms": round((time.monotonic()-started)*1000),
                })
                return
        except (ModelFailure, SensitiveFailure, ValueError) as exc:
            if settle_investigation_cancel():
                return
            code = exc.code if isinstance(exc, ModelFailure) else "sensitive_processing_failed" if isinstance(exc, SensitiveFailure) else "report_validation_failed"
            logger.warning("调查未能交付有效报告", exc_info=True, extra={"event": "investigation_failed", "error_code": code, **context})
            try:
                investigations.fail(
                    pool, identifier, job_id, code, draft,
                    worker_run_id=worker_run_id)
            except Exception:
                logger.exception("调查失败终态保存失败", extra={"event": "investigation_failure_persist_failed", "error_code": code, **context})
                raise
        except Exception:
            if settle_investigation_cancel():
                return
            logger.exception("调查执行异常，尝试收敛为显式失败", extra={"event": "investigation_failed", "error_code": "investigation_execution_failed", **context})
            try:
                investigations.fail(
                    pool, identifier, job_id, "investigation_execution_failed", draft,
                    worker_run_id=worker_run_id)
            except Exception:
                logger.exception("调查异常失败终态保存失败", extra={"event": "investigation_failure_persist_failed", "error_code": "investigation_execution_failed", **context})
                raise
            raise
        finally:
            with pool.connection() as conn:
                conn.execute(
                    "UPDATE investigations SET status='cancelled' WHERE id=%s AND job_id=%s AND worker_run_id=%s AND status='cancelling'",
                    (identifier, job_id, worker_run_id),
                )

    async def execute_investigation(investigation_id: str, job_id: int) -> None:
        """Run one queue attempt through a PostgreSQL-checkpointed graph."""
        async def run_node(state: InvestigationState) -> dict[str, Any]:
            await execute_investigation_attempt(state["investigation_id"], state["job_id"])
            return {"result": "attempt_finished"}

        async with AsyncPostgresSaver.from_conn_string(settings.dsn) as checkpointer:
            await checkpointer.setup()
            graph = build_investigation_graph(checkpointer, run_node)
            await graph.ainvoke(
                {"investigation_id": investigation_id, "job_id": job_id},
                execution_config(investigation_id),
            )

    queue, _, investigation_task = create_queue(settings, execute, execute_investigation)
    try:
        async with queue.open_async():
            await queue.run_worker_async(
                queues=["conversations", "investigations"],
                concurrency=settings.conversation_concurrency,
                wait=True,
            )
    finally:
        pool.close()


def main() -> None:
    """使用 Windows 兼容事件循环启动独立 Worker。

    Raises:
        ValueError: 必需配置不合法。
    """
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(run())


if __name__ == "__main__":
    main()
