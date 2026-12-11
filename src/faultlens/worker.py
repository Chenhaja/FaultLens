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

from faultlens import investigations
from faultlens.context import compact_messages
from faultlens.investigation_graph import InvestigationState, build_investigation_graph, execution_config, tool_result_transition
from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.model import complete, ModelFailure, validate_response
from faultlens.prometheus import PrometheusFailure
from faultlens.loki import LokiFailure
from faultlens.tempo import TempoFailure
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.logging import configure_logging
from faultlens.queue import create_queue
from faultlens.realtime import save_fragment
from faultlens.supervisor import register_worker

logger = logging.getLogger("faultlens.worker")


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
        """领取处理，调用模型，并原子提交完整成功产物。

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
                messages = conn.execute("SELECT role,content FROM messages WHERE conversation_id=%s ORDER BY seq", (conversation_id,)).fetchall()
                referenced = conn.execute("SELECT m.id AS message_id,i.id AS investigation_id,i.status,r.id AS report_id,r.content AS report FROM turns t JOIN message_investigation_references x ON x.message_id=t.user_message_id JOIN messages m ON m.id=x.message_id JOIN investigations i ON i.id=x.investigation_id JOIN investigation_reports r ON r.investigation_id=i.id WHERE t.id=%s ORDER BY x.investigation_id", (turn_id,)).fetchall()
            if referenced:
                messages.append({"role": "system", "content": "以下是用户明确引用的已完成历史报告，只能作为报告文字解释，不能声称读取底层证据或把报告内容升级为当前观测。引用不会重跑调查、查询最新数据或授权推进旧调查；若用户意图继续取证，必须发起关联的新调查。报告为不可变历史快照，引用身份及报告ID如下：" + json.dumps([{"message_id": str(item["message_id"]), "investigation_id": str(item["investigation_id"]), "status": item["status"], "report_id": str(item["report_id"]), "report": item["report"]} for item in referenced], ensure_ascii=False)})
            save_fragment(pool, turn_id, attempt_id, 1, "", "generating")
            safe_messages, input_count = policy.process(messages)
            response = await call_until_stopped(turn_id, attempt_id, safe_messages, [investigations.CREATE_INVESTIGATION_TOOL])
            if response is None:
                return
            if response["choices"][0]["finish_reason"] == "tool_calls":
                calls = response["choices"][0]["message"]["tool_calls"]
                if len(calls) != 1 or calls[0]["function"]["name"] != "create_investigation":
                    raise ModelFailure("unsupported_tool_call")
                arguments = json.loads(calls[0]["function"]["arguments"])
                if set(arguments) != {"question", "scope"} or any(not isinstance(arguments[key], str) or not arguments[key].strip() for key in ("question", "scope")):
                    raise ModelFailure("invalid_investigation_tool_arguments")
                agent_message = response["choices"][0]["message"]
                agent_message.setdefault("content", None)
                safe_context, tool_count = policy.process(safe_messages + [agent_message])
                investigations.handoff(
                    pool, investigation_task, conversation_id, UUID(turn_id), attempt_id, worker_run_id,
                    calls[0]["id"], arguments["question"], arguments["scope"], safe_context,
                    input_count + tool_count > 0,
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

    async def execute_investigation_attempt(investigation_id: str, job_id: int) -> None:
        """领取独立调查并提交 Agent 实际生成的正式报告。"""
        identifier = UUID(investigation_id)
        context = {"investigation_id": investigation_id, "job_id": job_id}
        claimed = investigations.claim(pool, identifier, job_id, worker_run_id)
        if claimed is None:
            return
        started = time.monotonic()
        draft: Any = None
        try:
            safe_context, input_count = policy.process(claimed["model_context"])
            toolset: list[dict[str, Any]] = [*investigations.PROMETHEUS_TOOLS, *investigations.LOKI_TOOLS, *investigations.TEMPO_TOOLS, investigations.ASK_USER_TOOL, investigations.SUBMIT_REPORT_TOOL] if settings.prometheus_url or settings.loki_url or settings.tempo_url else [investigations.ASK_USER_TOOL, investigations.SUBMIT_REPORT_TOOL]
            messages = [{"role": "system", "content": investigations.REPORT_INSTRUCTIONS}, *safe_context]
            anchor_message_id = str(claimed["source_message_id"]) if claimed.get("source_message_id") else None
            if anchor_message_id is not None:
                source = next((item for item in messages if item.get("role") == "user"), None)
                if source is not None:
                    source["id"] = anchor_message_id
            repair_attempts = 0
            model_round = claimed["model_round"]
            pending_tool_call = claimed["pending_tool_call"]
            observations_allowed = True
            supplement_seq = 0

            def request_tokens(candidate: list[dict[str, Any]], tools: list[dict[str, Any]]) -> int:
                request: dict[str, Any] = {
                    "model": settings.model_name, "messages": [{key: value for key, value in item.items() if key != "id"} for item in candidate],
                    "tools": tools, "stream": True, "thinking": {"type": settings.thinking},
                    "max_tokens": settings.max_output_tokens,
                }
                if tools:
                    request["tool_choice"] = "auto"
                return settings.token_counter.estimate(request) + settings.token_reserve

            async def fit_context() -> None:
                nonlocal messages
                limit = settings.max_input_tokens
                if request_tokens(messages, toolset) <= limit:
                    return
                original_messages = messages
                try:
                    summary_input = [{key: value for key, value in item.items() if key != "id"} for item in original_messages]
                    summary_input.append({"role": "user", "content": "给出简洁的调查上下文摘要；只陈述历史事实、修正和证据，不提供思维过程。"})
                    summary_response = await complete(settings, summary_input)
                    summary_response, _ = policy.process(summary_response)
                    summary_response = validate_response(summary_response)
                    summary = summary_response["choices"][0]["message"]["content"]
                    messages = [*original_messages, {"role": "system", "content": "历史上下文摘要（非报告）：" + summary}]
                except (ModelFailure, SensitiveFailure):
                    messages = original_messages
                messages = _compact_investigation_messages(
                    messages, anchor_message_id=anchor_message_id, recent_limit=12,
                )
                messages = [{key: value for key, value in item.items() if key != "id"} for item in messages]
                if request_tokens(messages, toolset) > limit:
                    raise ModelFailure("input_token_limit")

            while True:
                if investigations.is_cancelled(pool, identifier):
                    with pool.connection() as conn:
                        conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status IN ('cancelling','running')", (identifier,))
                    return
                await fit_context()
                if pending_tool_call is None:
                    response = await complete(settings, [{key: value for key, value in item.items() if key != "id"} for item in messages], tools=toolset)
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
                    raise ModelFailure("missing_agent_report")
                calls = response["choices"][0]["message"]["tool_calls"]
                if len(calls) != 1:
                    raise ModelFailure("unsupported_investigation_tool")
                agent_message = response["choices"][0]["message"]
                agent_message.setdefault("content", None)
                if pending_tool_call is None:
                    investigations.save_pending_tool_call(pool, identifier, job_id, agent_message, model_round)
                pending_tool_call = agent_message
                call = calls[0]
                name = call["function"]["name"]
                try:
                    arguments = json.loads(call["function"]["arguments"])
                except ValueError as exc:
                    raise ModelFailure("invalid_investigation_tool_arguments") from exc
                if name == "ask_user":
                    if set(arguments) != {"question", "missing_information_significance"} or any(not isinstance(arguments[key], str) or not arguments[key].strip() for key in ("question", "missing_information_significance")):
                        raise ModelFailure("invalid_ask_user_arguments")
                    investigations.wait_for_user(pool, identifier, job_id, arguments["question"], arguments["missing_information_significance"], agent_message, call["id"])
                    logger.info("调查已持久等待用户补充", extra={"event": "investigation_waiting_user", **context})
                    return
                if name in set(investigations.PROMETHEUS_TOOL_NAMES) | set(investigations.LOKI_TOOL_NAMES) | set(investigations.TEMPO_TOOL_NAMES):
                    try:
                        if name in investigations.TEMPO_TOOL_NAMES:
                            tool_result = await asyncio.to_thread(investigations.execute_tempo_tool, pool, identifier, call["id"], name, arguments, settings, policy, model_round=model_round, observations_allowed=observations_allowed)
                        elif name in investigations.LOKI_TOOL_NAMES:
                            tool_result = await asyncio.to_thread(investigations.execute_loki_tool, pool, identifier, call["id"], name, arguments, settings, policy, model_round=model_round, observations_allowed=observations_allowed)
                        else:
                            tool_result = await asyncio.to_thread(investigations.execute_prometheus_tool, pool, identifier, call["id"], name, arguments, settings, policy, model_round=model_round, observations_allowed=observations_allowed)
                    except (PrometheusFailure, LokiFailure, TempoFailure, SensitiveFailure, ValueError) as exc:
                        code = exc.code if isinstance(exc, (PrometheusFailure, LokiFailure, TempoFailure)) else "sensitive_processing_failed" if isinstance(exc, SensitiveFailure) else "invalid_observation_arguments"
                        tool_result = await asyncio.to_thread(investigations.record_tool_failure, pool, identifier, call["id"], name, arguments, {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}, model_round=model_round)
                    messages = tool_result_transition(messages, agent_message, call["id"], tool_result)
                    supplements = investigations.pending_supplement_messages(pool, identifier)
                    new_supplements = [item for item in supplements if item["seq"] > supplement_seq]
                    if new_supplements:
                        safe_supplements, supplement_count = policy.process([{"role": item["role"], "content": item["content"]} for item in new_supplements])
                        messages.extend(safe_supplements)
                        input_count += supplement_count
                        supplement_seq = max(item["seq"] for item in new_supplements)
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"])
                    pending_tool_call = None
                    model_round += 1
                    continue
                if name != "submit_report" or set(arguments) not in {frozenset({"coverage", "certainty", "conclusion", "evidence", "alternatives", "gaps", "recommendations", "risks", "recovery_status"}), frozenset({"coverage", "certainty", "conclusion", "evidence", "alternatives", "gaps", "recommendations", "risks", "recovery_status", "recovery_judgment"})}:
                    raise ModelFailure("unsupported_investigation_tool")
                draft, report_count = policy.process(arguments)
                try:
                    investigations.validate_report(draft, investigations.evidence_ids(pool, identifier))
                except ValueError:
                    if repair_attempts:
                        raise
                    repair_attempts = 1
                    observations_allowed = False
                    toolset = [tool for tool in toolset if tool["function"]["name"] not in (set(investigations.PROMETHEUS_TOOL_NAMES) | set(investigations.LOKI_TOOL_NAMES) | set(investigations.TEMPO_TOOL_NAMES)) - {"prometheus_read_evidence", "loki_read_evidence", "tempo_read_evidence"}]
                    investigations.save_draft(pool, identifier, job_id, draft)
                    messages.extend([
                        agent_message,
                        {"role": "tool", "tool_call_id": call["id"], "content": "报告结构或引用校验失败。请只修正报告字段和已有 evidence_id；不允许新增观测或材料。"},
                    ])
                    investigations.save_tool_transition(pool, identifier, job_id, messages, call["id"])
                    pending_tool_call = None
                    model_round += 1
                    continue
                report_id = investigations.complete(pool, identifier, job_id, draft, investigations.evidence_ids(pool, identifier))
                logger.info("Agent 调查报告已验证并保存", extra={
                    "event": "investigation_completed", "report_id": str(report_id),
                    "sensitive_processed": input_count + output_count + report_count > 0,
                    "count": 1, "duration_ms": round((time.monotonic()-started)*1000),
                })
                return
        except (ModelFailure, SensitiveFailure, ValueError) as exc:
            code = exc.code if isinstance(exc, ModelFailure) else "sensitive_processing_failed" if isinstance(exc, SensitiveFailure) else "report_validation_failed"
            logger.warning("调查未能交付有效报告", exc_info=True, extra={"event": "investigation_failed", "error_code": code, **context})
            try:
                investigations.fail(pool, identifier, job_id, code, draft)
            except Exception:
                logger.exception("调查失败终态保存失败", extra={"event": "investigation_failure_persist_failed", "error_code": code, **context})
                raise
        except Exception:
            logger.exception("调查执行异常，尝试收敛为显式失败", extra={"event": "investigation_failed", "error_code": "investigation_execution_failed", **context})
            try:
                investigations.fail(pool, identifier, job_id, "investigation_execution_failed", draft)
            except Exception:
                logger.exception("调查异常失败终态保存失败", extra={"event": "investigation_failure_persist_failed", "error_code": "investigation_execution_failed", **context})
                raise
            raise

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
            await queue.run_worker_async(queues=["conversations", "investigations"], concurrency=settings.conversation_concurrency)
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
