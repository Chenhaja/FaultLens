"""生产原生 Worker：只领取会话 Turn，并由 Harness 执行。"""
from __future__ import annotations

import asyncio
import logging
import sys
import time
from typing import Any
from uuid import UUID, uuid4

from psycopg import Error as PostgresError

from faultlens.bootstrap import assemble_claimed_turn, complete_conversation
from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.harness import ClaimedTurnInput, Sessions, run_claimed_attempt
from faultlens.logging import configure_logging
from faultlens.persistence.postgres.turn_gate import (
    claim_queued_turn, read_owned_turn, settle_turn_cancel, settle_turn_failure,
)
from faultlens.queue import create_conversation_queue
from faultlens.realtime import save_fragment
from faultlens.safety import SensitivePolicy
from faultlens.supervisor import register_worker
from faultlens.tool_registry import build_default_registry as _worker_tool_registry
from faultlens.topology_refresh_background import BackgroundTopologyRefresh

logger = logging.getLogger("faultlens.worker")


async def run() -> None:
    """按部署并发运行原生 Worker，模型调用期间不持数据库事务。

    Raises:
        ValueError: 部署配置或数据库版本不支持。
        psycopg.Error: 持久化或队列访问失败。
    """
    configure_logging()
    settings = Settings.load()
    policy = SensitivePolicy(settings)
    sessions = Sessions()
    topology_refresh = BackgroundTopologyRefresh(settings)
    pool = create_pool(settings)
    try:
        worker_run_id = register_worker(pool)
    except BaseException:
        pool.close()
        raise

    def owned(conn: Any, turn_id: str, attempt_id: UUID) -> dict[str, Any] | None:
        return read_owned_turn(conn, turn_id, attempt_id, worker_run_id)

    def settle_cancel(turn_id: str, attempt_id: UUID) -> None:
        """仅在本地调用已退出且仍持有当前身份时收敛取消。"""
        if settle_turn_cancel(pool, turn_id, attempt_id, worker_run_id):
            logger.info("会话处理已停止", extra={"event": "turn_cancelled", "turn_id": turn_id})

    def log_turn_outcome(turn_id: str, attempt_id: UUID, started: float, context: dict[str, Any],
                         *, error_code: str | None = None) -> None:
        # Observe the still-owned durable status; Harness may return even when
        # cancellation or the execution fence prevented normal delivery.
        try:
            with pool.connection() as conn:
                current = owned(conn, turn_id, attempt_id)
        except PostgresError:
            logger.warning("无法读取会话处理终态", extra={"event": "turn_outcome_unavailable", **context})
            return
        if current is None:
            return
        extra = {**context, "duration_ms": round((time.monotonic() - started) * 1000)}
        if current["status"] in {"succeeded", "handed_off"}:
            logger.info("会话处理及 Turn 交付完成", extra={"event": "turn_completed", **extra})
        elif current["status"] == "failed":
            logger.warning("会话处理失败，无重试或替代回答", extra={"event": "turn_failed", "error_code": error_code, **extra})
        elif current["status"] == "cancelled":
            logger.info("会话处理已停止", extra={"event": "turn_cancelled", **extra})

    async def execute(turn_id: str, job_id: int) -> None:
        """Claim one Turn; Harness owns the ReAct lifecycle."""
        started = time.monotonic()
        context = {"turn_id": turn_id, "worker_run_id": str(worker_run_id), "job_id": job_id}
        attempt_id = uuid4()
        try:
            turn = claim_queued_turn(pool, turn_id, job_id, attempt_id, worker_run_id)
        except Exception:
            logger.exception("会话任务认领发生非预期错误",
                             extra={"event": "turn_failed", "error_code": "internal_error", **context})
            # The claim commit response may have been lost. Settle only if
            # this exact claim actually took ownership; never touch an unowned job.
            settle_turn_failure(pool, turn_id, attempt_id, worker_run_id, "internal_error")
            raise
        if turn is None:
            return

        def current_status() -> str | None:
            with pool.connection() as conn:
                current = owned(conn, turn_id, attempt_id)
            return current["status"] if current is not None else None

        def assemble() -> ClaimedTurnInput:
            save_fragment(pool, turn_id, attempt_id, 1, "", "generating")
            return assemble_claimed_turn(
                pool=pool, settings=settings, policy=policy, registry=_worker_tool_registry(),
                conversation_id=turn["conversation_id"], turn_id=turn_id, attempt_id=attempt_id,
                worker_run_id=worker_run_id,
                complete=complete_conversation, owned=owned, settle_cancel=settle_cancel,
                recovery_count=turn["recovery_count"], recovering=turn["recovering"],
                topology_refresh=topology_refresh,
                publish_validated=lambda content: save_fragment(pool, turn_id, attempt_id, 2, content, "validated"),
            )

        logger.info("会话处理开始", extra={"event": "turn_started", **context})
        try:
            report_outcome, error_code = await run_claimed_attempt(
                assemble, current_status=current_status,
                settle_cancel=lambda: settle_cancel(turn_id, attempt_id),
                settle_failure=lambda code: settle_turn_failure(pool, turn_id, attempt_id, worker_run_id, code),
                sessions=sessions,
            )
        except Exception:
            logger.exception(
                "会话处理发生非预期错误",
                extra={"event": "turn_failed", "error_code": "internal_error", **context},
            )
            raise
        if report_outcome:
            log_turn_outcome(turn_id, attempt_id, started, context, error_code=error_code)

    queue, _ = create_conversation_queue(settings, execute)
    try:
        async with queue.open_async():
            await queue.run_worker_async(
                queues=["conversations"],
                concurrency=settings.conversation_concurrency,
                wait=True,
            )
    finally:
        pool.close()


def main() -> None:
    """使用 Windows 兼容事件循环启动独立 Worker。"""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(run())


if __name__ == "__main__":
    main()
