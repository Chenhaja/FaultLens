"""单机普通会话监督入口；只相信本进程持有的 Popen.wait 退出证明。

部署必须只经此入口运行一个原生 Worker。监督者失联、未托管 Worker 或
数据库不可用导致退出证明未落库时，拒绝自动接管；不提供跨主机死亡判断。
本入口不循环重启；完成一次退出清理后交给部署者重启。禁止另行启用队列
的 stalled-job 自动重试，也不将临时片段作为恢复位置。
"""
from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

from procrastinate import App
from procrastinate.jobs import Status
from psycopg_pool import ConnectionPool

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.logging import configure_logging
from faultlens.queue import create_conversation_queue

logger = logging.getLogger("faultlens.supervisor")
_RETIREMENT_CODE = "legacy_investigation_retired"
_INTERRUPTION = "执行进程已确认退出，本轮未交付回答，不会自动继续。"


def register_worker(pool: ConnectionPool[Any]) -> UUID:
    """一次性绑定本机执行 UUID，未托管启动不能自行证明退出。

    Args:
        pool: 当前 Worker 的连接池。

    Returns:
        本次进程执行身份，不使用 PID。

    Raises:
        ValueError: 监督凭据无效或已使用。
        psycopg.Error: 已存在未确认退出的执行者或数据库不可用。
    """
    identity = os.environ.get("FAULTLENS_WORKER_RUN_ID")
    with pool.connection() as conn:
        if identity is None:
            guard = conn.execute("SELECT pg_try_advisory_xact_lock(1919022) AS acquired").fetchone()
            if guard is None or not guard["acquired"]:
                raise ValueError("监督者正在运行，拒绝启动未托管 Worker")
            run_id = uuid4()
            conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (run_id,))
            logger.warning("未托管 Worker 不支持自动恢复，退出后保持接管门禁", extra={"event": "worker_unmanaged_started", "count": 1, "worker_run_id": str(run_id)})
            return run_id
        run_id = UUID(identity)
        row = conn.execute("UPDATE worker_runs SET child_started=true WHERE id=%s AND supervisor_id=%s AND NOT child_started AND exited_at IS NULL AND reconciled_at IS NULL RETURNING id", (run_id, UUID(os.environ["FAULTLENS_SUPERVISOR_ID"]))).fetchone()
        if row is None:
            raise ValueError("Worker 监督身份已失效，拒绝启动")
        return run_id


async def _retire_investigations(pool: ConnectionPool[Any], queue: App) -> None:
    """Settle obsolete job-backed executions under the exclusive supervisor gate.

    The caller has checked or reconciled the prior worker. Do not replay any
    old wake-up or infer the outcome of an interrupted external operation.
    """
    with pool.connection() as conn:
        if conn.execute("SELECT 1 FROM worker_runs WHERE exited_at IS NULL LIMIT 1").fetchone():
            raise ValueError("旧执行者无退出证明，拒绝退役调查任务")
        # Serialize linked legacy changes in the same order as conversation
        # writes. Retain history, including the old active pointer and question.
        conn.execute("""
            SELECT c.id FROM conversations c JOIN investigations i ON i.conversation_id=c.id
            WHERE i.job_id IS NOT NULL AND i.status IN ('queued','waiting_user','running','recovering','cancelling')
            ORDER BY c.id FOR UPDATE OF c
        """).fetchall()
        conn.execute("""
            UPDATE investigations SET
                status=CASE WHEN status='cancelling' THEN 'cancelled' ELSE 'failed' END,
                failure_code=CASE WHEN status='cancelling' THEN failure_code ELSE %s END,
                failure_message=CASE WHEN status='cancelling' THEN failure_message ELSE %s END,
                pending_supplement_request_id=NULL
            WHERE job_id IS NOT NULL AND status IN ('queued','waiting_user','running','recovering','cancelling')
        """, (_RETIREMENT_CODE, "旧调查执行路径已退役，未执行的调查不会自动继续。"))
        # Include previously terminal rows with unsettled old work. These
        # writes are idempotent, so a crash before queue cleanup is safe.
        conn.execute("""
            UPDATE investigation_supplements s SET status='not_included',request_id=NULL,
                status_reason=CASE WHEN i.status='cancelled' THEN 'investigation_cancelled' ELSE %s END
            FROM investigations i WHERE s.investigation_id=i.id AND i.job_id IS NOT NULL
                AND s.turn_id IS NULL AND s.status IN ('pending','in_flight')
        """, (_RETIREMENT_CODE,))
        conn.execute("""
            UPDATE investigation_tool_lifecycle t SET state='unknown',updated_at=now(),
                result=jsonb_build_object('status','unknown','error_code',%s::text)
            FROM investigations i WHERE t.investigation_id=i.id AND i.job_id IS NOT NULL
                AND t.state IN ('pending','running')
        """, (_RETIREMENT_CODE,))
        conn.execute("""
            UPDATE tcp_tls_checks c SET status='unknown',completed_at=now(),
                result=jsonb_build_object('status','unknown','error_code',%s::text,'host',c.host,
                                          'port',c.port,'tls',c.arguments->'tls','network_view','worker')
            FROM investigations i WHERE c.investigation_id=i.id AND i.job_id IS NOT NULL AND c.status='running'
        """, (_RETIREMENT_CODE,))
        conn.execute("""
            UPDATE http_health_checks c SET status='unknown',completed_at=now(),
                result=jsonb_build_object('status','unknown','error_code',%s::text)
            FROM investigations i WHERE c.investigation_id=i.id AND i.job_id IS NOT NULL AND c.status='running'
        """, (_RETIREMENT_CODE,))
    # Use official queue operations; keep durable job rows and their FKs.
    # The gate excludes consumers. Production no longer has a producer for
    # this queue, and the isolated evaluator cannot run against this DB here.
    for status in ("todo", "doing"):
        for job in await queue.job_manager.list_jobs_async(queue="investigations", status=status):
            with pool.connection() as conn:
                investigation = conn.execute("SELECT status FROM investigations WHERE job_id=%s", (job.id,)).fetchone()
            delivered = investigation is not None and investigation["status"] in {
                "completed", "completed_conclusive", "completed_inconclusive",
            }
            await queue.job_manager.finish_job(job, Status.SUCCEEDED if delivered else Status.FAILED, delete_job=False)


async def _retire_before_start(settings: Settings, pool: ConnectionPool[Any]) -> None:
    queue, _ = create_conversation_queue(settings)
    async with queue.open_async():
        await _retire_investigations(pool, queue)
        await _retire_staged_turns(pool, queue)


async def _reconcile_evaluator_investigations(pool: ConnectionPool[Any], queue: App, run_id: UUID) -> None:
    """Keep the independent RCAEval worker's prior recovery in its isolated DB."""
    investigation_jobs = list(await queue.job_manager.list_jobs_async(queue="investigations", status="doing"))
    for job in investigation_jobs:
        with pool.connection() as conn:
            investigation = conn.execute(
                "SELECT id,status,worker_run_id,recovery_count FROM investigations WHERE job_id=%s FOR UPDATE",
                (job.id,),
            ).fetchone()
            if investigation is not None and investigation["worker_run_id"] not in (None, run_id):
                raise ValueError("调查任务不属于已退出执行者")
            recover = investigation is not None and investigation["status"] in {"queued", "running"} and investigation["recovery_count"] == 0
            if recover:
                conn.execute(
                    "UPDATE investigations SET status=CASE WHEN status='running' THEN 'recovering' ELSE status END,"
                    "recovery_count=1,recovered_run_id=%s WHERE id=%s AND job_id=%s",
                    (run_id, investigation["id"], job.id),
                )
            elif investigation is not None and investigation["status"] == "cancelling":
                conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status='cancelling'", (investigation["id"],))
        if recover:
            await queue.job_manager.retry_job(job)
        else:
            await queue.job_manager.finish_job(job, Status.FAILED, delete_job=False)
    with pool.connection() as conn:
        conn.execute("UPDATE investigations SET status='failed',failure_code='execution_interrupted',failure_message='执行进程已确认退出，恢复次数已耗尽' WHERE worker_run_id=%s AND status='running' AND recovery_count>=1", (run_id,))
        conn.execute("UPDATE investigations SET status='cancelled' WHERE worker_run_id=%s AND status='cancelling'", (run_id,))
        conn.execute(
            "UPDATE investigation_supplements s SET status='not_included',status_reason=CASE WHEN i.status='cancelled' THEN 'investigation_cancelled' ELSE i.failure_code END,request_id=NULL "
            "FROM investigations i WHERE i.id=s.investigation_id AND i.worker_run_id=%s "
            "AND i.status IN ('failed','cancelled') AND s.status IN ('pending','in_flight')",
            (run_id,),
        )


async def _retire_staged_turns(pool: ConnectionPool[Any], queue: App) -> None:
    """Settle formerly started Turns queued by a prior version; never wake a replay."""
    # The legacy staging write clears both owners but keeps the frontier and
    # the proven dead worker ID. A genuine unstarted queue retry has no frontier.
    with pool.connection() as conn:
        conn.execute("""
            SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id
            JOIN worker_runs w ON w.id=t.recovered_run_id
            WHERE t.status='queued' AND t.recovery_frontier IS NOT NULL AND w.exited_at IS NOT NULL
            ORDER BY c.id FOR UPDATE OF c
        """).fetchall()
        conn.execute("""
            UPDATE turns t SET status='interrupted',error_code='execution_interrupted',error_message=%s
            FROM worker_runs w WHERE t.recovered_run_id=w.id AND w.exited_at IS NOT NULL
                AND t.status='queued' AND t.recovery_frontier IS NOT NULL
        """, (_INTERRUPTION,))
        # Also catch a retry of cleanup after business settlement and before ACK.
        retired = {row["job_id"] for row in conn.execute("""
            SELECT t.job_id FROM turns t JOIN worker_runs w ON w.id=t.recovered_run_id
            WHERE t.status='interrupted' AND t.worker_run_id IS NULL AND w.exited_at IS NOT NULL
        """).fetchall()}
    if retired:
        for job in await queue.job_manager.list_jobs_async(queue="conversations", status="todo"):
            if job.id in retired:
                await queue.job_manager.finish_job(job, Status.FAILED, delete_job=False)


async def _reconcile_conversation_jobs(pool: ConnectionPool[Any], queue: App, run_id: UUID) -> int:
    doing = list(await queue.job_manager.list_jobs_async(queue="conversations", status="doing"))
    for job in doing:
        with pool.connection() as conn:
            conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.job_id=%s FOR UPDATE OF c", (job.id,)).fetchone()
            turn = conn.execute(
                "SELECT id,status,worker_run_id,recovery_count,recovered_run_id,"
                "recovery_frontier IS NOT NULL AS staged FROM turns WHERE job_id=%s FOR UPDATE", (job.id,),
            ).fetchone()
            if turn is not None and turn["worker_run_id"] not in (None, run_id):
                raise ValueError("队列任务不属于已退出执行者")
            requeue = False
            if turn is not None:
                status = turn["status"]
                if status == "queued" and turn["staged"]:
                    proof = conn.execute("SELECT 1 FROM worker_runs WHERE id=%s AND exited_at IS NOT NULL", (turn["recovered_run_id"],)).fetchone()
                    if proof is None:
                        raise ValueError("旧轮次缺少原执行者退出证明")
                    conn.execute("UPDATE turns SET status='interrupted',error_code='execution_interrupted',error_message=%s WHERE id=%s", (_INTERRUPTION, turn["id"]))
                elif status == "queued":
                    # This Turn was never started. Retain the bounded retry of
                    # its queue delivery, not a retry of business execution.
                    requeue = turn["recovery_count"] == 0 or turn["recovered_run_id"] == run_id
                    if requeue:
                        conn.execute("UPDATE turns SET recovery_count=1,recovered_run_id=%s WHERE id=%s AND recovery_count=0", (run_id, turn["id"]))
                    else:
                        conn.execute("UPDATE turns SET status='failed',error_code='execution_interrupted',error_message='执行进程已确认退出，未开始处理，队列重领次数已耗尽' WHERE id=%s", (turn["id"],))
                elif status == "running" and turn["worker_run_id"] == run_id:
                    conn.execute("UPDATE turns SET status='interrupted',error_code='execution_interrupted',error_message=%s WHERE id=%s", (_INTERRUPTION, turn["id"]))
                elif status == "cancelling" and turn["worker_run_id"] == run_id:
                    conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (turn["id"],))
        if requeue:
            await queue.job_manager.retry_job(job)
        else:
            # A delivered result survives the gap before the native ACK.
            state = Status.SUCCEEDED if turn is None or turn["status"] in {"succeeded", "handed_off"} else Status.FAILED
            await queue.job_manager.finish_job(job, state, delete_job=False)
    # A native ACK may precede process exit (e.g. a fenced stale attempt).
    # Match only the dead worker's owned in-flight Turns, even without a doing job.
    with pool.connection() as conn:
        conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.worker_run_id=%s AND t.status IN ('running','cancelling') ORDER BY c.id FOR UPDATE OF c", (run_id,)).fetchall()
        conn.execute("UPDATE turns SET status='cancelled' WHERE worker_run_id=%s AND status='cancelling'", (run_id,))
        conn.execute("UPDATE turns SET status='interrupted',error_code='execution_interrupted',error_message=%s WHERE worker_run_id=%s AND status='running'", (_INTERRUPTION, run_id))
    return len(doing)


async def reconcile(settings: Settings, pool: ConnectionPool[Any], run_id: UUID, *, evaluator: bool = False) -> None:
    """按持久退出证明有限收敛业务与原生队列，重复唤醒不重复生成。

    Args:
        settings: 当前部署配置；后续领取重新加载授权及模型局部限制。
        pool: 当前监督者连接池。
        run_id: 待清理的执行身份。

    Raises:
        ValueError: 未取得可靠退出证明。
        psycopg.Error: 业务保存或官方队列操作失败，保留门禁等待重启清理。
    """
    logger.info("退出执行清理开始", extra={"event": "worker_recovery_started", "worker_run_id": str(run_id)})
    queue, _ = create_conversation_queue(settings)
    try:
        async with queue.open_async():
            with pool.connection() as conn:
                proof = conn.execute("SELECT exited_at,reconciled_at FROM worker_runs WHERE id=%s", (run_id,)).fetchone()
                if proof is None or proof["exited_at"] is None:
                    raise ValueError("缺少原执行者退出证明，拒绝接管")
                if proof["reconciled_at"] is not None:
                    return
                # 全队列排他门禁贯穿领取前窗口，因此本队列所有 doing 都属于已退出者。
                # 不读取/猜测内部表，不依赖 worker 心跳；由官方列表和完成/重试 API 清理。
            count = 0
            if evaluator:
                await _reconcile_evaluator_investigations(pool, queue, run_id)
            else:
                count = await _reconcile_conversation_jobs(pool, queue, run_id)
                await _retire_staged_turns(pool, queue)
                await _retire_investigations(pool, queue)
            with pool.connection() as conn:
                conn.execute("UPDATE worker_runs SET reconciled_at=clock_timestamp() WHERE id=%s AND exited_at IS NOT NULL", (run_id,))
    except Exception:
        logger.exception("退出执行清理失败，禁止启动替代执行者", extra={"event": "worker_recovery_failed", "worker_run_id": str(run_id)})
        raise
    logger.info("退出执行清理完成", extra={"event": "worker_recovery_completed", "worker_run_id": str(run_id), "count": count})


def supervise(command: Sequence[str] | None = None, *, evaluator: bool = False) -> int:
    """持有本机子进程句柄，wait 确认退出后才持久化证明并收敛遗留任务。

    Args:
        command: 测试或独立评测指定子进程入口；生产 CLI 固定为原生 Worker。
        evaluator: 仅隔离 RCAEval 选择旧调查队列的评测恢复行为。

    Returns:
        已确认退出子进程的退出码。

    Raises:
        ValueError: 已有无退出证明的执行者，拒绝接管。
        OSError: 启动失败，不伪造进程退出证明。
        psycopg.Error: 证明或清理保存失败，保留门禁。
    """
    configure_logging()
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    settings = Settings.load()
    pool = create_pool(settings)
    supervisor_id, run_id = uuid4(), uuid4()
    logger.info("本机监督开始", extra={"event": "worker_supervision_started", "worker_run_id": str(run_id)})
    try:
        # 数据库会话锁只串行化监督操作，不是进程退出证明；断 PG 后持久门禁仍在。
        with pool.connection() as guard:
            lock = guard.execute("SELECT pg_try_advisory_lock(1919022) AS acquired").fetchone()
            if lock is None or not lock["acquired"]:
                raise ValueError("另一个监督者正在运行，拒绝接管")
            try:
                with pool.connection() as conn:
                    previous = conn.execute("SELECT id,exited_at FROM worker_runs WHERE reconciled_at IS NULL").fetchone()
                if previous is not None:
                    if previous["exited_at"] is None:
                        raise ValueError("旧执行者无退出证明；监督者失联时禁止自动接管")
                    asyncio.run(reconcile(settings, pool, previous["id"], evaluator=evaluator))
                elif not evaluator:
                    # On the first production run there may be no outstanding
                    # worker identity, but todo/waiting jobs still need retiring.
                    asyncio.run(_retire_before_start(settings, pool))
                with pool.connection() as conn:
                    conn.execute("INSERT INTO worker_runs(id,supervisor_id) VALUES (%s,%s)", (run_id, supervisor_id))
                env = dict(os.environ, FAULTLENS_WORKER_RUN_ID=str(run_id), FAULTLENS_SUPERVISOR_ID=str(supervisor_id))
                child = subprocess.Popen(list(command) if command is not None else [sys.executable, "-s", "-m", "faultlens.worker"], env=env)
                code = child.wait()
                with pool.connection() as conn:
                    conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s WHERE id=%s AND supervisor_id=%s AND exited_at IS NULL", (code, run_id, supervisor_id))
                asyncio.run(reconcile(settings, pool, run_id, evaluator=evaluator))
            finally:
                guard.execute("SELECT pg_advisory_unlock(1919022)")
    except Exception:
        logger.exception("本机监督失败，保留未确认执行门禁", extra={"event": "worker_supervision_failed", "worker_run_id": str(run_id)})
        raise
    finally:
        pool.close()
    logger.info("本机监督完成", extra={"event": "worker_supervision_completed", "worker_run_id": str(run_id), "exit_code": code})
    return code


def main() -> None:
    """启动单机监督入口，不提供按 PID 或跨主机接管。

    Raises:
        ValueError: 当前部署没有安全接管依据。
    """
    raise SystemExit(supervise())


if __name__ == "__main__":
    main()
