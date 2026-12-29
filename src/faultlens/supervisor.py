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

from procrastinate.jobs import Status
from psycopg_pool import ConnectionPool

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.logging import configure_logging
from faultlens.persistence.postgres.turn_recovery import stage_interrupted_turn
from faultlens.queue import create_queue

logger = logging.getLogger("faultlens.supervisor")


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
            run_id = uuid4()
            conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (run_id,))
            logger.warning("未托管 Worker 不支持自动恢复，退出后保持接管门禁", extra={"event": "worker_unmanaged_started", "count": 1, "worker_run_id": str(run_id)})
            return run_id
        run_id = UUID(identity)
        row = conn.execute("UPDATE worker_runs SET child_started=true WHERE id=%s AND supervisor_id=%s AND NOT child_started AND exited_at IS NULL AND reconciled_at IS NULL RETURNING id", (run_id, UUID(os.environ["FAULTLENS_SUPERVISOR_ID"]))).fetchone()
        if row is None:
            raise ValueError("Worker 监督身份已失效，拒绝启动")
        return run_id


async def reconcile(settings: Settings, pool: ConnectionPool[Any], run_id: UUID) -> None:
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
    queue, _, _ = create_queue(settings)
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
            doing = list(await queue.job_manager.list_jobs_async(queue="conversations", status="doing"))
            for job in doing:
                with pool.connection() as conn:
                    turn = conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.job_id=%s FOR UPDATE OF c", (job.id,)).fetchone()
                    turn = conn.execute("SELECT id,status,worker_run_id,recovery_count,recovered_run_id FROM turns WHERE job_id=%s FOR UPDATE", (job.id,)).fetchone()
                    if turn is not None and turn["worker_run_id"] not in (None, run_id):
                        raise ValueError("队列任务不属于已退出执行者")
                    requeue = turn is not None and turn["status"] == "queued" and (
                        turn["recovery_count"] == 0 or turn["recovered_run_id"] == run_id
                    )
                    if requeue:
                        conn.execute("UPDATE turns SET recovery_count=1,recovered_run_id=%s WHERE id=%s", (run_id, turn["id"]))
                    elif turn is not None and job.id is not None and stage_interrupted_turn(conn, job.id, run_id):
                        requeue = True
                    elif turn is not None:
                        conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND status='cancelling' AND worker_run_id=%s", (turn["id"], run_id))
                        conn.execute("UPDATE turns SET status='failed',error_code='execution_interrupted',error_message='执行进程已确认退出，未保存完整回答，不能自动重新生成' WHERE id=%s AND status IN ('running','queued')", (turn["id"],))
                if requeue:
                    await queue.job_manager.retry_job(job)
                else:
                    # A delivered report or handoff is already terminal, even without the queue ACK.
                    state = Status.SUCCEEDED if turn is None or turn["status"] in {"succeeded", "handed_off"} else Status.FAILED
                    await queue.job_manager.finish_job(job, state, delete_job=False)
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
                        if investigation["status"] == "running":
                            conn.execute(
                                "UPDATE investigations SET status='recovering',recovery_count=1,recovered_run_id=%s "
                                "WHERE id=%s AND job_id=%s AND status='running'",
                                (run_id, investigation["id"], job.id),
                            )
                            # Keep the product-visible recovery state until the replacement claims this same job.
                        else:
                            conn.execute(
                                "UPDATE investigations SET recovery_count=1,recovered_run_id=%s "
                                "WHERE id=%s AND job_id=%s AND status='queued'",
                                (run_id, investigation["id"], job.id),
                            )
                    elif investigation is not None and investigation["status"] == "cancelling":
                        conn.execute("UPDATE investigations SET status='cancelled' WHERE id=%s AND status='cancelling'", (investigation["id"],))
                if recover:
                    await queue.job_manager.retry_job(job)
                else:
                    await queue.job_manager.finish_job(job, Status.FAILED, delete_job=False)
            # 原生 Worker 可能在业务提交前已将 job 标为 failed/todo；同样不能留下 running。
            with pool.connection() as conn:
                conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.worker_run_id=%s AND t.status IN ('running','cancelling') ORDER BY c.id FOR UPDATE OF c", (run_id,)).fetchall()
                conn.execute("UPDATE turns SET status='cancelled' WHERE worker_run_id=%s AND status='cancelling'", (run_id,))
                conn.execute("UPDATE turns SET status='failed',error_code='execution_interrupted',error_message='执行进程已确认退出，缺少可靠续接位置' WHERE worker_run_id=%s AND status='running'", (run_id,))
                conn.execute("UPDATE investigations SET status='failed',failure_code='execution_interrupted',failure_message='执行进程已确认退出，恢复次数已耗尽' WHERE worker_run_id=%s AND status='running' AND recovery_count>=1", (run_id,))
                conn.execute("UPDATE investigations SET status='cancelled' WHERE worker_run_id=%s AND status='cancelling'", (run_id,))
                conn.execute(
                    "UPDATE investigation_supplements s SET status='not_included',status_reason=CASE WHEN i.status='cancelled' THEN 'investigation_cancelled' ELSE i.failure_code END,request_id=NULL "
                    "FROM investigations i WHERE i.id=s.investigation_id AND i.worker_run_id=%s "
                    "AND i.status IN ('failed','cancelled') AND s.status IN ('pending','in_flight')",
                    (run_id,),
                )
                conn.execute("UPDATE worker_runs SET reconciled_at=clock_timestamp() WHERE id=%s AND exited_at IS NOT NULL", (run_id,))
    except Exception:
        logger.exception("退出执行清理失败，禁止启动替代执行者", extra={"event": "worker_recovery_failed", "worker_run_id": str(run_id)})
        raise
    logger.info("退出执行清理完成", extra={"event": "worker_recovery_completed", "worker_run_id": str(run_id), "count": len(doing)})


def supervise(command: Sequence[str] | None = None) -> int:
    """持有本机子进程句柄，wait 确认退出后才持久化证明并收敛遗留任务。

    Args:
        command: 仅供嵌入测试指定子进程入口；CLI 固定为原生 Worker。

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
                    asyncio.run(reconcile(settings, pool, previous["id"]))
                with pool.connection() as conn:
                    conn.execute("INSERT INTO worker_runs(id,supervisor_id) VALUES (%s,%s)", (run_id, supervisor_id))
                env = dict(os.environ, FAULTLENS_WORKER_RUN_ID=str(run_id), FAULTLENS_SUPERVISOR_ID=str(supervisor_id))
                child = subprocess.Popen(list(command) if command is not None else [sys.executable, "-s", "-m", "faultlens.worker"], env=env)
                code = child.wait()
                with pool.connection() as conn:
                    conn.execute("UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=%s WHERE id=%s AND supervisor_id=%s AND exited_at IS NULL", (code, run_id, supervisor_id))
                asyncio.run(reconcile(settings, pool, run_id))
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
