"""独立原生 Procrastinate Worker，无模型自动重试与中断恢复。"""
from __future__ import annotations

import asyncio
import logging
import sys
import time
from uuid import uuid4

from psycopg.types.json import Jsonb

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.model import complete, ModelFailure, validate_response
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.logging import configure_logging
from faultlens.queue import create_queue
from faultlens.realtime import save_fragment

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
    pool = create_pool(settings)

    def fail(turn_id: str, code: str) -> None:
        """在成功事务回滚后单独持久化固定安全失败原因。"""
        with pool.connection() as conn:
            conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
            conn.execute("UPDATE turns SET status='failed',error_code=%s,error_message=%s WHERE id=%s AND status='running'", (code, "处理失败，未保存助手回答（" + code + "）", turn_id))

    async def execute(turn_id: str) -> None:
        """领取处理，调用模型，并原子提交完整成功产物。

        Args:
            turn_id: 处理标识。

        Raises:
            Exception: 非预期故障安全记录且保存失败后继续向原生队列传播。
        """
        started = time.monotonic()
        context = {"turn_id": turn_id}
        logger.info("会话处理开始", extra={"event": "turn_started", **context})
        try:
            attempt_id = uuid4()
            with pool.connection() as conn:
                conn.execute("SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c", (turn_id,)).fetchone()
                turn = conn.execute("UPDATE turns SET status='running',attempt_id=%s WHERE id=%s AND status='queued' RETURNING conversation_id", (attempt_id, turn_id)).fetchone()
                if turn is None:
                    logger.info("处理已经领取或结束，不重复调用模型", extra={"event": "turn_completed", "count": 0, **context})
                    return
                conversation_id = turn["conversation_id"]
                messages = conn.execute("SELECT role,content FROM messages WHERE conversation_id=%s ORDER BY seq", (conversation_id,)).fetchall()
            save_fragment(pool, turn_id, attempt_id, 1, "", "generating")
            safe_messages, input_count = policy.process(messages)
            response = await complete(settings, safe_messages)
            response, output_count = policy.process(response)
            response = validate_response(response)
            content = response["choices"][0]["message"]["content"]
            # 任意正则无法证明未结束前缀安全，只发布完整验证并脱敏后的正文。
            save_fragment(pool, turn_id, attempt_id, 2, content, "validated")
            with pool.connection() as conn:
                conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
                active = conn.execute("SELECT id FROM turns WHERE id=%s AND status='running' FOR UPDATE", (turn_id,)).fetchone()
                if active is None:
                    raise RuntimeError("处理不再处于执行状态")
                row = conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s RETURNING next_seq-1 AS seq", (conversation_id,)).fetchone()
                if row is None:
                    raise RuntimeError("处理所属会话缺失")
                message_id = uuid4()
                conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'assistant',%s,%s)", (message_id, conversation_id, content, row["seq"]))
                conn.execute("UPDATE turns SET response=%s,assistant_message_id=%s,status='succeeded',sensitive_processed=sensitive_processed OR %s WHERE id=%s", (Jsonb(response), message_id, input_count + output_count > 0, turn_id))
        except (ModelFailure, SensitiveFailure) as exc:
            code = exc.code if isinstance(exc, ModelFailure) else "sensitive_processing_failed"
            fail(turn_id, code)
            logger.warning("会话处理失败，无重试或替代回答", exc_info=True, extra={"event": "turn_failed", "error_code": code, "duration_ms": round((time.monotonic()-started)*1000), **context})
            return
        except Exception:
            logger.exception("会话处理发生非预期错误", extra={"event": "turn_failed", "error_code": "internal_error", **context})
            fail(turn_id, "internal_error")
            raise
        logger.info("会话处理及完整产物保存完成", extra={"event": "turn_completed", "duration_ms": round((time.monotonic()-started)*1000), "count": 1, "output_bytes": len(content.encode()), **context})

    queue, _ = create_queue(settings, execute)
    try:
        async with queue.open_async():
            await queue.run_worker_async(queues=["conversations"], concurrency=settings.conversation_concurrency)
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
