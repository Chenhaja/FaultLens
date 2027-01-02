"""PostgreSQL admission scope and status checks for a claimed Turn."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool


@dataclass(slots=True)
class PostgresTurnGate:
    pool: ConnectionPool[Any]
    turn_id: str
    attempt_id: UUID
    worker_run_id: UUID
    owned: Callable[[Any, str, UUID], dict[str, Any] | None]

    @contextmanager
    def admit_model(self) -> Iterator[bool]:
        with self.pool.connection() as conn:
            conn.execute(
                "SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id WHERE t.id=%s FOR UPDATE OF c",
                (self.turn_id,),
            ).fetchone()
            turn = self.owned(conn, self.turn_id, self.attempt_id)
            if turn is None:
                raise RuntimeError("处理记录缺失")
            if turn["status"] == "cancelling":
                conn.execute(
                    "UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'",
                    (self.turn_id, self.attempt_id, self.worker_run_id),
                )
                yield False
                return
            if turn["status"] != "running":
                raise RuntimeError("处理不再允许模型调用")
            yield True

    @contextmanager
    def watch(self) -> Iterator[str]:
        with self.pool.connection() as conn:
            turn = self.owned(conn, self.turn_id, self.attempt_id)
            if turn is None:
                raise RuntimeError("处理记录缺失")
            status: str = turn["status"]
            yield status
