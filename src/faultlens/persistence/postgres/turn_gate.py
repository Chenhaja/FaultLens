"""PostgreSQL admission scope and status checks for a claimed Turn."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool


def lock_live_turn_claim(
    conn: Any, conversation_id: UUID, turn_id: UUID, attempt_id: UUID, worker_run_id: UUID,
) -> str | None:
    """Lock the exact Turn and worker exit fence; caller locks the conversation first."""
    row = conn.execute(
        "SELECT t.status FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
        "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
        "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t FOR SHARE OF w",
        (conversation_id, turn_id, attempt_id, worker_run_id),
    ).fetchone()
    return str(row["status"]) if row else None


def request_turn_cancel(conn: Any, conversation_id: UUID, turn: dict[str, Any]) -> dict[str, Any]:
    """Use the locked Turn's own claim, not an Investigation's execution identity."""
    if turn["status"] == "queued":
        updated = conn.execute(
            "UPDATE turns SET status='cancelled' WHERE id=%s AND conversation_id=%s "
            "AND status='queued' AND attempt_id IS NULL AND worker_run_id IS NULL "
            "RETURNING id,status,investigation_id,attempt_id,worker_run_id",
            (turn["id"], conversation_id),
        ).fetchone()
    elif turn["status"] == "running":
        updated = conn.execute(
            "UPDATE turns SET status='cancelling' WHERE id=%s AND conversation_id=%s "
            "AND status='running' AND attempt_id IS NOT DISTINCT FROM %s "
            "AND worker_run_id IS NOT DISTINCT FROM %s "
            "RETURNING id,status,investigation_id,attempt_id,worker_run_id",
            (turn["id"], conversation_id, turn["attempt_id"], turn["worker_run_id"]),
        ).fetchone()
    else:
        return turn
    return updated if updated is not None else turn


@dataclass(slots=True)
class PostgresTurnGate:
    pool: ConnectionPool[Any]
    turn_id: str
    attempt_id: UUID
    worker_run_id: UUID
    owned: Callable[[Any, str, UUID], dict[str, Any] | None]
    admission_connection: Any = field(default=None, init=False, repr=False)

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
            self.admission_connection = conn
            try:
                yield True
            finally:
                self.admission_connection = None

    @contextmanager
    def watch(self) -> Iterator[str]:
        with self.pool.connection() as conn:
            turn = self.owned(conn, self.turn_id, self.attempt_id)
            if turn is None:
                raise RuntimeError("处理记录缺失")
            status: str = turn["status"]
            yield status
