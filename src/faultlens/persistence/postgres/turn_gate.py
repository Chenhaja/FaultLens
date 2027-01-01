"""PostgreSQL claim, admission, and settlement for a conversation Turn."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool


def _lock_turn_conversation(conn: Any, turn_id: str) -> None:
    conn.execute(
        "SELECT c.id FROM conversations c JOIN turns t ON t.conversation_id=c.id "
        "WHERE t.id=%s FOR UPDATE OF c", (turn_id,),
    ).fetchone()


def claim_queued_turn(
    pool: ConnectionPool[Any], turn_id: str, job_id: int, attempt_id: UUID, worker_run_id: UUID,
) -> dict[str, Any] | None:
    """Claim only the queued Turn for this job and live Worker."""
    with pool.connection() as conn:
        _lock_turn_conversation(conn, turn_id)
        row = conn.execute(
            "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s "
            "WHERE id=%s AND job_id=%s AND status='queued' AND recovery_frontier IS NULL "
            "AND EXISTS (SELECT 1 FROM worker_runs WHERE id=%s AND exited_at IS NULL "
            "AND reconciled_at IS NULL) RETURNING conversation_id",
            (attempt_id, worker_run_id, turn_id, job_id, worker_run_id),
        ).fetchone()
        return dict(row) if row is not None else None


def read_owned_turn(
    conn: Any, turn_id: str, attempt_id: UUID, worker_run_id: UUID,
) -> dict[str, Any] | None:
    """Read the current attempt's status without taking additional locks."""
    row = conn.execute(
        "SELECT t.id,t.status FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
        "WHERE t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
        "AND w.exited_at IS NULL AND w.reconciled_at IS NULL",
        (turn_id, attempt_id, worker_run_id),
    ).fetchone()
    return dict(row) if row is not None else None


def _settle_cancelling_turn(conn: Any, turn_id: str, attempt_id: UUID, worker_run_id: UUID) -> None:
    conn.execute(
        "UPDATE turns SET status='cancelled' WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='cancelling'",
        (turn_id, attempt_id, worker_run_id),
    )


def settle_turn_failure(
    pool: ConnectionPool[Any], turn_id: str, attempt_id: UUID, worker_run_id: UUID, code: str,
) -> None:
    """Persist the safe fallback error only for a running, owned Turn; cancellation wins."""
    with pool.connection() as conn:
        _lock_turn_conversation(conn, turn_id)
        if read_owned_turn(conn, turn_id, attempt_id, worker_run_id) is None:
            return
        _settle_cancelling_turn(conn, turn_id, attempt_id, worker_run_id)
        conn.execute(
            "UPDATE turns SET status='failed',error_code=%s,error_message=%s WHERE id=%s "
            "AND attempt_id=%s AND worker_run_id=%s AND status='running'",
            (code, "处理失败，未保存助手回答（" + code + "）", turn_id, attempt_id, worker_run_id),
        )


def settle_turn_cancel(
    pool: ConnectionPool[Any], turn_id: str, attempt_id: UUID, worker_run_id: UUID,
) -> bool:
    """Return whether the attempt was still owned, even if cancellation was already settled."""
    with pool.connection() as conn:
        _lock_turn_conversation(conn, turn_id)
        if read_owned_turn(conn, turn_id, attempt_id, worker_run_id) is None:
            return False
        _settle_cancelling_turn(conn, turn_id, attempt_id, worker_run_id)
    return True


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


def observation_selection_matches(
    conn: Any, conversation_id: UUID, active_investigation_id: UUID | None, selected_investigation_id: UUID | None,
) -> bool:
    """Caller holds the conversation and Turn locks; a terminal pointer is not a selection."""
    current = conn.execute(
        "SELECT id,status,job_id,EXISTS (SELECT 1 FROM investigation_turns it "
        "WHERE it.conversation_id=i.conversation_id AND it.investigation_id=i.id "
        "AND it.turn_id=i.source_turn_id) AS canonical "
        "FROM investigations i WHERE conversation_id=%s "
        "AND status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE OF i",
        (conversation_id,),
    ).fetchone()
    if selected_investigation_id is None:
        return current is None
    return (current is not None and current["id"] == active_investigation_id == selected_investigation_id
            and current["status"] == "running" and current["job_id"] is None and current["canonical"])
