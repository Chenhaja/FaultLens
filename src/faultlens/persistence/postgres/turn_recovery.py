"""Read a claimed Turn's durable recovery materials; never infer its execution frontier."""
from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.recovery import RecoveryCall, RecoveryClaim, RecoveryFenceLost, RecoverySnapshot, ToolReceipt


@dataclass(frozen=True, slots=True)
class PostgresTurnRecovery:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID

    def _lock_claim(self, conn: Any) -> Any:
        # Same lock order as normal Turn delivery. Hold these only long enough
        # to read the snapshot or admit a task, never during model/tool I/O.
        conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (self.conversation_id,)).fetchone()
        row = conn.execute(
            "SELECT t.turn_checkpoint,t.recovery_count FROM turns t "
            "JOIN worker_runs w ON w.id=t.worker_run_id "
            "JOIN worker_runs old ON old.id=t.recovered_run_id "
            "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
            "AND t.status='running' AND t.recovery_count>0 AND old.id<>w.id AND old.exited_at IS NOT NULL "
            "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t FOR SHARE OF w,old",
            (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id),
        ).fetchone()
        if row is None:
            raise RecoveryFenceLost
        return row

    def _claim(self, row: Any) -> RecoveryClaim:
        return RecoveryClaim(str(self.conversation_id), str(self.turn_id), str(self.attempt_id),
                             str(self.worker_run_id), row["recovery_count"])

    async def load(self) -> RecoverySnapshot:
        return await asyncio.to_thread(self._load)

    def _load(self) -> RecoverySnapshot:
        with self.pool.connection() as conn:
            current = self._lock_claim(conn)
            prior = conn.execute(
                "SELECT previous.turn_checkpoint FROM turns previous "
                "JOIN messages p ON p.conversation_id=previous.conversation_id AND p.id=previous.user_message_id "
                "JOIN turns current ON current.id=%s AND current.conversation_id=previous.conversation_id "
                "JOIN messages c ON c.conversation_id=current.conversation_id AND c.id=current.user_message_id "
                "WHERE previous.conversation_id=%s AND p.seq<c.seq "
                "AND previous.status IN ('succeeded','handed_off') "
                "AND jsonb_typeof(previous.turn_checkpoint)='array' AND previous.turn_checkpoint<>'[]'::jsonb "
                "ORDER BY p.seq DESC LIMIT 1",
                (self.turn_id, self.conversation_id),
            ).fetchone()
            rows = conn.execute(
                "SELECT model_turn,call_id,tool_name,arguments,status,result,call_index "
                "FROM investigation_tool_calls WHERE conversation_id=%s AND turn_id=%s "
                "ORDER BY model_turn,call_index", (self.conversation_id, self.turn_id),
            ).fetchall()
        claim = self._claim(current)
        wal = tuple(ToolReceipt(
            RecoveryCall(claim.conversation_id, claim.turn_id, row["model_turn"], row["call_id"],
                         row["tool_name"], row["arguments"]), row["status"], row["result"], row["call_index"],
        ) for row in rows)
        # A previous delivery is historical context only. Turn evidence is not
        # a whole tool receipt; legacy Investigation receipts lack this Turn's
        # identity. Nothing in today's schema independently bounds the last
        # attempted model round. #77 must supply an independently fenced reader.
        return RecoverySnapshot(claim, prior["turn_checkpoint"] if prior else None, current["turn_checkpoint"], wal)

    @contextmanager
    def admit(self, claim: RecoveryClaim) -> Iterator[None]:
        with self.pool.connection() as conn:
            if self._claim(self._lock_claim(conn)) != claim:
                raise RecoveryFenceLost
            yield
