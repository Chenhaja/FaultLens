"""Short, fenced transactions for canonical Supplement windows."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from typing import Any, Callable
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.model import ModelFailure, validate_response
from faultlens.persistence.contracts.turn_supplements import FrozenSupplement
from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim
from faultlens.tool_pipeline import prepare_model_tool_batch


_MAX_RESPONSE_RECEIPT_BYTES = 256 * 1024


def _lock_selection(conn: Any, conversation_id: UUID, investigation_id: UUID) -> bool:
    # The caller holds the conversation lock before the Turn/worker or Investigation.
    return conn.execute(
        "SELECT i.id FROM conversations c JOIN investigations i "
        "ON i.id=c.active_investigation_id AND i.conversation_id=c.id "
        "WHERE c.id=%s AND i.id=%s AND i.status='running' AND i.job_id IS NULL "
        "AND EXISTS (SELECT 1 FROM investigation_turns it WHERE it.conversation_id=c.id "
        "AND it.investigation_id=i.id AND it.turn_id=i.source_turn_id) FOR UPDATE OF i",
        (conversation_id, investigation_id),
    ).fetchone() is not None


def accept_supplement(
    conn: Any, conversation_id: UUID, investigation_id: UUID, *, message_id: UUID,
    submission_id: UUID, fingerprint: str, content: str, seq: int, expected_turn_id: UUID | None = None,
) -> UUID | None:
    """Under the submission's conversation lock, attach input to the exact live claim."""
    window = conn.execute(
        "SELECT turn_id, attempt_id, worker_run_id FROM turn_supplement_windows "
        "WHERE conversation_id=%s AND investigation_id=%s", (conversation_id, investigation_id),
    ).fetchone()
    if window is None or (expected_turn_id is not None and window["turn_id"] != expected_turn_id):
        return None
    turn_id: UUID = window["turn_id"]
    if (lock_live_turn_claim(conn, conversation_id, turn_id, window["attempt_id"], window["worker_run_id"]) != "running"
            or not _lock_selection(conn, conversation_id, investigation_id)):
        return None
    if conn.execute(
        "SELECT 1 FROM investigation_supplements WHERE conversation_id=%s AND turn_id=%s "
        "AND status IN ('pending', 'in_flight')",
        (conversation_id, turn_id),
    ).fetchone():
        return None
    conn.execute(
        "INSERT INTO messages(id,conversation_id,role,content,seq,investigation_id) VALUES (%s,%s,'user',%s,%s,%s)",
        (message_id, conversation_id, content, seq, investigation_id),
    )
    conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
    conn.execute(
        "INSERT INTO investigation_supplements(conversation_id,submission_id,fingerprint,user_message_id,"
        "investigation_id,turn_id,turn_attempt_id) VALUES (%s,%s,%s,%s,%s,%s,%s)",
        (conversation_id, submission_id, fingerprint, message_id, investigation_id, turn_id, window["attempt_id"]),
    )
    return turn_id


def _response_receipt(response: dict[str, Any]) -> dict[str, Any]:
    """Retain the complete safe assistant message, not transport metadata or a transcript."""
    choice = response["choices"][0]
    finish = choice["finish_reason"]
    message = choice["message"]
    # A receipt is not provider protocol history. Accept only the fields
    # needed to prove the complete, policy-processed response.
    assistant = {"role": "assistant", "content": message.get("content")}
    if finish == "tool_calls":
        # Use the same protocol-safe argument representation as ReAct for
        # deferred/malformed input, without keeping arbitrary provider fields.
        calls, history_calls = prepare_model_tool_batch(message["tool_calls"], None)
        assistant["tool_calls"] = [{
            "id": call.call_id, "type": "function", "function": {
                "name": call.name, "arguments": history_call["function"]["arguments"],
            },
        } for call, history_call in zip(calls, history_calls, strict=True)]
    body = validate_response({"choices": [{"finish_reason": finish, "message": assistant}]})
    size = len(json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    if size > _MAX_RESPONSE_RECEIPT_BYTES:
        raise ModelFailure("supplement_response_limit")
    return body


@dataclass(frozen=True, slots=True)
class PostgresTurnSupplements:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    admission_connection: Callable[[], Any]

    def _lock(self, conn: Any, investigation_id: UUID) -> bool:
        return (conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (self.conversation_id,)).fetchone()
                is not None and lock_live_turn_claim(
                    conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id,
                ) == "running" and _lock_selection(conn, self.conversation_id, investigation_id))

    def _admission(self) -> Any:
        conn = self.admission_connection()
        if conn is None:
            raise RuntimeError("supplement operation outside model admission")
        return conn

    def open_window(self, investigation_id: UUID) -> bool:
        conn = self._admission()
        if not self._lock(conn, investigation_id):
            return False
        self._insert_window(conn, investigation_id)
        self._invalidate_empty_window(conn)
        return True

    def _invalidate_empty_window(self, conn: Any) -> None:
        # The conversation, Turn claim and Investigation are already fenced.
        # An unresolved receipt makes availability false even with a window.
        # Reopening on inclusion and closing on a Turn status change already
        # invalidate History via their own durable changes.
        conn.execute(
            "SELECT record_change('conversation',%s,'supplement.availability',%s) "
            "WHERE NOT EXISTS (SELECT 1 FROM investigation_supplements WHERE conversation_id=%s AND turn_id=%s "
            "AND status IN ('pending', 'in_flight'))",
            (self.conversation_id, self.turn_id, self.conversation_id, self.turn_id),
        )

    def _insert_window(self, conn: Any, investigation_id: UUID) -> None:
        conn.execute(
            "INSERT INTO turn_supplement_windows(conversation_id,turn_id,investigation_id,attempt_id,worker_run_id) "
            "VALUES (%s,%s,%s,%s,%s)",
            (self.conversation_id, self.turn_id, investigation_id, self.attempt_id, self.worker_run_id),
        )

    def _delete_window(self, conn: Any, investigation_id: UUID) -> None:
        deleted = conn.execute(
            "DELETE FROM turn_supplement_windows WHERE conversation_id=%s AND turn_id=%s AND attempt_id=%s "
            "AND worker_run_id=%s AND investigation_id=%s",
            (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id, investigation_id),
        )
        if deleted.rowcount != 1:
            raise ModelFailure("supplement_request_unavailable")

    async def close_window(self, investigation_id: UUID, *, keep_pending: bool = False) -> bool:
        return await asyncio.to_thread(self._close, investigation_id, keep_pending=keep_pending)

    def _close(self, investigation_id: UUID, *, keep_pending: bool) -> bool:
        with self.pool.connection() as conn:
            if not self._lock(conn, investigation_id):
                # A lost claim is not proof that no input was accepted.
                raise ModelFailure("supplement_claim_unavailable")
            window = conn.execute(
                "SELECT EXISTS (SELECT 1 FROM investigation_supplements s WHERE s.conversation_id=w.conversation_id "
                "AND s.turn_id=w.turn_id AND s.turn_attempt_id=w.attempt_id "
                "AND s.investigation_id=w.investigation_id AND s.status='pending') AS pending "
                "FROM turn_supplement_windows w WHERE w.conversation_id=%s AND w.turn_id=%s AND w.attempt_id=%s "
                "AND w.worker_run_id=%s AND w.investigation_id=%s",
                (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id, investigation_id),
            ).fetchone()
            if window is None:
                raise ModelFailure("supplement_request_unavailable")
            if window["pending"] and keep_pending:
                # Keep the exact window for the next admission to freeze; the
                # unresolved receipt still prevents another input being accepted.
                return True
            self._delete_window(conn, investigation_id)
            if not window["pending"]:
                self._invalidate_empty_window(conn)
            return bool(window["pending"])

    def freeze_for_request(self, investigation_id: UUID, model_turn: int, *, keep_empty_window: bool) -> FrozenSupplement | None:
        # Serialize against HTTP submission and cancellation in the very same
        # transaction that admits the next normal model request.
        conn = self._admission()
        if not self._lock(conn, investigation_id):
            raise ModelFailure("supplement_claim_unavailable")
        request_id = uuid4()
        row = conn.execute(
            "UPDATE investigation_supplements s SET status='in_flight',request_id=%s FROM messages m "
            "WHERE s.conversation_id=%s AND s.turn_id=%s AND s.turn_attempt_id=%s AND s.investigation_id=%s "
            "AND s.status='pending' AND m.conversation_id=s.conversation_id AND m.id=s.user_message_id "
            "RETURNING s.user_message_id,m.content",
            (request_id, self.conversation_id, self.turn_id, self.attempt_id, investigation_id),
        ).fetchone()
        if row is not None or not keep_empty_window:
            self._delete_window(conn, investigation_id)
        if row is None:
            if not keep_empty_window:
                self._invalidate_empty_window(conn)
            return None
        return FrozenSupplement(row["user_message_id"], request_id, row["content"], model_turn)

    async def record_response(self, investigation_id: UUID, frozen: FrozenSupplement,
                              response: dict[str, Any], *, reopen: bool) -> None:
        await asyncio.to_thread(self._record, investigation_id, frozen, response, reopen=reopen)

    def _record(self, investigation_id: UUID, frozen: FrozenSupplement, response: dict[str, Any], *, reopen: bool) -> None:
        receipt = _response_receipt(response)
        with self.pool.connection() as conn:
            if not self._lock(conn, investigation_id):
                raise ModelFailure("supplement_claim_unavailable")
            if conn.execute(
                "UPDATE investigation_supplements SET status='included',inclusion_model_round=%s,inclusion_response=%s "
                "WHERE conversation_id=%s AND turn_id=%s AND turn_attempt_id=%s AND investigation_id=%s "
                "AND user_message_id=%s AND status='in_flight' AND request_id=%s",
                (frozen.model_turn, Jsonb(receipt), self.conversation_id, self.turn_id, self.attempt_id,
                 investigation_id, frozen.message_id, frozen.request_id),
            ).rowcount != 1:
                raise ModelFailure("supplement_request_unavailable")
            # The next batch can take new input as soon as this receipt is
            # durable, without exposing a gap between settlement and reopening.
            if reopen:
                self._insert_window(conn, investigation_id)
