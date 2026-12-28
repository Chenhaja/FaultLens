"""PostgreSQL conversation history and Turn result delivery."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.investigation_title import investigation_display_name
from faultlens.persistence.contracts.conversation_repository import ConversationHistory
from faultlens.react_loop import AgentRunResult, AgentRunStatus


@dataclass(slots=True)
class PostgresConversationRepository:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID

    async def load(self) -> ConversationHistory:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT id,role,content FROM messages WHERE conversation_id=%s ORDER BY seq",
                (self.conversation_id,),
            ).fetchall()
            summary = conn.execute(
                "SELECT context_summary FROM conversations WHERE id=%s", (self.conversation_id,),
            ).fetchone()
            if summary is None:
                raise RuntimeError("处理所属会话缺失")
            referenced = conn.execute(
                "SELECT m.id AS message_id,i.id AS investigation_id,i.status,r.id AS report_id,r.content AS report "
                "FROM turns t JOIN message_investigation_references x ON x.message_id=t.user_message_id "
                "JOIN messages m ON m.id=x.message_id JOIN investigations i ON i.id=x.investigation_id "
                "JOIN investigation_reports r ON r.investigation_id=i.id WHERE t.id=%s ORDER BY x.investigation_id",
                (self.turn_id,),
            ).fetchall()
        return ConversationHistory(
            [{"id": str(row["id"]), "role": row["role"], "content": row["content"]} for row in rows],
            summary["context_summary"],
            [{
                "message_id": str(row["message_id"]), "investigation_id": str(row["investigation_id"]),
                "status": row["status"], "report_id": str(row["report_id"]), "report": row["report"],
            } for row in referenced],
        )

    async def deliver(
        self, messages: list[dict[str, Any]], result: AgentRunResult, *,
        summary: dict[str, Any] | None, sensitive_processed: bool,
    ) -> None:
        await asyncio.to_thread(
            deliver_turn, self.pool, self.conversation_id, self.turn_id, messages, result,
            owner=(self.attempt_id, self.worker_run_id), summary=summary,
            sensitive_processed=sensitive_processed,
        )


def running_investigation_context(pool: ConnectionPool[Any], conversation_id: UUID) -> UUID | None:
    """Read the active running candidate; delivery must recheck under lock."""
    with pool.connection() as conn:
        row = conn.execute(
            "SELECT i.id FROM conversations c JOIN investigations i "
            "ON i.id=c.active_investigation_id AND i.conversation_id=c.id "
            "WHERE c.id=%s AND i.status='running'", (conversation_id,),
        ).fetchone()
    return row["id"] if row is not None else None


def deliver_turn(
    pool: ConnectionPool[Any], conversation_id: UUID, turn_id: UUID,
    messages: list[dict[str, Any]], result: AgentRunResult, *,
    owner: tuple[UUID, UUID] | None = None, summary: dict[str, Any] | None = None,
    sensitive_processed: bool = False,
) -> UUID | None:
    """Atomically persist one Turn and any Investigation materialization.

    The origin keeps the legacy handoff representation. Continuations use
    ``investigation_turns`` because the legacy pointer requires the immutable
    source user message, not the continuation's own user message.
    """
    investigation_id: UUID | None = None
    content = result.assistant_content if result.assistant_content.strip() else ""
    if result.status is AgentRunStatus.FAILED:
        content = ""
    legacy_response = dict(result.model_response) if result.model_response else None
    result_payload: dict[str, Any] = legacy_response or {
        "status": result.status.value,
        "report": content or None,
        "choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": content or None,
        }}],
    }
    delivery_metadata = result.delivery_metadata
    if result.question_receipt is not None:
        result_payload["question_receipt"] = result.question_receipt
    # Delivery metadata is persisted through turns.status/error_code/model_turn
    # and turn_checkpoint, keeping the legacy model response byte-for-byte intact.

    with pool.connection() as conn:
        with conn.transaction():
            conversation = conn.execute(
                "SELECT active_investigation_id,next_seq FROM conversations WHERE id=%s FOR UPDATE",
                (conversation_id,),
            ).fetchone()
            if conversation is None:
                raise ValueError("conversation not found")
            turn = conn.execute(
                "SELECT id,user_message_id,status,investigation_id,attempt_id,worker_run_id FROM turns "
                "WHERE id=%s AND conversation_id=%s FOR UPDATE",
                (turn_id, conversation_id),
            ).fetchone()
            if turn is None:
                raise ValueError("turn not found")
            if owner is not None:
                if (turn["attempt_id"], turn["worker_run_id"]) != owner:
                    return None
                live_worker = conn.execute(
                    "SELECT id FROM worker_runs WHERE id=%s AND exited_at IS NULL "
                    "AND reconciled_at IS NULL FOR SHARE", (owner[1],),
                ).fetchone()
                if live_worker is None:
                    return None
            elif turn["attempt_id"] is not None or turn["worker_run_id"] is not None:
                # Unclaimed delivery (the stand-alone seam) cannot bypass a claim.
                return None
            user = conn.execute(
                "SELECT content FROM messages WHERE id=%s AND conversation_id=%s",
                (turn["user_message_id"], conversation_id),
            ).fetchone()
            fallback = user["content"] if user else "Investigation"

            # Cancellation is a durable fence.  Keep a late result for audit,
            # but never create messages, investigations, or active-pointer
            # changes after cancellation was accepted.
            if turn["status"] in {"cancelled", "cancelling"}:
                late_payload = {**result_payload, "faultlens_delivery": {**delivery_metadata, "late": True}}
                conn.execute(
                    "UPDATE turns SET response=%s,error_code=%s,error_message=%s,"
                    "status='cancelled' WHERE id=%s AND conversation_id=%s "
                    "AND status IN ('cancelled','cancelling')",
                    (Jsonb(late_payload), result.error_code,
                     "Turn result arrived after cancellation", turn_id, conversation_id),
                )
                return None

            # create_investigation is a domain handoff: its executor atomically
            # creates the queued Investigation and fences the Turn before the
            # Harness delivery callback runs.  Persist the ReAct checkpoint here
            # without materializing a second Investigation.
            if result.handoff is not None and result.handoff.get("investigation_id") is not None:
                handed_off_id = UUID(str(result.handoff["investigation_id"]))
                if turn["status"] == "handed_off" and turn["investigation_id"] == handed_off_id:
                    if summary is not None:
                        conn.execute(
                            "UPDATE conversations SET context_summary=%s WHERE id=%s",
                            (Jsonb(summary), conversation_id),
                        )
                    conn.execute(
                        "UPDATE turns SET turn_checkpoint=%s,model_turn=%s "
                        "WHERE id=%s AND conversation_id=%s AND status='handed_off'",
                        (Jsonb(messages), result.model_turn, turn_id, conversation_id),
                    )
                    return handed_off_id
                return None

            if turn["status"] != ("running" if owner is not None else "queued"):
                return None
            if summary is not None and result.status is not AgentRunStatus.FAILED:
                conn.execute(
                    "UPDATE conversations SET context_summary=%s WHERE id=%s",
                    (Jsonb(summary), conversation_id),
                )

            assistant_id: UUID | None = None
            if content:
                assistant_id = uuid4()
                conn.execute(
                    "INSERT INTO messages(id,conversation_id,role,content,seq) "
                    "VALUES (%s,%s,'assistant',%s,%s)",
                    (assistant_id, conversation_id, content, conversation["next_seq"]),
                )
                conn.execute(
                    "UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s",
                    (conversation_id,),
                )

            is_investigation_result = result.status in {
                AgentRunStatus.REPORT, AgentRunStatus.HANDOFF,
            }
            if result.status is AgentRunStatus.NONE:
                conn.execute(
                    "UPDATE turns SET status='succeeded',response=%s,assistant_message_id=%s,"
                    "turn_checkpoint=%s,model_turn=%s,sensitive_processed=sensitive_processed OR %s "
                    "WHERE id=%s AND conversation_id=%s",
                    (Jsonb(result_payload), assistant_id, Jsonb(messages),
                     result.model_turn, sensitive_processed, turn_id, conversation_id),
                )

            elif result.status is AgentRunStatus.FAILED:
                error_message = (
                    f"处理失败，未保存助手回答（{result.error_code}）"
                    if owner is not None else "Turn failed"
                )
                conn.execute(
                    "UPDATE turns SET status='failed',response=%s,assistant_message_id=NULL,"
                    "error_code=%s,error_message=%s,"
                    "turn_checkpoint=CASE WHEN %s THEN turn_checkpoint ELSE %s END,"
                    "model_turn=CASE WHEN %s THEN model_turn ELSE %s END "
                    "WHERE id=%s AND conversation_id=%s "
                    "AND status IN ('queued','running','handed_off')",
                    (Jsonb(result_payload), result.error_code, error_message,
                     result.preserve_checkpoint, Jsonb(messages), result.preserve_checkpoint, result.model_turn,
                     turn_id, conversation_id),
                )

            active_id = conversation["active_investigation_id"]
            active = (
                conn.execute(
                    "SELECT id,status,source_turn_id FROM investigations "
                    "WHERE id=%s AND conversation_id=%s AND status='running' FOR UPDATE",
                    (active_id, conversation_id),
                ).fetchone() if active_id else None
            )

            if is_investigation_result:
                if active is not None:
                    investigation_id = active["id"]
                    investigation_status = (
                        "completed" if result.status is AgentRunStatus.REPORT else "running"
                    )
                    conn.execute(
                        "UPDATE investigations SET status=%s,model_context=%s,"
                        "turn_checkpoint=%s,model_turn=%s WHERE id=%s",
                        (investigation_status, Jsonb(messages), Jsonb(messages),
                         result.model_turn, investigation_id),
                    )
                else:
                    investigation_id = uuid4()
                    investigation_status = (
                        "completed" if result.status is AgentRunStatus.REPORT else "running"
                    )
                    conn.execute(
                        "INSERT INTO investigations("
                        "id,conversation_id,source_message_id,source_turn_id,turn_id,"
                        "request_id,request_fingerprint,job_id,status,model_context,"
                        "display_name,turn_checkpoint,model_turn) "
                        "VALUES (%s,%s,%s,%s,%s,%s,NULL,NULL,%s,%s,%s,%s,%s)",
                        (investigation_id, conversation_id, turn["user_message_id"],
                         turn_id, turn_id, uuid4(), investigation_status, Jsonb(messages),
                         investigation_display_name(content or None, fallback), Jsonb(messages),
                         result.model_turn),
                    )
                    conn.execute(
                        "UPDATE conversations SET active_investigation_id=%s WHERE id=%s",
                        (investigation_id, conversation_id),
                    )

                # Only the source Turn can use the legacy ownership pointer.
                # Continuations keep their own messages and link at delivery.
                is_origin = active is None or active["source_turn_id"] == turn_id
                if is_origin:
                    conn.execute(
                        "UPDATE messages SET investigation_id=%s "
                        "WHERE conversation_id=%s AND id IN (%s,%s)",
                        (investigation_id, conversation_id, turn["user_message_id"], assistant_id),
                    )
                conn.execute(
                    "UPDATE turns SET investigation_id=%s,status=%s,"
                    "response=%s,assistant_message_id=%s,error_code=NULL,error_message=NULL,"
                    "turn_checkpoint=%s,model_turn=%s WHERE id=%s AND conversation_id=%s",
                    (investigation_id if is_origin else None,
                     "handed_off" if is_origin else "succeeded", Jsonb(result_payload),
                     assistant_id, Jsonb(messages), result.model_turn, turn_id, conversation_id),
                )
                conn.execute(
                    "INSERT INTO investigation_turns("
                    "investigation_id,turn_id,conversation_id,result_type) "
                    "VALUES (%s,%s,%s,%s)",
                    (investigation_id, turn_id, conversation_id, result.status.value),
                )
            elif result.status is AgentRunStatus.FAILED and active is not None and not result.preserve_checkpoint:
                # Do not set turns.investigation_id: migration 005 couples it
                # to status='handed_off'. The independent relation is enough to
                # show the failed Turn while keeping Investigation running.
                investigation_id = active["id"]
                conn.execute(
                    "UPDATE investigations SET turn_checkpoint=%s,model_turn=%s WHERE id=%s",
                    (Jsonb(messages), result.model_turn, investigation_id),
                )
                conn.execute(
                    "INSERT INTO investigation_turns("
                    "investigation_id,turn_id,conversation_id,result_type) "
                    "VALUES (%s,%s,%s,'failed')",
                    (investigation_id, turn_id, conversation_id),
                )
    return investigation_id
