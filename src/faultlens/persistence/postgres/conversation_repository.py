"""PostgreSQL conversation history and Turn result delivery."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.context.input_note import render_input_note
from faultlens.investigation_title import investigation_display_name
from faultlens.persistence.contracts.conversation_repository import ConversationHistory, RunningInvestigationContext
from faultlens.persistence.postgres.reference_reports import CANONICAL_REPORT_JOIN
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
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            running = _running_investigation(conn, self.conversation_id)
            evidence = conn.execute(
                "SELECT e.id AS evidence_id,e.source,e.completeness,e.observed_at "
                "FROM investigation_turns it JOIN turn_evidence e "
                "ON e.conversation_id=it.conversation_id AND e.turn_id=it.turn_id "
                "WHERE it.conversation_id=%s AND it.investigation_id=%s "
                "ORDER BY e.observed_at DESC NULLS LAST,e.id LIMIT 20",
                (self.conversation_id, running["id"]),
            ).fetchall() if running is not None else []
            # The public timeline keeps the formal identity. Omit the retired
            # report from model input so a rebuilt summary cannot acquire it
            # as a source again. Other dialogue is unchanged, even if equal.
            rows = conn.execute("""
                WITH visible_messages AS (
                    SELECT m.id,m.role,m.content,m.seq FROM messages m
                    LEFT JOIN canonical_report_retirements retired
                      ON retired.conversation_id=m.conversation_id AND retired.report_id=m.id
                    WHERE m.conversation_id=%(conversation)s AND retired.report_id IS NULL AND NOT EXISTS (
                        SELECT 1 FROM investigation_supplements s WHERE s.user_message_id=m.id
                          AND s.turn_id IS NOT NULL AND s.status<>'included'
                    )
                ), attempts AS (
                    SELECT t.id,t.user_message_id,t.attempt_number,t.input_note,t.status,
                           min(t.attempt_number) FILTER (WHERE t.id=%(turn)s OR t.assistant_message_id IS NOT NULL)
                           OVER (PARTITION BY t.user_message_id) AS first_input_attempt,
                           max(answer.seq) OVER (PARTITION BY t.user_message_id ORDER BY t.attempt_number
                                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS previous_answer_seq
                    FROM turns t LEFT JOIN messages answer ON answer.id=t.assistant_message_id
                    WHERE t.conversation_id=%(conversation)s
                )
                SELECT id,role,content,input_note FROM (
                    SELECT m.id::text,m.role,m.content,first.input_note,m.seq,coalesce(first.attempt_number,0) AS attempt_number
                    FROM visible_messages m LEFT JOIN attempts first
                      ON first.user_message_id=m.id AND first.attempt_number=first.first_input_attempt AND m.role='user'
                    WHERE m.role<>'user' OR first.id IS NOT NULL OR NOT EXISTS (
                        SELECT 1 FROM attempts t WHERE t.user_message_id=m.id
                          AND (t.status IN ('cancelled','interrupted') OR t.input_note IS NOT NULL)
                    )
                    UNION ALL
                    SELECT t.id::text,'user','',t.input_note,coalesce(t.previous_answer_seq,m.seq),t.attempt_number
                    FROM attempts t JOIN visible_messages m ON m.id=t.user_message_id
                    WHERE t.input_note IS NOT NULL AND t.attempt_number IS DISTINCT FROM t.first_input_attempt
                ) segments ORDER BY seq,attempt_number
            """, {"conversation": self.conversation_id, "turn": self.turn_id}).fetchall()
            # Compacted prose is indivisible. Ignore only summaries with known
            # retired inputs and reconstruct from the safe formal history above.
            summary = conn.execute("""
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM canonical_report_retirements retired WHERE retired.conversation_id=c.id
                    AND ((c.context_summary->'source_message_ids') ? retired.report_id::text
                         OR c.context_summary->>'retired_through_message_id'=retired.report_id::text)
                ) THEN NULL ELSE c.context_summary END AS context_summary
                FROM conversations c WHERE c.id=%s
            """, (self.conversation_id,)).fetchone()
            if summary is None:
                raise RuntimeError("处理所属会话缺失")
            referenced = conn.execute(f"""
                SELECT x.message_id,i.id AS investigation_id,i.status,COALESCE(r.id,canonical.report_id) AS report_id,
                       COALESCE(r.content,to_jsonb(canonical.report)) AS report
                FROM turns t JOIN message_investigation_references x
                  ON x.message_id=t.user_message_id AND x.conversation_id=t.conversation_id
                JOIN investigations i ON i.id=x.investigation_id
                LEFT JOIN investigation_reports r ON r.investigation_id=i.id
                {CANONICAL_REPORT_JOIN}
                WHERE t.id=%s AND t.conversation_id=%s AND (r.id IS NOT NULL OR canonical.report IS NOT NULL)
                ORDER BY x.investigation_id
            """, (self.turn_id, self.conversation_id)).fetchall()
        return ConversationHistory(
            [{"id": str(row["id"]), "role": row["role"],
              "content": render_input_note(row["content"], row["input_note"])} for row in rows],
            summary["context_summary"],
            [{
                "message_id": str(row["message_id"]), "investigation_id": str(row["investigation_id"]),
                "status": row["status"], "report_id": str(row["report_id"]), "report": row["report"],
            } for row in referenced],
            RunningInvestigationContext(running["id"], running["source_message_id"], [{
                "evidence_id": str(row["evidence_id"]), "source": row["source"],
                "completeness": row["completeness"],
                "observed_at": row["observed_at"].isoformat() if row["observed_at"] else None,
            } for row in evidence]) if running is not None else None,
        )

    async def deliver(
        self, messages: list[dict[str, Any]], result: AgentRunResult, *,
        summary: dict[str, Any] | None, sensitive_processed: bool,
        selected_investigation_id: UUID | None = None,
    ) -> None:
        await asyncio.to_thread(
            deliver_turn, self.pool, self.conversation_id, self.turn_id, messages, result,
            owner=(self.attempt_id, self.worker_run_id), summary=summary,
            sensitive_processed=sensitive_processed, selected_investigation_id=selected_investigation_id,
            save_execution_context=False,
        )


def _running_investigation(conn: Any, conversation_id: UUID) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT i.id,i.source_message_id FROM conversations c JOIN investigations i "
        "ON i.id=c.active_investigation_id AND i.conversation_id=c.id "
        "WHERE c.id=%s AND i.status='running' AND i.job_id IS NULL "
        "AND EXISTS (SELECT 1 FROM investigation_turns it WHERE it.conversation_id=c.id "
        "AND it.investigation_id=i.id AND it.turn_id=i.source_turn_id)", (conversation_id,),
    ).fetchone()
    return dict(row) if row is not None else None


def running_investigation_context(pool: ConnectionPool[Any], conversation_id: UUID) -> UUID | None:
    """Read the active canonical candidate; a Turn's result may or may not link it."""
    with pool.connection() as conn:
        row = _running_investigation(conn, conversation_id)
    return row["id"] if row is not None else None


def deliver_turn(
    pool: ConnectionPool[Any], conversation_id: UUID, turn_id: UUID,
    messages: list[dict[str, Any]], result: AgentRunResult, *,
    owner: tuple[UUID, UUID] | None = None, summary: dict[str, Any] | None = None,
    sensitive_processed: bool = False, selected_investigation_id: UUID | None = None,
    save_execution_context: bool = True,
) -> UUID | None:
    """Atomically persist one Turn and any Investigation materialization.

    ``selected_investigation_id`` is the snapshot chosen before model work.
    A result cannot inherit a different Investigation at delivery time.
    The origin keeps the legacy handoff representation. Continuations use
    ``investigation_turns`` because the legacy pointer requires the immutable
    source user message, not the continuation's own user message.
    """
    investigation_id: UUID | None = None
    content = result.assistant_content if result.assistant_content.strip() else ""
    if result.status is AgentRunStatus.FAILED:
        content = ""
    # The notice belongs to the conversation, not a model response.
    legacy_response = (
        dict(result.model_response) if result.model_response and result.status is not AgentRunStatus.FAILED else None
    )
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
    # Keep the legacy response byte-for-byte intact. Only the legacy delivery
    # seam saves execution context; production persists formal dialogue and status.
    checkpoint = Jsonb(messages) if save_execution_context else None

    with pool.connection() as conn:
        with conn.transaction():
            conversation = conn.execute(
                "SELECT active_investigation_id,next_seq FROM conversations WHERE id=%s FOR UPDATE",
                (conversation_id,),
            ).fetchone()
            if conversation is None:
                raise ValueError("conversation not found")
            turn = conn.execute(
                "SELECT id,user_message_id,status,attempt_id,worker_run_id FROM turns "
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

            if turn["status"] != ("running" if owner is not None else "queued"):
                return None
            is_investigation_result = result.status in {AgentRunStatus.REPORT, AgentRunStatus.HANDOFF}
            active = None
            if result.status is not AgentRunStatus.NONE:
                current = conn.execute(
                    "SELECT id,status,job_id,source_turn_id FROM investigations WHERE conversation_id=%s "
                    "AND status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE",
                    (conversation_id,),
                ).fetchone()
                if (current is not None and current["id"] == conversation["active_investigation_id"]
                        == selected_investigation_id and current["status"] == "running"
                        and current["job_id"] is None):
                    active = current
                # The conversation and Turn are locked. Never rebind a stale
                # result or replace an Investigation opened after selection.
                if is_investigation_result and active is None and (
                    selected_investigation_id is not None or current is not None
                ):
                    late = {"faultlens_delivery": {
                        "status": result.status.value, "late": True, "model_turn": result.model_turn,
                    }}
                    conn.execute(
                        "UPDATE turns SET status='failed',response=%s,error_code='investigation_context_stale',"
                        "error_message=%s,model_turn=%s WHERE id=%s AND conversation_id=%s",
                        (Jsonb(late), "调查上下文已更新，未交付本轮调查结果", result.model_turn, turn_id, conversation_id),
                    )
                    return None

            if summary is not None and result.status is not AgentRunStatus.FAILED:
                conn.execute(
                    "UPDATE conversations SET context_summary=%s WHERE id=%s",
                    (Jsonb(summary), conversation_id),
                )

            assistant_id: UUID | None = None
            assistant_body = result.failure_notice or content
            if assistant_body:
                assistant_id = uuid4()
                conn.execute(
                    "INSERT INTO messages(id,conversation_id,role,content,seq) "
                    "VALUES (%s,%s,'assistant',%s,%s)",
                    (assistant_id, conversation_id, assistant_body, conversation["next_seq"]),
                )
                conn.execute(
                    "UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s",
                    (conversation_id,),
                )

            if result.status is AgentRunStatus.NONE:
                conn.execute(
                    "UPDATE turns SET status='succeeded',response=%s,assistant_message_id=%s,"
                    "turn_checkpoint=%s,model_turn=%s,sensitive_processed=sensitive_processed OR %s "
                    "WHERE id=%s AND conversation_id=%s",
                    (Jsonb(result_payload), assistant_id, checkpoint,
                     result.model_turn, sensitive_processed, turn_id, conversation_id),
                )

            elif result.status is AgentRunStatus.FAILED:
                error_message = result.failure_message or (
                    f"处理失败，未保存助手回答（{result.error_code}）"
                    if owner is not None else "Turn failed"
                )
                conn.execute(
                    "UPDATE turns SET status='failed',response=%s,assistant_message_id=%s,"
                    "error_code=%s,error_message=%s,"
                    "turn_checkpoint=COALESCE(%s,turn_checkpoint),"
                    "model_turn=CASE WHEN %s THEN model_turn ELSE %s END "
                    "WHERE id=%s AND conversation_id=%s "
                    "AND status IN ('queued','running','handed_off')",
                    (Jsonb(result_payload), assistant_id, result.error_code, error_message,
                     checkpoint if not result.preserve_checkpoint else None, result.preserve_checkpoint, result.model_turn,
                     turn_id, conversation_id),
                )

            if is_investigation_result:
                if active is not None:
                    investigation_id = active["id"]
                    investigation_status = (
                        "completed" if result.status is AgentRunStatus.REPORT else "running"
                    )
                    conn.execute(
                        "UPDATE investigations SET status=%s,model_context=COALESCE(%s,model_context),"
                        "turn_checkpoint=COALESCE(%s,turn_checkpoint),model_turn=%s WHERE id=%s",
                        (investigation_status, checkpoint, checkpoint,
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
                         turn_id, turn_id, uuid4(), investigation_status, checkpoint if checkpoint is not None else Jsonb([]),
                         investigation_display_name(content or None, fallback), checkpoint,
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
                    "turn_checkpoint=%s,model_turn=%s,sensitive_processed=sensitive_processed OR %s "
                    "WHERE id=%s AND conversation_id=%s",
                    (investigation_id if is_origin else None,
                     "handed_off" if is_origin else "succeeded", Jsonb(result_payload),
                     assistant_id, checkpoint, result.model_turn, sensitive_processed, turn_id, conversation_id),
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
                if checkpoint is not None:
                    conn.execute(
                        "UPDATE investigations SET turn_checkpoint=%s,model_turn=%s WHERE id=%s",
                        (checkpoint, result.model_turn, investigation_id),
                    )
                conn.execute(
                    "INSERT INTO investigation_turns("
                    "investigation_id,turn_id,conversation_id,result_type) "
                    "VALUES (%s,%s,%s,'failed')",
                    (investigation_id, turn_id, conversation_id),
                )
    return investigation_id
