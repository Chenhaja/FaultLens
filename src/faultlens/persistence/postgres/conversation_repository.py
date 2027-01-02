"""PostgreSQL conversation history and Turn result delivery."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from typing import Any, cast
from uuid import UUID, uuid4

from psycopg import Error as PostgresError
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout

from faultlens.context.turn_trajectory import TurnTrajectory
from faultlens.investigation_title import investigation_display_name
from faultlens.model import ModelFailure
from faultlens.persistence.contracts.conversation_repository import (
    ConversationHistory, ConversationSnapshot, RunningInvestigationContext, SavedTurn, SessionCursor,
    SessionLoad, TurnSaveError, TurnSegment,
)
from faultlens.persistence.contracts.session_projection import project_session_messages
from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim
from faultlens.persistence.postgres.reference_reports import CANONICAL_REPORT_JOIN
from faultlens.react_loop import AgentRunResult, AgentRunStatus


@dataclass(slots=True)
class PostgresConversationRepository:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    formal_results: bool = False

    async def load_session(self, after: SessionCursor | None) -> SessionLoad:
        loaded = await asyncio.to_thread(self._load_session, after, require_claim=True)
        if loaded is None:
            raise ModelFailure("context_cancelled")
        return loaded

    def _load_session(self, after: SessionCursor | None, *, require_claim: bool) -> SessionLoad | None:
        with self.pool.connection() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            row = conn.execute("""
                SELECT t.turn_seq,t.user_message_id,t.input_note,
                       c.next_seq-1 AS message_seq,c.session_snapshot,cs.model_history_revision,
                       m.content,m.seq AS user_seq
                FROM turns t JOIN conversations c ON c.id=t.conversation_id
                JOIN change_scopes cs ON cs.scope_kind='conversation' AND cs.scope_id=c.id
                JOIN messages m ON m.id=t.user_message_id AND m.conversation_id=c.id
                LEFT JOIN worker_runs w ON w.id=t.worker_run_id
                WHERE c.id=%s AND t.id=%s AND (NOT %s OR (
                    t.status='running' AND t.attempt_id=%s AND w.id=%s
                    AND w.exited_at IS NULL AND w.reconciled_at IS NULL
                ))
            """, (self.conversation_id, self.turn_id, require_claim, self.attempt_id, self.worker_run_id)).fetchone()
            if row is None:
                return None
            cursor = SessionCursor(row["turn_seq"], row["message_seq"], row["model_history_revision"])
            incremental = (
                after is not None and after.history_revision == cursor.history_revision
                and after.turn_seq < cursor.turn_seq and after.message_seq <= cursor.message_seq
            )
            turn_boundary = after.turn_seq if incremental and after else 0
            message_boundary = after.message_seq if incremental and after else 0
            segments = _load_segments(conn, self.conversation_id, turn_boundary, cursor.turn_seq, native=self.formal_results)
            if self.formal_results and incremental and any(segment.assistant is not None for segment in segments):
                # Another Worker delivered while this cache was idle. The hot
                # prefix may have been released under different compaction;
                # rebuild both the sources and decisions from this snapshot.
                incremental = False
                message_boundary = 0
                segments = _load_segments(conn, self.conversation_id, 0, cursor.turn_seq, native=True)
            legacy = _load_legacy_messages(conn, self.conversation_id, message_boundary)
            # Display selection is sampled with the admitted Turn, not written into
            # its model history. The compatibility reader still restores old context.
            running = _running_investigation(conn, self.conversation_id)
            context = self._load_turn_context(
                conn, summary_needed=not incremental or bool(segments),
                running=running if not require_claim else None,
            )
            current = TurnSegment(cursor.turn_seq, {
                "id": str(row["user_message_id"]), "role": "user", "content": row["content"], "seq": row["user_seq"],
            }, input_note=row["input_note"], turn_id=str(self.turn_id))
            snapshot = ConversationSnapshot(**row["session_snapshot"]) if row["session_snapshot"] is not None else None
        return SessionLoad(cursor, incremental, segments, legacy, current, context, snapshot,
                           selected_investigation_id=running["id"] if running is not None else None)

    async def freeze_snapshot(self, snapshot: ConversationSnapshot) -> ConversationSnapshot | None:
        return await asyncio.to_thread(self._freeze_snapshot, snapshot)

    def _freeze_snapshot(self, snapshot: ConversationSnapshot) -> ConversationSnapshot | None:
        with self.pool.connection() as conn:
            conversation = conn.execute(
                "SELECT session_snapshot,include_history_transcript FROM conversations WHERE id=%s FOR UPDATE",
                (self.conversation_id,),
            ).fetchone()
            if conversation is None or lock_live_turn_claim(
                conn, self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id,
            ) != "running":
                return None
            if conversation["session_snapshot"] is not None:
                return ConversationSnapshot(**conversation["session_snapshot"])
            snapshot = replace(snapshot, include_history_transcript=conversation["include_history_transcript"])
            conn.execute("UPDATE conversations SET session_snapshot=%s WHERE id=%s",
                         (Jsonb(asdict(snapshot)), self.conversation_id))
        return snapshot

    async def load(self) -> ConversationHistory:
        """Load the same model view without retaining a worker-local Session."""
        loaded = await asyncio.to_thread(self._load_session, None, require_claim=False)
        if loaded is None:
            # The historical read interface permits a non-matching Turn, but
            # must never project that Turn's references into this conversation.
            return ConversationHistory([], None, [])
        return replace(loaded.context, messages=project_session_messages(
            loaded.segments, loaded.legacy_messages, loaded.current,
            include_history_transcript=bool(loaded.snapshot and loaded.snapshot.include_history_transcript),
            native=self.formal_results,
        ))

    def _load_turn_context(
        self, conn: Any, *, summary_needed: bool, running: dict[str, Any] | None,
    ) -> ConversationHistory:
        evidence = conn.execute(
            "SELECT e.id AS evidence_id,e.source,e.completeness,e.observed_at "
            "FROM investigation_turns it JOIN turn_evidence e "
            "ON e.conversation_id=it.conversation_id AND e.turn_id=it.turn_id "
            "WHERE it.conversation_id=%s AND it.investigation_id=%s "
            "ORDER BY e.observed_at DESC NULLS LAST,e.id LIMIT 20",
            (self.conversation_id, running["id"]),
        ).fetchall() if running is not None else []
        # Compacted prose is indivisible: don't reinstate a summary of a retired report.
        summary = conn.execute("""
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM canonical_report_retirements retired WHERE retired.conversation_id=c.id
                AND ((c.context_summary->'source_message_ids') ? retired.report_id::text
                     OR c.context_summary->>'retired_through_message_id'=retired.report_id::text)
            ) THEN NULL ELSE c.context_summary END AS context_summary
            FROM conversations c WHERE c.id=%s
        """, (self.conversation_id,)).fetchone() if summary_needed else None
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
            [], summary["context_summary"] if summary else None,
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
        selected_investigation_id: UUID | None = None, trajectory: TurnTrajectory | None = None,
    ) -> SavedTurn | None:
        rejected = False

        def mark_rejected() -> None:
            nonlocal rejected
            rejected = True

        try:
            saved = await asyncio.to_thread(
                _deliver_turn, self.pool, self.conversation_id, self.turn_id, messages, result,
                owner=(self.attempt_id, self.worker_run_id), summary=summary,
                sensitive_processed=sensitive_processed, selected_investigation_id=selected_investigation_id,
                save_execution_context=False, mark_rejected=mark_rejected, trajectory=trajectory,
                formal_results=self.formal_results,
            )
        except (PostgresError, PoolTimeout) as exc:
            raise TurnSaveError(rejected=rejected) from exc
        return saved[1] if saved else None


def _message(row: Any) -> dict[str, Any]:
    return {"id": str(row["id"]), "role": row["role"], "content": row["content"]}


def _load_segments(conn: Any, conversation_id: UUID, after: int, before: int, *, native: bool) -> list[TurnSegment]:
    if before == after + 1:
        return []
    # Stale Investigation delivery explicitly rejected the provisional result.
    # Ordinary admitted failures (including 503) retain the original input.
    eligible = "(t.status IN ('succeeded','handed_off') OR (t.status='failed' " \
               "AND t.error_code IS DISTINCT FROM 'execution_interrupted'" + (
                   " AND t.error_code IS DISTINCT FROM 'investigation_context_stale'" if native else ""
               ) + "))"
    rows = conn.execute(f"""
        SELECT t.turn_seq,um.id AS user_id,um.seq AS user_seq,um.content AS user_content,t.id AS turn_id,
               t.input_note,CASE WHEN retired.report_id IS NULL THEN t.tool_trajectory END AS tool_trajectory,
               {eligible} AS include_user,
               CASE WHEN retired.report_id IS NULL THEN am.id END AS assistant_id,
               am.content AS assistant_content,am.seq AS assistant_seq
        FROM turns t
        JOIN messages um ON um.conversation_id=t.conversation_id AND um.id=t.user_message_id
        LEFT JOIN messages am ON am.conversation_id=t.conversation_id AND am.id=t.assistant_message_id
        LEFT JOIN canonical_report_retirements retired ON retired.conversation_id=t.conversation_id
            AND retired.report_id=t.assistant_message_id
        WHERE t.conversation_id=%s AND t.turn_seq>%s AND t.turn_seq<%s
          AND ({eligible} OR t.input_note IS NOT NULL)
        ORDER BY t.turn_seq
    """, (conversation_id, after, before)).fetchall()
    return [TurnSegment(
        row["turn_seq"],
        {"id": str(row["user_id"]), "role": "user", "content": row["user_content"], "seq": row["user_seq"]},
        {"id": str(row["assistant_id"]), "role": "assistant", "content": row["assistant_content"], "seq": row["assistant_seq"]}
        if row["assistant_id"] is not None else None,
        input_note=row["input_note"], include_user=row["include_user"], trajectory=row["tool_trajectory"] or [],
        turn_id=str(row["turn_id"]),
    ) for row in rows]


def _load_legacy_messages(conn: Any, conversation_id: UUID, after: int) -> list[dict[str, Any]]:
    rows = conn.execute("""
        SELECT m.id,m.role,m.content,m.seq FROM messages m
        WHERE m.conversation_id=%s AND m.seq>%s
          AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.user_message_id=m.id OR t.assistant_message_id=m.id)
          AND NOT EXISTS (SELECT 1 FROM investigation_supplements s WHERE s.user_message_id=m.id
                          AND s.turn_id IS NOT NULL AND s.status<>'included')
          AND NOT EXISTS (SELECT 1 FROM canonical_report_retirements r
                          WHERE r.conversation_id=m.conversation_id AND r.report_id=m.id)
        ORDER BY m.seq
    """, (conversation_id, after)).fetchall()
    return [{**_message(row), "seq": row["seq"]} for row in rows]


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
    """Historical delivery interface exposes the linked Investigation, if any."""
    saved = _deliver_turn(pool, conversation_id, turn_id, messages, result, owner=owner, summary=summary,
                          sensitive_processed=sensitive_processed, selected_investigation_id=selected_investigation_id,
                          save_execution_context=save_execution_context)
    return saved[0] if saved else None


_FORMAL_RESULT_KINDS = {
    AgentRunStatus.NONE: "answer",
    AgentRunStatus.REPORT: "report",
    AgentRunStatus.HANDOFF: "handoff",
    AgentRunStatus.FAILED: "error",
}


def _delivery_response(
    result: AgentRunResult, content: str, *, formal_results: bool,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Keep receipt and audit metadata, not another copy of report/question prose."""
    model_response = result.model_response if result.status is not AgentRunStatus.FAILED else None
    payload: dict[str, Any] = dict(model_response) if model_response else {
        "status": result.status.value,
        "report": content or None,
        "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content or None}}],
    }
    metadata = result.delivery_metadata
    receipt = result.question_receipt
    if formal_results and result.status in {AgentRunStatus.REPORT, AgentRunStatus.HANDOFF}:
        # Model responses have a validated single assistant choice. Keep safe
        # non-prose fields (e.g. usage), without mutating the hot result.
        payload.pop("report", None)
        payload["choices"] = [
            {**choice, "message": {key: value for key, value in cast(dict[str, Any], choice["message"]).items() if key != "content"}}
            for choice in cast(list[dict[str, Any]], payload["choices"])
        ]
        if receipt is not None:
            receipt = {key: value for key, value in receipt.items() if key != "question"}
        metadata.pop("report", None)
        metadata["question_receipt"] = receipt
    if receipt is not None:
        payload["question_receipt"] = receipt
    return payload, metadata


def _deliver_turn(
    pool: ConnectionPool[Any], conversation_id: UUID, turn_id: UUID,
    messages: list[dict[str, Any]], result: AgentRunResult, *,
    owner: tuple[UUID, UUID] | None = None, summary: dict[str, Any] | None = None,
    sensitive_processed: bool = False, selected_investigation_id: UUID | None = None,
    save_execution_context: bool = True,
    mark_rejected: Callable[[], None] | None = None, trajectory: TurnTrajectory | None = None,
    formal_results: bool = False,
) -> tuple[UUID | None, SavedTurn] | None:
    """Atomically persist one Turn and any Investigation materialization.

    ``selected_investigation_id`` is the snapshot chosen before model work.
    A result cannot inherit a different Investigation at delivery time.
    Formal membership lives in ``investigation_turns``; the legacy origin
    representation still serves historical delivery callers.
    """
    investigation_id: UUID | None = None
    content = result.assistant_content if result.assistant_content.strip() else ""
    if result.status is AgentRunStatus.FAILED:
        content = ""
    # Terminal status and result kind are independent. Old rows retain their
    # historical membership records and full compatibility response.
    result_type = _FORMAL_RESULT_KINDS[result.status] if formal_results else None
    result_payload, delivery_metadata = _delivery_response(result, content, formal_results=formal_results)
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
            def reject_delivery() -> None:
                if mark_rejected is not None:
                    mark_rejected()

            if owner is not None:
                if (turn["attempt_id"], turn["worker_run_id"]) != owner:
                    reject_delivery()
                    return None
                live_worker = conn.execute(
                    "SELECT id FROM worker_runs WHERE id=%s AND exited_at IS NULL "
                    "AND reconciled_at IS NULL FOR SHARE", (owner[1],),
                ).fetchone()
                if live_worker is None:
                    reject_delivery()
                    return None
            elif turn["attempt_id"] is not None or turn["worker_run_id"] is not None:
                # Unclaimed delivery (the stand-alone seam) cannot bypass a claim.
                reject_delivery()
                return None
            # Decide rejection under the transaction's fence, before any audit
            # work that could fail (including the transaction's COMMIT).
            if turn["status"] in {"cancelled", "cancelling"}:
                reject_delivery()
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
                reject_delivery()
                return None
            is_investigation_result = result.status in {AgentRunStatus.REPORT, AgentRunStatus.HANDOFF}
            active = None
            if result.status is not AgentRunStatus.NONE:
                current = conn.execute(
                    "SELECT i.id,i.status,i.job_id,i.source_turn_id,EXISTS (SELECT 1 FROM investigation_turns origin "
                    "WHERE (origin.conversation_id,origin.investigation_id,origin.turn_id)="
                    "(i.conversation_id,i.id,i.source_turn_id)) AS canonical "
                    "FROM investigations i WHERE i.conversation_id=%s "
                    "AND i.status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE OF i",
                    (conversation_id,),
                ).fetchone()
                if (current is not None and current["id"] == conversation["active_investigation_id"]
                        == selected_investigation_id and current["status"] == "running"
                        and current["job_id"] is None and (current["canonical"] or not formal_results)):
                    active = current
                # The conversation and Turn are locked. Never rebind a stale
                # result or replace an Investigation opened after selection.
                if is_investigation_result and active is None and (
                    selected_investigation_id is not None or current is not None
                ):
                    reject_delivery()
                    late = {"faultlens_delivery": {
                        "status": result.status.value, "late": True, "model_turn": result.model_turn,
                    }}
                    conn.execute(
                        "UPDATE turns SET status='failed',response=%s,error_code='investigation_context_stale',"
                        "error_message=%s,model_turn=%s WHERE id=%s AND conversation_id=%s",
                        (Jsonb(late), "调查上下文已更新，未交付本轮调查结果", result.model_turn, turn_id, conversation_id),
                    )
                    return None

            assistant_body = result.failure_notice or content
            if summary is not None and (result.status is not AgentRunStatus.FAILED
                                        or (formal_results and result.failure_notice)):
                conn.execute(
                    "UPDATE conversations SET context_summary=%s WHERE id=%s",
                    (Jsonb(summary), conversation_id),
                )

            assistant_id: UUID | None = None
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
                    "UPDATE turns SET status='succeeded',response=%s,assistant_message_id=%s,result_type=%s,"
                    "turn_checkpoint=%s,model_turn=%s,sensitive_processed=sensitive_processed OR %s "
                    "WHERE id=%s AND conversation_id=%s",
                    (Jsonb(result_payload), assistant_id, result_type, checkpoint,
                     result.model_turn, sensitive_processed, turn_id, conversation_id),
                )

            elif result.status is AgentRunStatus.FAILED:
                error_message = result.failure_message or (
                    f"处理失败，未保存助手回答（{result.error_code}）"
                    if owner is not None else "Turn failed"
                )
                conn.execute(
                    "UPDATE turns SET status='failed',response=%s,assistant_message_id=%s,"
                    "error_code=%s,error_message=%s,result_type=%s,"
                    "turn_checkpoint=COALESCE(%s,turn_checkpoint),"
                    "model_turn=CASE WHEN %s THEN model_turn ELSE %s END "
                    "WHERE id=%s AND conversation_id=%s "
                    "AND status IN ('queued','running','handed_off')",
                    (Jsonb(result_payload), assistant_id, result.error_code, error_message, result_type,
                     checkpoint if not result.preserve_checkpoint else None, result.preserve_checkpoint, result.model_turn,
                     turn_id, conversation_id),
                )

            if is_investigation_result:
                if active is not None:
                    investigation_id = active["id"]
                    investigation_status = (
                        "completed" if result.status is AgentRunStatus.REPORT else "running"
                    )
                    if formal_results:
                        if result.status is AgentRunStatus.REPORT:
                            conn.execute("UPDATE investigations SET status=%s WHERE id=%s",
                                         (investigation_status, investigation_id))
                    else:
                        conn.execute(
                            "UPDATE investigations SET status=%s,model_context=COALESCE(%s,model_context),"
                            "turn_checkpoint=COALESCE(%s,turn_checkpoint),model_turn=%s WHERE id=%s",
                            (investigation_status, checkpoint, checkpoint, result.model_turn, investigation_id),
                        )
                else:
                    title = None
                    if not formal_results:
                        user = conn.execute(
                            "SELECT content FROM messages WHERE id=%s AND conversation_id=%s",
                            (turn["user_message_id"], conversation_id),
                        ).fetchone()
                        title = investigation_display_name(content or None, user["content"] if user else "Investigation")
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
                         title, checkpoint, 0 if formal_results else result.model_turn),
                    )
                    conn.execute(
                        "UPDATE conversations SET active_investigation_id=%s WHERE id=%s",
                        (investigation_id, conversation_id),
                    )

                # Only the source Turn can use the legacy ownership pointer.
                # Continuations keep their own messages and link at delivery.
                is_origin = active is None or active["source_turn_id"] == turn_id
                # Keep the public historical handed_off status for the origin,
                # but do not duplicate an owning relation in production fields.
                if is_origin and not formal_results:
                    conn.execute(
                        "UPDATE messages SET investigation_id=%s "
                        "WHERE conversation_id=%s AND id IN (%s,%s)",
                        (investigation_id, conversation_id, turn["user_message_id"], assistant_id),
                    )
                conn.execute(
                    "UPDATE turns SET investigation_id=%s,status=%s,"
                    "response=%s,assistant_message_id=%s,result_type=%s,error_code=NULL,error_message=NULL,"
                    "turn_checkpoint=%s,model_turn=%s,sensitive_processed=sensitive_processed OR %s "
                    "WHERE id=%s AND conversation_id=%s",
                    (investigation_id if is_origin and not formal_results else None,
                     "succeeded" if formal_results else ("handed_off" if is_origin else "succeeded"), Jsonb(result_payload),
                     assistant_id, result_type, checkpoint, result.model_turn, sensitive_processed, turn_id, conversation_id),
                )
                conn.execute(
                    "INSERT INTO investigation_turns("
                    "investigation_id,turn_id,conversation_id,result_type) "
                    "VALUES (%s,%s,%s,%s)",
                    (investigation_id, turn_id, conversation_id, None if formal_results else result.status.value),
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
                    "VALUES (%s,%s,%s,%s)",
                    (investigation_id, turn_id, conversation_id, None if formal_results else 'failed'),
                )
            if trajectory is not None:
                conn.execute("UPDATE turns SET tool_trajectory=%s WHERE conversation_id=%s AND id=%s",
                             (Jsonb(trajectory), conversation_id, turn_id))
            saved = SavedTurn(
                conversation["next_seq"] - int(assistant_id is None),
                {"id": str(assistant_id), "role": "assistant", "content": assistant_body} if assistant_id else None,
            )
    return investigation_id, saved
