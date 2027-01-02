"""普通会话短事务与历史查询。"""
from __future__ import annotations

import json
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from procrastinate.tasks import Task

from faultlens.investigation_view import canonical_turn_results
from faultlens.persistence.postgres.reference_reports import (
    CANONICAL_REPORT_JOIN, lock_report_reference_submission, selectable_reports,
)
from faultlens.persistence.postgres.turn_gate import request_turn_cancel
from faultlens.persistence.postgres.turn_supplements import accept_supplement
from faultlens.realtime import cursor, scope_snapshot


def create_conversation(pool: ConnectionPool[Any]) -> dict[str, Any]:
    """创建持久化会话。

    Args:
        pool: 当前进程连接池。

    Returns:
        会话标识和创建时间。
    """
    with pool.connection() as conn:
        row = conn.execute("INSERT INTO conversations(id) VALUES (%s) RETURNING id,created_at", (uuid4(),)).fetchone()
        return dict(row)


def read_context_message(pool: ConnectionPool[Any], conversation_id: UUID, message_id: UUID, offset: int = 0) -> dict[str, Any]:
    """Read a bounded original message within its owning conversation."""
    if type(offset) is not int or offset < 0:
        raise ValueError("invalid message offset")
    with pool.connection() as conn:
        row = conn.execute(
            "SELECT m.role,CASE WHEN retired.report_id IS NULL THEN m.content END AS content,retired.reason "
            "FROM messages m LEFT JOIN canonical_report_retirements retired "
            "ON retired.conversation_id=m.conversation_id AND retired.report_id=m.id "
            "WHERE m.id=%s AND m.conversation_id=%s AND NOT EXISTS ("
            "SELECT 1 FROM investigation_supplements s WHERE s.user_message_id=m.id "
            "AND s.turn_id IS NOT NULL AND s.status<>'included')",
            (message_id, conversation_id),
        ).fetchone()
    if row is None:
        return {"message_id": str(message_id), "status": "unavailable"}
    if row["reason"] is not None:
        return {"message_id": str(message_id), "status": "unavailable", "report_unavailable_reason": row["reason"]}
    content = row["content"]
    end = min(len(content), offset + 1024)
    return {"message_id": str(message_id), "source": row["role"], "content": content[offset:end],
            "offset": offset, "next_offset": end if end < len(content) else None,
            "complete": end >= len(content), "kind": "original_message"}


def list_conversations(pool: ConnectionPool[Any]) -> dict[str, Any]:
    """List persisted conversations in creation order."""
    with pool.connection() as conn:
        return {"conversations": conn.execute("SELECT id,created_at FROM conversations ORDER BY created_at,id").fetchall()}

def history(pool: ConnectionPool[Any], conversation_id: UUID) -> dict[str, Any]:
    """读取一致快照中的正式消息及安全处理状态。

    Args:
        pool: 当前进程连接池。
        conversation_id: 会话标识。

    Returns:
        不含原始模型响应或推理字段的历史。

    Raises:
        HTTPException: 会话不存在。
    """
    with pool.connection() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        scope = scope_snapshot(conn, conversation_id)
        messages = conn.execute("""
            SELECT m.id,m.role,m.seq,m.investigation_id,CASE retired.reason
                       WHEN 'expired' THEN '历史报告超过保留期限，正文不可回查。'
                       WHEN 'capacity' THEN '历史报告超过保留容量，正文不可回查。'
                       ELSE m.content END AS content
            FROM messages m LEFT JOIN canonical_report_retirements retired
              ON retired.conversation_id=m.conversation_id AND retired.report_id=m.id
            WHERE m.conversation_id=%s ORDER BY m.seq
        """, (conversation_id,)).fetchall()
        turns = conn.execute("SELECT t.id,t.status,t.user_message_id,t.assistant_message_id,t.error_code,t.error_message,t.attempt_id,t.attempt_number,t.submission_id,t.investigation_id,t.rationale,t.observation,t.next_step,t.user_visible,r.id AS report_id FROM turns t JOIN messages m ON m.id=t.user_message_id LEFT JOIN investigation_reports r ON r.investigation_id=t.investigation_id WHERE t.conversation_id=%s ORDER BY m.seq,t.attempt_number", (conversation_id,)).fetchall()
        supplements = conn.execute("""
            SELECT s.submission_id,s.user_message_id,s.investigation_id,s.fingerprint,
                   s.status,s.inclusion_model_round,s.status_reason,s.turn_id
            FROM investigation_supplements s JOIN messages m ON m.id=s.user_message_id
            WHERE s.conversation_id=%s ORDER BY m.seq
        """, (conversation_id,)).fetchall()
        for supplement in supplements:
            if supplement["turn_id"] is None:
                del supplement["turn_id"]  # Preserve the legacy history shape.
            else:
                del supplement["fingerprint"]  # Canonical idempotency data is not history.
            if supplement["status"] in {"pending", "in_flight"}:
                supplement["status"] = "pending_supplement"
        references = conn.execute(f"""
            SELECT r.message_id,r.investigation_id,i.status,
                   COALESCE(rep.id,retired.id,canonical.report_id) AS report_id,
                   COALESCE(rep.content,to_jsonb(canonical.report)) AS report,
                   COALESCE(retired.reason,canonical.unavailable_reason) AS report_unavailable_reason,
                   CASE WHEN canonical.report_id IS NULL THEN (
                       SELECT jsonb_agg(evidence ORDER BY evidence->>'id') FROM (
                           SELECT jsonb_build_object('id',e.id,'available',true,'unavailable_reason',NULL) AS evidence
                           FROM investigation_evidence e WHERE e.investigation_id=i.id
                           UNION ALL
                           SELECT jsonb_build_object('id',e.id,'available',false,'unavailable_reason',e.reason) AS evidence
                           FROM investigation_evidence_retired e WHERE e.investigation_id=i.id
                       ) snapshots
                   ) END AS evidence
            FROM message_investigation_references r JOIN investigations i ON i.id=r.investigation_id
            LEFT JOIN investigation_reports rep ON rep.investigation_id=i.id
            LEFT JOIN investigation_reports_retired retired ON retired.investigation_id=i.id
            {CANONICAL_REPORT_JOIN}
            WHERE r.conversation_id=%s ORDER BY r.message_id,r.investigation_id
        """, (conversation_id,)).fetchall()
        reference_map: dict[str, list[dict[str, Any]]] = {}
        for reference in references:
            reference_map.setdefault(str(reference["message_id"]), []).append({"investigation_id": str(reference["investigation_id"]), "status": reference["status"], "report_id": str(reference["report_id"]), "report": reference["report"], "report_unavailable_reason": reference["report_unavailable_reason"], "evidence": reference["evidence"] or []})
        for message in messages:
            message["references"] = reference_map.get(str(message["id"]), [])
        latest_user = next((message["id"] for message in reversed(messages) if message["role"] == "user"), None)
        latest_turn = turns[-1]["id"] if turns else None
        canonical_results = {result["id"]: result for result in canonical_turn_results(conn, conversation_id)}
        for turn in turns:
            turn["can_retry"] = turn["status"] == "failed" and turn["user_message_id"] == latest_user and turn["id"] == latest_turn
            if (result := canonical_results.get(turn["id"])) is not None:
                # The formal assistant body is already in messages. Keep one
                # canonical copy and expose the association for continuations.
                turn["investigation_id"] = result["investigation_id"]
                turn["result_type"] = result["result_type"]
                if result["retired_report_id"] is not None:
                    turn["report_id"] = result["retired_report_id"]
                    turn["report_unavailable_reason"] = result["report_unavailable_reason"]
        active_investigation = conn.execute("SELECT id,status,waiting_question FROM investigations WHERE id=(SELECT active_investigation_id FROM conversations WHERE id=%s)", (conversation_id,)).fetchone()
        # Only a live, exactly owned canonical window can accept a fresh input.
        # This is a snapshot hint; POST still checks admission under its own locks.
        availability = conn.execute("""
            SELECT win.turn_id FROM turn_supplement_windows win
            JOIN conversations c ON c.id=win.conversation_id AND c.active_investigation_id=win.investigation_id
            JOIN investigations i ON i.conversation_id=c.id AND i.id=win.investigation_id
            JOIN investigation_turns it ON it.conversation_id=c.id AND it.investigation_id=i.id
                                        AND it.turn_id=i.source_turn_id
            JOIN turns t ON t.conversation_id=c.id AND t.id=win.turn_id
                        AND t.attempt_id=win.attempt_id AND t.worker_run_id=win.worker_run_id
            JOIN worker_runs w ON w.id=t.worker_run_id
            WHERE c.id=%s AND i.status='running' AND i.job_id IS NULL AND t.status='running'
              AND w.exited_at IS NULL AND w.reconciled_at IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM investigation_supplements s
                  WHERE s.conversation_id=c.id AND s.turn_id=win.turn_id
                    AND s.status IN ('pending', 'in_flight')
              )
        """, (conversation_id,)).fetchone()
        return {"id": conversation_id, "messages": messages, "turns": turns, "supplements": supplements,
                "active_investigation": active_investigation, "can_submit_supplement": availability is not None,
                "supplement_turn_id": availability["turn_id"] if availability is not None else None,
                "cursor": cursor(scope)}


def eligible_reference_ids(conn: Any, reference_ids: list[UUID]) -> set[UUID]:
    """Return eligible legacy references for independent investigation submission."""
    if not reference_ids:
        return set()
    rows = conn.execute("SELECT i.id FROM investigations i JOIN investigation_reports r ON r.investigation_id=i.id WHERE i.id = ANY(%s) AND i.status IN ('completed_conclusive','completed_inconclusive')", (reference_ids,)).fetchall()
    return {row["id"] for row in rows}


def eligible_references(pool: ConnectionPool[Any]) -> dict[str, Any]:
    """列出仅有已交付报告的可引用调查。"""
    with pool.connection() as conn:
        return {"investigations": selectable_reports(conn)}


def _accepted(turn: Any) -> dict[str, Any]:
    """返回原始接收回执，不把当前执行状态冒充另一接收结果。"""
    return {"id": turn["id"], "status": "queued", "user_message_id": turn["user_message_id"]}


def _supplement_receipt(message_id: UUID, investigation_id: UUID, turn_id: UUID | None = None) -> dict[str, Any]:
    receipt = {"status": "pending_supplement", "user_message_id": message_id, "investigation_id": investigation_id}
    return {**receipt, "turn_id": turn_id} if turn_id is not None else receipt


def _retransmission(conn: Any, conversation_id: UUID, submission_id: UUID, fingerprint: str) -> dict[str, Any] | None:
    """在共同会话锁内先识别重传或身份冲突。"""
    previous = conn.execute("SELECT id,user_message_id,submission_fingerprint FROM turns WHERE conversation_id=%s AND submission_id=%s", (conversation_id, submission_id)).fetchone()
    if previous is None:
        # Sending and retrying share the submission identity namespace.
        if fingerprint.startswith("retry:") and conn.execute(
            "SELECT 1 FROM investigation_supplements WHERE conversation_id=%s AND submission_id=%s AND turn_id IS NOT NULL",
            (conversation_id, submission_id),
        ).fetchone():
            raise HTTPException(409, "提交身份已用于不同内容或操作")
        return None
    if previous["submission_fingerprint"] != fingerprint:
        raise HTTPException(409, "提交身份已用于不同内容或操作")
    return _accepted(previous)


def _check_gate(conn: Any, conversation_id: UUID) -> None:
    """发送与重试共用业务门禁，未来调查交接仍从此处检查。"""
    if conn.execute("SELECT id FROM turns WHERE conversation_id=%s AND status IN ('queued','running','cancelling')", (conversation_id,)).fetchone():
        raise HTTPException(409, "会话已有活动处理")


def cancel_turn(pool: ConnectionPool[Any], conversation_id: UUID, turn_id: UUID) -> dict[str, Any]:
    """Cancel exactly one current Turn without changing its Investigation.

    The conversation row serializes cancellation against admission.  A queued
    Turn can be terminal immediately; a running Turn first becomes
    ``cancelling`` so its worker can stop the local model call and fence any
    late commit with its attempt and worker identity.
    """
    with pool.connection() as conn:
        if conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone() is None:
            raise HTTPException(404, "会话不存在")
        row = conn.execute(
            "SELECT id,status,investigation_id,attempt_id,worker_run_id FROM turns "
            "WHERE id=%s AND conversation_id=%s FOR UPDATE", (turn_id, conversation_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "处理轮次不存在")
        return dict(request_turn_cancel(conn, conversation_id, row))


def cancel(pool: ConnectionPool[Any], conversation_id: UUID) -> dict[str, Any]:
    """在共同门禁内接受取消，排队处理直接停止，在途处理等待执行者确认。

    Args:
        pool: 当前进程连接池。
        conversation_id: 会话身份。

    Returns:
        当前处理身份与真实取消进度；无处理时返回空身份。

    Raises:
        HTTPException: 会话不存在。
        psycopg.Error: 事务写入失败。
    """
    with pool.connection() as conn:
        if conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone() is None:
            raise HTTPException(404, "会话不存在")
        turn = conn.execute(
            "SELECT t.id,t.status,t.investigation_id,t.attempt_id,t.worker_run_id FROM turns t "
            "JOIN messages m ON m.id=t.user_message_id WHERE t.conversation_id=%s "
            "ORDER BY m.seq DESC,t.attempt_number DESC LIMIT 1 FOR UPDATE OF t", (conversation_id,),
        ).fetchone()
        if turn is None:
            return {"id": None, "status": None}
        # A handed-off Turn is historical, not the Investigation's execution.
        turn = request_turn_cancel(conn, conversation_id, turn)
        return {key: turn[key] for key in ("id", "status", "investigation_id")}


def retry(pool: ConnectionPool[Any], task: Task[Any, Any, Any], conversation_id: UUID, turn_id: UUID, submission_id: UUID) -> dict[str, Any]:
    """为仍具资格的失败原消息原子登记新的处理尝试。

    Args:
        pool: 当前进程连接池。
        task: 原生会话任务。
        conversation_id: 会话身份。
        turn_id: 用户主动选择的失败尝试。
        submission_id: 本次重试操作的稳定提交身份。

    Returns:
        新尝试或网络重传的原接收回执。

    Raises:
        HTTPException: 会话不存在、门禁占用或原消息已失去资格。
        psycopg.Error: 写入或入队失败，整体回滚。
    """
    with pool.connection() as conn:
        if conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone() is None:
            raise HTTPException(404, "会话不存在")
        previous = _retransmission(conn, conversation_id, submission_id, "retry:" + str(turn_id))
        if previous is not None:
            return previous
        _check_gate(conn, conversation_id)
        original = conn.execute("SELECT t.user_message_id,t.attempt_number,t.sensitive_processed FROM turns t JOIN messages m ON m.id=t.user_message_id WHERE t.id=%s AND t.conversation_id=%s AND t.status='failed' AND NOT EXISTS (SELECT 1 FROM messages n WHERE n.conversation_id=t.conversation_id AND n.role='user' AND n.seq>m.seq) AND NOT EXISTS (SELECT 1 FROM turns n WHERE n.user_message_id=t.user_message_id AND n.attempt_number>t.attempt_number)", (turn_id, conversation_id)).fetchone()
        if original is None:
            raise HTTPException(409, "原消息不具备重试资格")
        new_id = uuid4()
        job_id = task.configure(connection=conn).defer(turn_id=str(new_id))
        conn.execute("INSERT INTO turns(id,conversation_id,user_message_id,job_id,status,sensitive_processed,submission_id,submission_fingerprint,retry_of,attempt_number) VALUES (%s,%s,%s,%s,'queued',%s,%s,%s,%s,%s)", (new_id, conversation_id, original["user_message_id"], job_id, original["sensitive_processed"], submission_id, "retry:" + str(turn_id), turn_id, original["attempt_number"] + 1))
        return _accepted({"id": new_id, "user_message_id": original["user_message_id"]})


def submit(pool: ConnectionPool[Any], task: Task[Any, Any, Any], conversation_id: UUID, content: str, submission_id: UUID, fingerprint: str, sensitive_processed: bool = False, reference_ids: list[UUID] | None = None, investigation_task: Task[Any, Any, Any] | None = None, investigation_id: UUID | None = None, question_id: str | None = None, *, supplement_turn_id: UUID | None = None) -> dict[str, Any]:
    """用同一连接原子保存用户输入、处理与队列任务。

    Args:
        pool: 当前进程连接池。
        task: 原生任务定义。
        conversation_id: 会话标识。
        content: 允许持久化的用户正文。
        submission_id: 同次发送的稳定身份。
        fingerprint: 原始正文摘要，用于识别脱敏前内容冲突。
        sensitive_processed: 正文是否经过敏感处理。

    Returns:
        已排队处理标识与输入消息标识。

    Raises:
        HTTPException: 会话不存在或已有活动处理。
        psycopg.Error: 入队或业务写入失败，事务整体回滚。
    """
    turn_id, message_id = uuid4(), uuid4()
    with pool.connection() as conn:
        with conn.transaction():
            row = conn.execute("SELECT next_seq,active_investigation_id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
            if row is None:
                raise HTTPException(404, "会话不存在")
            previous = _retransmission(conn, conversation_id, submission_id, fingerprint)
            if previous is not None:
                return previous
            receipt = conn.execute("SELECT user_message_id,investigation_id,fingerprint,turn_id FROM investigation_supplements WHERE conversation_id=%s AND submission_id=%s", (conversation_id, submission_id)).fetchone()
            if receipt is not None:
                if receipt["fingerprint"] != fingerprint:
                    raise HTTPException(409, "提交身份已用于不同内容或操作")
                return _supplement_receipt(receipt["user_message_id"], receipt["investigation_id"], receipt["turn_id"])
            active_id = row["active_investigation_id"]
            if active_id is not None and investigation_id is None and question_id is None and not reference_ids:
                supplement_turn = accept_supplement(
                    conn, conversation_id, active_id, message_id=message_id, submission_id=submission_id,
                    fingerprint=fingerprint, content=content, seq=row["next_seq"], expected_turn_id=supplement_turn_id,
                )
                if supplement_turn is not None:
                    return _supplement_receipt(message_id, active_id, supplement_turn)
            if supplement_turn_id is not None:
                raise HTTPException(409, "原轮次暂不可接纳此补充；输入未发送，草稿已保留。")
            # Do not take the canonical Investigation lock ahead of the Turn.
            # Its own input path above already fenced the exact running claim.
            selected = conn.execute(
                "SELECT i.id,i.status,i.waiting_question,i.model_context,i.job_id FROM investigations i "
                "WHERE i.id=(SELECT active_investigation_id FROM conversations WHERE id=%s) "
                "AND i.conversation_id=%s AND i.job_id IS NOT NULL FOR UPDATE", (conversation_id, conversation_id),
            ).fetchone()
            # The legacy execution may still accept supplements or answers
            # against its own Investigation job. Canonical has no such job.
            investigation = (
                selected if selected is not None and selected["job_id"] is not None
                and selected["status"] in {"running", "waiting_user"} else None
            )
            if investigation_id is not None and (investigation is None or investigation["id"] != investigation_id):
                raise HTTPException(409, "原调查已不可接纳此回答；输入未发送，请保留草稿")
            if question_id is not None and investigation_id is None:
                raise HTTPException(422, "回答必须关联原调查")
            if investigation is not None:
                if investigation["status"] == "cancelling":
                    raise HTTPException(409, "调查正在取消，输入未发送")
                if conn.execute("SELECT 1 FROM investigation_supplements WHERE investigation_id=%s AND status IN ('pending','in_flight') LIMIT 1", (investigation["id"],)).fetchone():
                    raise HTTPException(409, "上一条调查补充仍待纳入或明确处理")
                conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq,investigation_id) VALUES (%s,%s,'user',%s,%s,%s)", (message_id, conversation_id, content, row["next_seq"], investigation["id"]))
                conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
                conn.execute("INSERT INTO investigation_supplements(conversation_id,submission_id,fingerprint,user_message_id,investigation_id) VALUES (%s,%s,%s,%s,%s)", (conversation_id, submission_id, fingerprint, message_id, investigation["id"]))
                if investigation["status"] == "waiting_user":
                    question = investigation["waiting_question"]
                    if investigation_task is None or not isinstance(question, dict):
                        raise ValueError("等待问题缺少可靠续跑依据")
                    context = list(investigation["model_context"])
                    context.append({"role": "tool", "tool_call_id": question["tool_call_id"], "content": json.dumps({"status": "answered" if question_id is None or question_id == question["id"] else "supplement_received", "question_id": question["id"], "submitted_question_id": question_id}, ensure_ascii=False)})
                    resume_job = investigation_task.configure(connection=conn).defer(investigation_id=str(investigation["id"]))
                    conn.execute("UPDATE investigations SET model_context=%s,waiting_question=NULL,job_id=%s,status='queued' WHERE id=%s", (Jsonb(context), resume_job, investigation["id"]))
                return {"status": "pending_supplement", "user_message_id": message_id, "investigation_id": investigation["id"]}
            _check_gate(conn, conversation_id)
            refs = list(dict.fromkeys(reference_ids or []))
            if refs:
                # Before message/Turn writes take this conversation's change
                # scope lock, synchronize with canonical retirement fan-out.
                lock_report_reference_submission(conn)
                if {report["id"] for report in selectable_reports(conn, refs)} != set(refs):
                    raise HTTPException(422, "仅可引用已有正式报告的已完成调查")
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user',%s,%s)", (message_id, conversation_id, content, row["next_seq"]))
            conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
            for referenced_id in refs:
                conn.execute("INSERT INTO message_investigation_references(message_id,conversation_id,investigation_id) VALUES (%s,%s,%s)", (message_id, conversation_id, referenced_id))
            job_id = task.configure(connection=conn).defer(turn_id=str(turn_id))
            conn.execute("INSERT INTO turns(id,conversation_id,user_message_id,job_id,status,sensitive_processed,submission_id,submission_fingerprint) VALUES (%s,%s,%s,%s,'queued',%s,%s,%s)", (turn_id, conversation_id, message_id, job_id, sensitive_processed, submission_id, fingerprint))
    return {"id": turn_id, "status": "queued", "user_message_id": message_id}
