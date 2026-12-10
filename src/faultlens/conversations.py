"""普通会话短事务与历史查询。"""
from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from psycopg_pool import ConnectionPool
from procrastinate.tasks import Task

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


def list_conversations(pool: ConnectionPool[Any]) -> dict[str, Any]:
    """按创建顺序列出普通会话。

    Args:
        pool: 当前进程连接池。

    Returns:
        会话列表。
    """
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
        messages = conn.execute("SELECT id,role,content,seq,investigation_id FROM messages WHERE conversation_id=%s ORDER BY seq", (conversation_id,)).fetchall()
        turns = conn.execute("SELECT t.id,t.status,t.user_message_id,t.assistant_message_id,t.error_code,t.error_message,t.attempt_id,t.attempt_number,t.submission_id,t.investigation_id,r.id AS report_id FROM turns t JOIN messages m ON m.id=t.user_message_id LEFT JOIN investigation_reports r ON r.investigation_id=t.investigation_id WHERE t.conversation_id=%s ORDER BY m.seq,t.attempt_number", (conversation_id,)).fetchall()
        supplements = conn.execute("SELECT s.submission_id,s.user_message_id,s.investigation_id,s.fingerprint,i.status AS investigation_status FROM investigation_supplements s JOIN investigations i ON i.id=s.investigation_id WHERE s.conversation_id=%s ORDER BY s.created_at,s.submission_id", (conversation_id,)).fetchall()
        for supplement in supplements:
            # This product slice accepts a supplement only with a durable report;
            # no intermediate assistant/tool response is currently persisted.
            supplement["status"] = "included" if supplement["investigation_status"] in {"completed_conclusive", "completed_inconclusive"} else "pending_supplement"
            del supplement["investigation_status"]
        references = conn.execute("SELECT r.message_id,r.investigation_id,i.status,rep.id AS report_id,rep.content AS report FROM message_investigation_references r JOIN investigations i ON i.id=r.investigation_id JOIN investigation_reports rep ON rep.investigation_id=i.id WHERE r.conversation_id=%s ORDER BY r.message_id,r.investigation_id", (conversation_id,)).fetchall()
        reference_map: dict[str, list[dict[str, Any]]] = {}
        for reference in references:
            reference_map.setdefault(str(reference["message_id"]), []).append({"investigation_id": str(reference["investigation_id"]), "status": reference["status"], "report_id": str(reference["report_id"]), "report": reference["report"]})
        for message in messages:
            message["references"] = reference_map.get(str(message["id"]), [])
        latest_user = next((message["id"] for message in reversed(messages) if message["role"] == "user"), None)
        latest_turn = turns[-1]["id"] if turns else None
        for turn in turns:
            turn["can_retry"] = turn["status"] == "failed" and turn["user_message_id"] == latest_user and turn["id"] == latest_turn
        return {"id": conversation_id, "messages": messages, "turns": turns, "supplements": supplements, "cursor": cursor(scope)}


def eligible_reference_ids(conn: Any, reference_ids: list[UUID]) -> set[UUID]:
    """Return requested references that satisfy the selector's report/status policy."""
    if not reference_ids:
        return set()
    rows = conn.execute("SELECT i.id FROM investigations i JOIN investigation_reports r ON r.investigation_id=i.id WHERE i.id = ANY(%s) AND i.status IN ('completed_conclusive','completed_inconclusive')", (reference_ids,)).fetchall()
    return {row["id"] for row in rows}


def eligible_references(pool: ConnectionPool[Any]) -> dict[str, Any]:
    """列出仅有已交付报告的可引用调查。"""
    with pool.connection() as conn:
        rows = conn.execute("SELECT i.id,i.status,r.id AS report_id,r.content AS report FROM investigations i JOIN investigation_reports r ON r.investigation_id=i.id WHERE i.status IN ('completed_conclusive','completed_inconclusive') ORDER BY r.created_at DESC,i.id").fetchall()
        return {"investigations": rows}


def _accepted(turn: Any) -> dict[str, Any]:
    """返回原始接收回执，不把当前执行状态冒充另一接收结果。"""
    return {"id": turn["id"], "status": "queued", "user_message_id": turn["user_message_id"]}


def _retransmission(conn: Any, conversation_id: UUID, submission_id: UUID, fingerprint: str) -> dict[str, Any] | None:
    """在共同会话锁内先识别重传或身份冲突。"""
    previous = conn.execute("SELECT id,user_message_id,submission_fingerprint FROM turns WHERE conversation_id=%s AND submission_id=%s", (conversation_id, submission_id)).fetchone()
    if previous is None:
        return None
    if previous["submission_fingerprint"] != fingerprint:
        raise HTTPException(409, "提交身份已用于不同内容或操作")
    return _accepted(previous)


def _check_gate(conn: Any, conversation_id: UUID) -> None:
    """发送与重试共用业务门禁，未来调查交接仍从此处检查。"""
    if conn.execute("SELECT id FROM turns WHERE conversation_id=%s AND status IN ('queued','running','cancelling')", (conversation_id,)).fetchone():
        raise HTTPException(409, "会话已有活动处理")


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
        turn = conn.execute("SELECT t.id,t.status FROM turns t JOIN messages m ON m.id=t.user_message_id WHERE t.conversation_id=%s ORDER BY m.seq DESC,t.attempt_number DESC LIMIT 1 FOR UPDATE OF t", (conversation_id,)).fetchone()
        if turn is None:
            return {"id": None, "status": None}
        if turn["status"] in {"queued", "running"}:
            status = "cancelled" if turn["status"] == "queued" else "cancelling"
            conn.execute("UPDATE turns SET status=%s WHERE id=%s", (status, turn["id"]))
            turn["status"] = status
        return dict(turn)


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


def submit(pool: ConnectionPool[Any], task: Task[Any, Any, Any], conversation_id: UUID, content: str, submission_id: UUID, fingerprint: str, sensitive_processed: bool = False, reference_ids: list[UUID] | None = None) -> dict[str, Any]:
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
            row = conn.execute("SELECT next_seq FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
            if row is None:
                raise HTTPException(404, "会话不存在")
            previous = _retransmission(conn, conversation_id, submission_id, fingerprint)
            if previous is not None:
                return previous
            receipt = conn.execute("SELECT user_message_id,investigation_id,fingerprint FROM investigation_supplements WHERE conversation_id=%s AND submission_id=%s", (conversation_id, submission_id)).fetchone()
            if receipt is not None:
                if receipt["fingerprint"] != fingerprint:
                    raise HTTPException(409, "提交身份已用于不同内容或操作")
                return {"status": "pending_supplement", "user_message_id": receipt["user_message_id"], "investigation_id": receipt["investigation_id"]}
            investigation = conn.execute("SELECT id FROM investigations WHERE conversation_id=%s AND status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE", (conversation_id,)).fetchone()
            if investigation is not None:
                conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq,investigation_id) VALUES (%s,%s,'user',%s,%s,%s)", (message_id, conversation_id, content, row["next_seq"], investigation["id"]))
                conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
                conn.execute("INSERT INTO investigation_supplements(conversation_id,submission_id,fingerprint,user_message_id,investigation_id) VALUES (%s,%s,%s,%s,%s)", (conversation_id, submission_id, fingerprint, message_id, investigation["id"]))
                return {"status": "pending_supplement", "user_message_id": message_id, "investigation_id": investigation["id"]}
            _check_gate(conn, conversation_id)
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user',%s,%s)", (message_id, conversation_id, content, row["next_seq"]))
            conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
            for investigation_id in dict.fromkeys(reference_ids or []):
                eligible = conn.execute("SELECT i.id FROM investigations i JOIN investigation_reports r ON r.investigation_id=i.id WHERE i.id=%s AND i.status IN ('completed_conclusive','completed_inconclusive')", (investigation_id,)).fetchone()
                if eligible is None:
                    raise HTTPException(422, "仅可引用已有正式报告的已完成调查")
                conn.execute("INSERT INTO message_investigation_references(message_id,conversation_id,investigation_id) VALUES (%s,%s,%s)", (message_id, conversation_id, investigation_id))
            job_id = task.configure(connection=conn).defer(turn_id=str(turn_id))
            conn.execute("INSERT INTO turns(id,conversation_id,user_message_id,job_id,status,sensitive_processed,submission_id,submission_fingerprint) VALUES (%s,%s,%s,%s,'queued',%s,%s,%s)", (turn_id, conversation_id, message_id, job_id, sensitive_processed, submission_id, fingerprint))
    return {"id": turn_id, "status": "queued", "user_message_id": message_id}
