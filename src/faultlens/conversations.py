"""普通会话短事务与历史查询。"""
from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from psycopg_pool import ConnectionPool
from procrastinate.tasks import Task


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
        if not conn.execute("SELECT id FROM conversations WHERE id=%s", (conversation_id,)).fetchone():
            raise HTTPException(404, "会话不存在")
        messages = conn.execute("SELECT id,role,content,seq FROM messages WHERE conversation_id=%s ORDER BY seq", (conversation_id,)).fetchall()
        turns = conn.execute("SELECT id,status,user_message_id,assistant_message_id,error_code,error_message FROM turns WHERE conversation_id=%s ORDER BY created_at,id", (conversation_id,)).fetchall()
        return {"id": conversation_id, "messages": messages, "turns": turns}


def submit(pool: ConnectionPool[Any], task: Task[Any, Any, Any], conversation_id: UUID, content: str, sensitive_processed: bool = False) -> dict[str, Any]:
    """用同一连接原子保存用户输入、处理与队列任务。

    Args:
        pool: 当前进程连接池。
        task: 原生任务定义。
        conversation_id: 会话标识。
        content: 允许持久化的用户正文。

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
            if conn.execute("SELECT id FROM turns WHERE conversation_id=%s AND status IN ('queued','running')", (conversation_id,)).fetchone():
                raise HTTPException(409, "会话已有活动处理")
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user',%s,%s)", (message_id, conversation_id, content, row["next_seq"]))
            conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
            job_id = task.configure(connection=conn).defer(turn_id=str(turn_id))
            conn.execute("INSERT INTO turns(id,conversation_id,user_message_id,job_id,status,sensitive_processed) VALUES (%s,%s,%s,%s,'queued',%s)", (turn_id, conversation_id, message_id, job_id, sensitive_processed))
    return {"id": turn_id, "status": "queued", "user_message_id": message_id}
