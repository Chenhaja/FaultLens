"""作用域可靠接续与独立短期展示片段，不承载业务状态。"""
from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from fastapi import HTTPException
from psycopg_pool import ConnectionPool


def cursor(scope: dict[str, Any]) -> str:
    """编码绑定范围及代次的游标。

    Args:
        scope: 当前快照中的作用域行。

    Returns:
        不可跨范围使用的版本标识。
    """
    return f"v1.conversation.{scope['scope_id']}.{scope['generation']}.{scope['version']}"


def scope_snapshot(conn: Any, conversation_id: UUID) -> dict[str, Any]:
    """读取当前事务快照中的会话范围。

    Args:
        conn: 调用方事务连接。
        conversation_id: 会话标识。

    Returns:
        作用域版本及保留边界。

    Raises:
        HTTPException: 范围不存在。
    """
    row = conn.execute("SELECT * FROM change_scopes WHERE scope_kind='conversation' AND scope_id=%s", (conversation_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "会话不存在")
    return dict(row)


def read_batch(pool: ConnectionPool[Any], conversation_id: UUID, position: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """在短快照中验证游标并读取后续变化及当前尝试的临时片段。

    Args:
        pool: 当前进程连接池。
        conversation_id: 订阅会话。
        position: 最后成功应用的可靠游标。

    Returns:
        正式变化和独立临时片段。

    Raises:
        HTTPException: 游标格式错误、跨范围或已失效。
    """
    try:
        prefix, kind, scope_id, generation, number = position.split(".")
        if prefix != "v1" or kind != "conversation" or not number.isascii() or not number.isdecimal() or len(number) > 19:
            raise ValueError
        parsed_id, parsed_generation = UUID(scope_id), UUID(generation)
        version = int(number)
    except (ValueError, AttributeError):
        raise HTTPException(400, "游标格式无效") from None
    if parsed_id != conversation_id:
        raise HTTPException(409, "游标不属于当前范围")
    with pool.connection() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        scope = scope_snapshot(conn, conversation_id)
        if parsed_generation != scope["generation"] or version < scope["floor"]:
            raise HTTPException(410, "游标已失效，请重新加载历史")
        if version > scope["version"]:
            raise HTTPException(400, "游标超出当前范围版本")
        changes = conn.execute("SELECT change_id,kind,entity_id,version FROM durable_changes WHERE scope_kind='conversation' AND scope_id=%s AND version>%s ORDER BY version LIMIT 100", (conversation_id, version)).fetchall()
        for change in changes:
            change["cursor"] = cursor({**scope, "version": change["version"]})
        fragments = conn.execute("SELECT f.turn_id,f.attempt_id,f.sequence,f.text,f.phase FROM temporary_fragments f JOIN turns t ON t.id=f.turn_id AND t.attempt_id=f.attempt_id WHERE t.conversation_id=%s AND t.status='running' AND f.expires_at>clock_timestamp() ORDER BY f.turn_id,f.sequence", (conversation_id,)).fetchall()
        return changes, fragments


def event(name: str, data: dict[str, Any], position: str | None = None) -> str:
    """编码单个 SSE 事件，不为临时消息添加可靠身份。

    Args:
        name: 固定事件名称。
        data: 已允许公开的数据。
        position: 仅正式变化使用的可靠游标。

    Returns:
        UTF-8 SSE 文本。
    """
    identity = f"id: {position}\n" if position is not None else ""
    return f"event: {name}\n{identity}data: {json.dumps(data, default=str, ensure_ascii=False)}\n\n"


def save_fragment(pool: ConnectionPool[Any], turn_id: str, attempt_id: UUID, sequence: int, text: str, phase: str) -> None:
    """按安全 SSE 字节上限原子保存连续临时片段，不改变正式游标。

    Args:
        pool: Worker 连接池。
        turn_id: 当前会话处理。
        attempt_id: 当前生成尝试。
        sequence: 本次保存的起始编号，后续分片使用连续编号。
        text: 完整验证及脱敏后的文本，生成中为空。
        phase: 固定安全进展阶段。

    Returns:
        无返回值；全部分片在同一事务中保存。

    Raises:
        ValueError: 元数据或单字符已超出帧上限，无法安全运输。
    """
    offset = 0
    with pool.connection() as conn:
        while True:
            data = {"turn_id": turn_id, "attempt_id": attempt_id, "sequence": sequence, "text": "", "phase": phase}
            if len(event("fragment", data).encode("utf-8")) > 65536:
                raise ValueError("临时片段元数据超过安全帧上限")
            # 对实际 JSON 转义及 UTF-8 编码后的完整帧二分，不能按字符数估算。
            low, high = 0, len(text) - offset
            while low < high:
                middle = (low + high + 1) // 2
                data["text"] = text[offset:offset + middle]
                if len(event("fragment", data).encode("utf-8")) <= 65536:
                    low = middle
                else:
                    high = middle - 1
            if low == 0 and offset < len(text):
                raise ValueError("临时片段无法在安全帧内运输")
            conn.execute("INSERT INTO temporary_fragments(turn_id,attempt_id,sequence,text,phase) VALUES(%s,%s,%s,%s,%s)", (turn_id, attempt_id, sequence, text[offset:offset + low], phase))
            offset += low
            sequence += 1
            if offset == len(text):
                break


def cleanup_fragments(pool: ConnectionPool[Any]) -> int:
    """清理单批过期临时记录，不触碰正式变化。

    Args:
        pool: 当前 API 进程连接池。

    Returns:
        本批删除数量，最多五百条。

    Raises:
        psycopg.Error: 清理失败，交由生命周期记录错误。
    """
    with pool.connection() as conn:
        result = conn.execute("DELETE FROM temporary_fragments WHERE ctid IN (SELECT ctid FROM temporary_fragments WHERE expires_at<=clock_timestamp() ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)")
        return int(result.rowcount)
