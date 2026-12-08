"""调查创建、状态转换和正式报告的唯一业务入口。"""
from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from procrastinate.tasks import Task


CREATE_INVESTIGATION_TOOL = {
    "type": "function",
    "function": {
        "name": "create_investigation",
        "description": "在需要现场取证时可靠发起调查。",
        "parameters": {
            "type": "object",
            "properties": {
                "question": {"type": "string", "description": "用户要调查的问题"},
                "scope": {"type": "string", "description": "当前已知的目标范围；未知时明确说明"},
            },
            "required": ["question", "scope"],
            "additionalProperties": False,
        },
    },
}

SUBMIT_REPORT_TOOL = {
    "type": "function",
    "function": {
        "name": "submit_report",
        "description": "提交一份包含结论、不确定性、依据、缺口和建议风险的完整调查报告。",
        "parameters": {
            "type": "object",
            "properties": {
                "coverage": {"type": "string"},
                "certainty": {"type": "string", "enum": ["conclusive", "inconclusive"]},
                "conclusion": {"type": "string"},
                "evidence": {"type": "array", "items": {"type": "string"}},
                "alternatives": {"type": "array", "items": {"type": "string"}},
                "gaps": {"type": "array", "items": {"type": "string"}},
                "recommendations": {"type": "array", "items": {"type": "string"}},
                "risks": {"type": "array", "items": {"type": "string"}},
                "recovery_status": {"type": "string"},
            },
            "required": ["coverage", "certainty", "conclusion", "evidence", "alternatives", "gaps", "recommendations", "risks", "recovery_status"],
            "additionalProperties": False,
        },
    },
}

REPORT_INSTRUCTIONS = "你是调查 Agent。只根据提供的内容撰写完整报告；没有观测证据时明确说明不确定，不得编造材料。当前没有已验证的现场观测材料，evidence 必须为空列表。通过 submit_report 提交报告。"


def _fingerprint(value: dict[str, Any]) -> str:
    """计算调查工具请求的稳定内容摘要。"""
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_report(report: Any, material_ids: set[str]) -> dict[str, Any]:
    """机械验证 Agent 报告的必需内容及材料归属。

    Args:
        report: Agent 通过 submit_report 工具生成的报告。
        material_ids: 当前调查实际提供且可访问的材料标识。

    Returns:
        可作为正式成果保存的同一份 Agent 报告。

    Raises:
        ValueError: 报告结构不完整或引用不属于本调查。
    """
    fields = {"coverage", "certainty", "conclusion", "evidence", "alternatives", "gaps", "recommendations", "risks", "recovery_status"}
    if not isinstance(report, dict) or set(report) != fields:
        raise ValueError("报告结构不完整")
    for name in ("coverage", "conclusion", "recovery_status"):
        if not isinstance(report[name], str) or not report[name].strip():
            raise ValueError("报告必需章节缺失")
    if not isinstance(report["certainty"], str) or report["certainty"] not in {"conclusive", "inconclusive"}:
        raise ValueError("报告确定程度无效")
    if report["certainty"] == "conclusive" and not report["evidence"]:
        raise ValueError("有结论的报告必须引用实际材料")
    for name in ("evidence", "alternatives", "gaps", "recommendations", "risks"):
        values = report[name]
        if not isinstance(values, list) or (name != "evidence" and not values) or any(not isinstance(value, str) or not value.strip() for value in values):
            raise ValueError("报告列表章节无效")
    if any(reference not in material_ids for reference in report["evidence"]):
        raise ValueError("报告引用不属于当前调查")
    return report


def handoff(
    pool: ConnectionPool[Any],
    task: Task[Any, Any, Any],
    conversation_id: UUID,
    turn_id: UUID,
    attempt_id: UUID,
    worker_run_id: UUID,
    call_id: str,
    question: str,
    scope: str,
    context: list[dict[str, Any]],
    sensitive_processed: bool,
) -> dict[str, Any]:
    """原子创建并排队调查，同时结束发起会话处理的模型 job。

    Args:
        pool: 当前进程 PostgreSQL 连接池。
        task: 原生独立调查任务。
        conversation_id: 发起会话标识。
        turn_id: 当前普通会话处理标识。
        attempt_id: 当前 Worker 领取身份。
        worker_run_id: 当前 Worker 进程身份。
        call_id: Agent 工具调用稳定身份。
        question: Agent 从用户输入中提取的问题。
        scope: Agent 对当前范围的说明。
        context: 脱敏后、含原始工具调用的模型上下文。
        sensitive_processed: 上下文是否经过敏感处理。

    Returns:
        已持久化调查的幂等回执。

    Raises:
        HTTPException: 来源不存在、取消已获胜或调查门禁占用。
        ValueError: 工具参数不受支持。
        psycopg.Error: 写入或入队失败，整个事务回滚。
    """
    if not call_id or not question.strip() or not scope.strip():
        raise ValueError("调查工具参数无效")
    fingerprint = _fingerprint({"question": question, "scope": scope, "call_id": call_id})
    with pool.connection() as conn:
        with conn.transaction():
            source = conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation_id,)).fetchone()
            if source is None:
                raise HTTPException(404, "会话不存在")
            turn = conn.execute("SELECT t.user_message_id,t.status,t.investigation_id FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id WHERE t.id=%s AND t.conversation_id=%s AND t.attempt_id=%s AND t.worker_run_id=%s AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t", (turn_id, conversation_id, attempt_id, worker_run_id)).fetchone()
            if turn is None:
                raise ValueError("调查来源处理不存在")
            if turn["investigation_id"] is not None:
                previous = conn.execute("SELECT id,request_fingerprint,status FROM investigations WHERE id=%s", (turn["investigation_id"],)).fetchone()
                if previous is None or previous["request_fingerprint"] != fingerprint:
                    raise HTTPException(409, "调查工具身份与既有交接不一致")
                return {"investigation_id": previous["id"], "status": previous["status"]}
            if turn["status"] != "running":
                raise HTTPException(409, "会话处理已取消或不再允许调查交接")
            if conn.execute("SELECT id FROM investigations WHERE conversation_id=%s AND status IN ('queued','running','waiting_user','recovering','cancelling')", (conversation_id,)).fetchone():
                raise HTTPException(409, "会话已有未结束调查")
            investigation_id = uuid4()
            job_id = task.configure(connection=conn).defer(investigation_id=str(investigation_id))
            tool_result = {"role": "tool", "tool_call_id": call_id, "content": json.dumps({"investigation_id": str(investigation_id), "status": "queued"}, ensure_ascii=False)}
            complete_context = [*context, tool_result]
            conn.execute(
                "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,request_id,request_fingerprint,job_id,status,model_context) VALUES (%s,%s,%s,%s,%s,%s,%s,'queued',%s)",
                (investigation_id, conversation_id, turn["user_message_id"], turn_id, uuid4(), fingerprint, job_id, Jsonb(complete_context)),
            )
            handed_off = conn.execute(
                """
                UPDATE turns SET status='handed_off',investigation_id=%s,sensitive_processed=sensitive_processed OR %s
                WHERE id=%s AND attempt_id=%s AND worker_run_id=%s AND status='running'
                RETURNING id
                """,
                (investigation_id, sensitive_processed, turn_id, attempt_id, worker_run_id),
            ).fetchone()
            if handed_off is None:
                raise HTTPException(409, "会话处理已不再允许调查交接")
            return {"investigation_id": investigation_id, "status": "queued"}


def create_independent(
    pool: ConnectionPool[Any],
    task: Task[Any, Any, Any],
    request_id: UUID,
    fingerprint: str,
    question: str,
) -> dict[str, Any]:
    """原子创建并入队一项不伪造会话消息的独立调查。

    Args:
        pool: 当前进程 PostgreSQL 连接池。
        task: 原生调查任务。
        request_id: 同次客户端提交稳定身份。
        fingerprint: 脱敏前自然语言问题摘要。
        question: 经安全处理的完整自然语言问题。

    Returns:
        已创建调查或同身份重传的回执。

    Raises:
        HTTPException: 请求身份冲突。
        ValueError: 输入没有可调查内容。
        psycopg.Error: 数据库事务或原生入队失败，整体回滚。
    """
    if not question.strip():
        raise ValueError("调查问题不能为空")
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (str(request_id),))
            previous = conn.execute("SELECT id,request_fingerprint,status FROM investigations WHERE request_id=%s", (request_id,)).fetchone()
            if previous is not None:
                if previous["request_fingerprint"] != fingerprint:
                    raise HTTPException(409, "调查提交身份已用于不同问题")
                return {"id": previous["id"], "status": previous["status"]}
            investigation_id = uuid4()
            job_id = task.configure(connection=conn).defer(investigation_id=str(investigation_id))
            conn.execute(
                "INSERT INTO investigations(id,request_id,request_fingerprint,job_id,status,model_context) VALUES (%s,%s,%s,%s,'queued',%s)",
                (investigation_id, request_id, fingerprint, job_id, Jsonb([{"role": "user", "content": question}])),
            )
            return {"id": investigation_id, "status": "queued"}
def claim(pool: ConnectionPool[Any], investigation_id: UUID, job_id: int) -> dict[str, Any] | None:
    """使用原生 job 身份领取唯一排队调查。"""
    with pool.connection() as conn:
        row = conn.execute("UPDATE investigations SET status='running' WHERE id=%s AND job_id=%s AND status='queued' RETURNING id,conversation_id,source_message_id,model_context,draft", (investigation_id, job_id)).fetchone()
        return dict(row) if row is not None else None


def save_draft(pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, draft: Any) -> None:
    """仅为一次 Agent 修正保留未验证草稿。"""
    with pool.connection() as conn:
        conn.execute("UPDATE investigations SET draft=%s WHERE id=%s AND job_id=%s AND status='running'", (Jsonb(draft), investigation_id, job_id))


def fail(pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, code: str, draft: Any) -> None:
    """保存调查失败原因和 Agent 草稿，不构造替代报告。"""
    with pool.connection() as conn:
        conn.execute("UPDATE investigations SET status='failed',failure_code=%s,failure_message=%s,draft=%s WHERE id=%s AND job_id=%s AND status='running'", (code, "调查未能交付有效报告（" + code + "）", Jsonb(draft) if draft is not None else None, investigation_id, job_id))


def complete(pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, report: dict[str, Any], material_ids: set[str]) -> UUID:
    """原子登记已校验 Agent 报告并转换为相应完成状态。

    Args:
        pool: 当前进程 PostgreSQL 连接池。
        investigation_id: 当前调查标识。
        job_id: 原生领取的调查任务身份。
        report: Agent 产出的完整报告。
        material_ids: 实际提供给 Agent 的可读材料 ID。

    Returns:
        已登记的唯一报告标识。

    Raises:
        ValueError: 调查任务失效或报告不合法。
        psycopg.Error: 数据库事务失败。
    """
    validate_report(report, material_ids)
    report_id = uuid4()
    status = "completed_conclusive" if report["certainty"] == "conclusive" else "completed_inconclusive"
    with pool.connection() as conn:
        with conn.transaction():
            row = conn.execute("SELECT status FROM investigations WHERE id=%s AND job_id=%s FOR UPDATE", (investigation_id, job_id)).fetchone()
            if row is None or row["status"] != "running":
                raise ValueError("调查执行身份已失效")
            conn.execute("INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,%s)", (report_id, investigation_id, Jsonb(report)))
            conn.execute("UPDATE investigations SET status=%s,draft=NULL WHERE id=%s AND job_id=%s AND status='running'", (status, investigation_id, job_id))
    return report_id


def detail(pool: ConnectionPool[Any], investigation_id: UUID) -> dict[str, Any]:
    """读取独立调查视图，与会话交接链接共享同一正式报告。

    Args:
        pool: 当前进程 PostgreSQL 连接池。
        investigation_id: 调查标识。

    Returns:
        调查状态、来源定位和正式报告。

    Raises:
        HTTPException: 调查不存在。
    """
    with pool.connection() as conn:
        row = conn.execute("SELECT i.id,i.conversation_id,i.source_message_id,i.status,i.failure_code,i.failure_message,i.draft,r.id AS report_id,r.content AS report FROM investigations i LEFT JOIN investigation_reports r ON r.investigation_id=i.id WHERE i.id=%s", (investigation_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "调查不存在")
        return dict(row)
