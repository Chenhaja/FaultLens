"""Read and compose the user-facing Investigation View."""
from __future__ import annotations

from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.investigation_title import investigation_display_name as _display_name


def _running_investigation(conn: Any, conversation_id: UUID) -> Any | None:
    """Only the persisted active Investigation in running state can continue a Turn."""
    result = conn.execute(
        "SELECT i.id,i.status FROM conversations c JOIN investigations i ON i.id=c.active_investigation_id "
        "WHERE c.id=%s AND i.status='running'", (conversation_id,),
    )
    return result.fetchone() if hasattr(result, "fetchone") else result



def investigation_view(pool: ConnectionPool[Any], investigation_id: UUID) -> dict[str, Any] | None:
    """Compose a user-facing investigation from durable relations, with legacy fallback."""
    with pool.connection() as conn:
        investigation = conn.execute("SELECT id,conversation_id,source_message_id,display_name,status,created_at FROM investigations WHERE id=%s", (investigation_id,)).fetchone()
        if investigation is None:
            return None
        turns = conn.execute(
            "SELECT t.id,t.status,it.result_type,t.response,um.content AS user_content,am.content AS assistant_content,t.error_code,t.error_message "
            "FROM investigation_turns it JOIN turns t ON t.id=it.turn_id LEFT JOIN messages um ON um.id=t.user_message_id LEFT JOIN messages am ON am.id=t.assistant_message_id "
            "WHERE it.investigation_id=%s ORDER BY it.created_at,it.turn_id", (investigation_id,),
        ).fetchall()
        if not turns:
            turns = conn.execute(
                "SELECT t.id,t.status,CASE WHEN t.status='handed_off' THEN 'handoff' WHEN t.status='failed' THEN 'failed' ELSE 'report' END AS result_type,t.response,um.content AS user_content,am.content AS assistant_content,t.error_code,t.error_message "
                "FROM turns t LEFT JOIN messages um ON um.id=t.user_message_id LEFT JOIN messages am ON am.id=t.assistant_message_id WHERE t.investigation_id=%s ORDER BY t.created_at,t.id", (investigation_id,),
            ).fetchall()
        tool_calls = conn.execute("SELECT id,model_round,call_id,tool_name,status,result,rationale,observation,next_step,user_visible FROM investigation_tool_calls WHERE investigation_id=%s ORDER BY model_round,call_id", (investigation_id,)).fetchall()
        evidence = conn.execute("SELECT id,source,target,observed_at,completeness,value,warnings FROM investigation_evidence WHERE investigation_id=%s ORDER BY observed_at,id", (investigation_id,)).fetchall()
        report = conn.execute("SELECT content FROM investigation_reports WHERE investigation_id=%s", (investigation_id,)).fetchone()
        if investigation["display_name"] is None:
            title = next((turn["assistant_content"] for turn in turns if isinstance(turn.get("assistant_content"), str) and turn["assistant_content"].strip()), None)
            if title is None and isinstance(report, dict):
                report_content = report.get("content")
                title = report_content if isinstance(report_content, str) else None
            user_fallback = turns[0]["user_content"] if turns else "Investigation"
            title = _display_name(title, user_fallback)
        else:
            title = investigation["display_name"]
        return {"id": investigation["id"], "conversation_id": investigation["conversation_id"], "display_name": title,
                "status": investigation["status"], "turns": turns, "report": report["content"] if report else None,
                "tool_calls": tool_calls, "evidence": evidence}
