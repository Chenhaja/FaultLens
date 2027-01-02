"""Read and compose the user-facing Investigation View."""
from __future__ import annotations

from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.investigation_title import investigation_display_name as _display_name


def investigation_view(pool: ConnectionPool[Any], investigation_id: UUID) -> dict[str, Any] | None:
    """Compose a user-facing investigation from durable relations, with legacy fallback."""
    with pool.connection() as conn:
        investigation = conn.execute(
            "SELECT i.id,i.conversation_id,i.display_name,i.status,m.content AS source_content "
            "FROM investigations i LEFT JOIN messages m "
            "ON m.id=i.source_message_id AND m.conversation_id=i.conversation_id WHERE i.id=%s",
            (investigation_id,),
        ).fetchone()
        if investigation is None:
            return None
        turns = conn.execute(
            """
            SELECT t.id,t.status,COALESCE(it.result_type, CASE t.status
                       WHEN 'handed_off' THEN 'handoff' WHEN 'failed' THEN 'failed' ELSE 'report' END) AS result_type,
                   t.response,um.content AS user_content,am.content AS assistant_content,t.error_code,t.error_message,
                   it.investigation_id IS NOT NULL AS linked
            FROM turns t
            LEFT JOIN investigation_turns it ON it.turn_id=t.id AND it.conversation_id=t.conversation_id
            LEFT JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
            LEFT JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
            WHERE t.conversation_id=%s AND COALESCE(it.investigation_id,t.investigation_id)=%s
            ORDER BY um.seq,t.attempt_number,t.id
            """, (investigation["conversation_id"], investigation_id),
        ).fetchall()
        tool_calls = conn.execute(
            """
            SELECT c.id,c.model_round,c.call_id,c.tool_name,c.status,c.result,
                   c.rationale,c.observation,c.next_step,c.user_visible,
                   c.turn_id,c.model_turn,c.call_index
            FROM investigation_tool_calls c
            WHERE c.investigation_id=%s
            ORDER BY c.model_round,c.call_id
            """, (investigation_id,),
        ).fetchall()
        tool_calls.extend(conn.execute(
            """
            SELECT c.id,NULL AS model_round,c.call_id,c.tool_name,c.status,c.result,
                   c.rationale,c.observation,c.next_step,c.user_visible,
                   c.turn_id,c.model_turn,c.call_index
            FROM investigation_turns it
            JOIN turns t ON t.conversation_id=it.conversation_id AND t.id=it.turn_id
            JOIN messages m ON m.conversation_id=t.conversation_id AND m.id=t.user_message_id
            JOIN investigation_tool_calls c ON c.conversation_id=it.conversation_id AND c.turn_id=it.turn_id
            WHERE it.investigation_id=%s
            ORDER BY m.seq,t.attempt_number,t.id,c.model_turn,c.call_index,c.call_id
            """, (investigation_id,),
        ).fetchall())
        evidence = conn.execute(
            """
            SELECT id,source,target,observed_at,completeness,value,warnings,
                   NULL::uuid AS turn_id,NULL::integer AS model_turn,NULL::text AS call_id
            FROM investigation_evidence WHERE investigation_id=%s
            UNION ALL
            SELECT e.id,e.source,e.target,e.observed_at,e.completeness,e.value,e.warnings,
                   e.turn_id,e.model_turn,e.call_id
            FROM investigation_turns it
            JOIN turn_evidence e ON e.conversation_id=it.conversation_id AND e.turn_id=it.turn_id
            WHERE it.investigation_id=%s
            ORDER BY observed_at,id
            """, (investigation_id, investigation_id),
        ).fetchall()
        report = conn.execute("SELECT content FROM investigation_reports WHERE investigation_id=%s", (investigation_id,)).fetchone()
        legacy_report = report["content"] if report else None
        delivered_report = next((turn["assistant_content"] for turn in reversed(turns)
                                 if turn["linked"] and turn["result_type"] == "report" and turn["assistant_content"]), None)
        title = investigation["display_name"]
        if title is None:
            title_body = next((turn["assistant_content"] for turn in turns
                               if turn["result_type"] in {"report", "handoff"} and turn["assistant_content"]), None)
            if title_body is None and isinstance(legacy_report, str):
                title_body = legacy_report
            title = _display_name(title_body, investigation["source_content"] or "Investigation")
        for turn in turns:
            del turn["linked"]
        return {"id": investigation["id"], "conversation_id": investigation["conversation_id"], "display_name": title,
                "status": investigation["status"], "turns": turns,
                "report": delivered_report if delivered_report is not None else legacy_report,
                "tool_calls": tool_calls, "evidence": evidence}
