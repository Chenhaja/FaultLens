"""Read and compose the user-facing Investigation View."""
from __future__ import annotations

from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens.investigation_title import investigation_display_name as _display_name
from faultlens.persistence.postgres.reference_reports import CANONICAL_ORIGIN_JOIN
from faultlens.tool_registry import INVESTIGATION_TOOLSET


def _report_availability(turns: list[dict[str, Any]]) -> tuple[Any, UUID | None, str | None]:
    for turn in reversed(turns):
        reason = turn["report_unavailable_reason"]
        if reason is not None:
            return None, turn["retired_report_id"], reason
        if turn["result_type"] == "report" and turn["assistant_content"]:
            return turn["assistant_content"], None, None
    return None, None, None


def _retired_origin_title(turns: list[dict[str, Any]], origin_id: UUID) -> bool:
    # The stored display name can be the entire first body for a short
    # origin report. Keep a handoff-origin title, but don't echo a retired
    # origin report through its derived title.
    return any(turn["id"] == origin_id and turn["report_unavailable_reason"] is not None for turn in turns)


def canonical_turn_results(conn: Any, conversation_id: UUID, *, investigation_id: UUID | None = None) -> list[dict[str, Any]]:
    """Project only formal delivery fields from linked, conversation-owned Turns."""
    return conn.execute(f"""
        SELECT t.id,it.investigation_id,it.result_type,t.user_message_id,t.assistant_message_id,
               CASE WHEN retired.report_id IS NULL THEN am.content END AS assistant_content,
               t.error_code,t.error_message,retired.report_id AS retired_report_id,
               retired.reason AS report_unavailable_reason
        FROM investigations i
        {CANONICAL_ORIGIN_JOIN}
        JOIN investigation_turns it ON it.investigation_id=i.id AND it.conversation_id=i.conversation_id
        JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
        JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
        LEFT JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
          AND am.role='assistant' AND it.result_type IN ('report','handoff')
        LEFT JOIN canonical_report_retirements retired
          ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id AND it.result_type='report'
        WHERE i.conversation_id=%s AND (%s::uuid IS NULL OR i.id=%s)
        ORDER BY um.seq,t.attempt_number,t.id
    """, (conversation_id, investigation_id, investigation_id)).fetchall()


def canonical_investigation_detail(pool: ConnectionPool[Any], investigation_id: UUID) -> dict[str, Any] | None:
    """Read the canonical public detail without model, checkpoint, or raw artifact payloads."""
    with pool.connection() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        investigation = conn.execute(f"""
            SELECT i.id,i.conversation_id,i.source_message_id,i.source_turn_id,i.status,i.display_name,
                   m.content AS source_content
            FROM investigations i
            {CANONICAL_ORIGIN_JOIN}
            JOIN messages m ON m.id=i.source_message_id AND m.conversation_id=i.conversation_id
            WHERE i.id=%s
        """, (investigation_id,)).fetchone()
        if investigation is None:
            return None
        conversation_id = investigation["conversation_id"]
        turns = canonical_turn_results(conn, conversation_id, investigation_id=investigation_id)
        # WAL can contain model-provided names. Project only known public
        # tool identifiers and supply an empty result object for existing UI
        # consumers; never read the stored result or other raw call fields.
        tool_calls = conn.execute("""
            SELECT c.id,c.tool_name,c.model_turn,c.call_index,c.status,'{}'::jsonb AS result
            FROM investigation_turns it
            JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
            JOIN messages m ON m.id=t.user_message_id AND m.conversation_id=t.conversation_id
            JOIN investigation_tool_calls c ON c.turn_id=t.id AND c.conversation_id=t.conversation_id
            WHERE it.investigation_id=%s AND it.conversation_id=%s AND c.tool_name=ANY(%s)
            ORDER BY m.seq,t.attempt_number,t.id,c.model_turn,c.call_index,c.id
        """, (investigation_id, conversation_id, sorted(INVESTIGATION_TOOLSET.tool_names))).fetchall()
        references = conn.execute("""
            SELECT DISTINCT ON (r.investigation_id) r.investigation_id AS referenced_investigation_id,
                   r.message_id AS source_message_id
            FROM investigation_turns it
            JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
            JOIN messages m ON m.id=t.user_message_id AND m.conversation_id=t.conversation_id
            JOIN message_investigation_references r ON r.message_id=m.id AND r.conversation_id=m.conversation_id
            WHERE it.investigation_id=%s AND it.conversation_id=%s AND r.investigation_id<>it.investigation_id
            ORDER BY r.investigation_id,m.seq,m.id
        """, (investigation_id, conversation_id)).fetchall()
    report, report_id, reason = _report_availability(turns)
    display_name = None if _retired_origin_title(turns, investigation["source_turn_id"]) else investigation["display_name"]
    first_body = next((turn["assistant_content"] for turn in turns if turn["assistant_content"]), None)
    results = [{key: value for key, value in turn.items()
                if key not in {"investigation_id", "retired_report_id", "report_unavailable_reason"}} for turn in turns]
    return {
        "id": investigation["id"], "conversation_id": investigation["conversation_id"],
        "source_message_id": investigation["source_message_id"], "status": investigation["status"],
        "display_name": display_name or _display_name(first_body, investigation["source_content"]),
        "report": report, "report_available": report is not None, "report_id": report_id,
        "report_unavailable_reason": reason, "turns": results, "related_investigations": references,
        "tool_calls": tool_calls,
        # Turn evidence retirement governs model access; the public evidence
        # endpoint still serves only legacy snapshots.
        "evidence": [],
    }


def investigation_view(pool: ConnectionPool[Any], investigation_id: UUID) -> dict[str, Any] | None:
    """Compose a user-facing investigation from durable relations, with legacy fallback."""
    with pool.connection() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        investigation = conn.execute(
            "SELECT i.id,i.conversation_id,i.source_turn_id,i.display_name,i.status,m.content AS source_content "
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
                   um.content AS user_content,CASE WHEN retired.report_id IS NULL THEN am.content END AS assistant_content,
                   t.error_code,t.error_message,it.investigation_id IS NOT NULL AS linked,
                   retired.report_id AS retired_report_id,retired.reason AS report_unavailable_reason
            FROM turns t
            LEFT JOIN investigation_turns it ON it.turn_id=t.id AND it.conversation_id=t.conversation_id
            LEFT JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
            LEFT JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
            LEFT JOIN canonical_report_retirements retired
              ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id AND it.result_type='report'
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
        delivered_report, report_id, reason = _report_availability([turn for turn in turns if turn["linked"]])
        title = None if _retired_origin_title(turns, investigation["source_turn_id"]) else investigation["display_name"]
        if title is None:
            title_body = next((turn["assistant_content"] for turn in turns
                               if turn["result_type"] in {"report", "handoff"} and turn["assistant_content"]), None)
            if title_body is None and isinstance(legacy_report, str):
                title_body = legacy_report
            title = _display_name(title_body, investigation["source_content"] or "Investigation")
        for turn in turns:
            del turn["linked"], turn["retired_report_id"], turn["report_unavailable_reason"]
        report = delivered_report if delivered_report is not None or reason is not None else legacy_report
        return {"id": investigation["id"], "conversation_id": investigation["conversation_id"], "display_name": title,
                "status": investigation["status"], "turns": turns, "report": report,
                "report_available": report is not None, "report_id": report_id, "report_unavailable_reason": reason,
                "tool_calls": tool_calls, "evidence": evidence}
