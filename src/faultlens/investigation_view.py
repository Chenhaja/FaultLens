"""Read and compose the user-facing Investigation View."""
from __future__ import annotations

from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg_pool import ConnectionPool

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS
from faultlens.investigation_title import investigation_display_name as _display_name
from faultlens.persistence.postgres.reference_reports import CANONICAL_ORIGIN_JOIN
from faultlens.persistence.postgres.tool_progress import PUBLIC_TOOL_STATUS
from faultlens.safety import MASK, SensitiveFailure, SensitivePolicy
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


def _formal_origin_title(investigation: dict[str, Any], turns: list[dict[str, Any]]) -> str | None:
    origin = next((turn for turn in turns if turn["id"] == investigation["source_turn_id"] and turn["formal"]), None)
    if origin is None:
        return None
    # Derive from the origin, not a later member. The scoped projection has
    # already hidden any retired report body; titles cannot restore it.
    return _display_name(origin["assistant_content"], investigation["source_content"] or "Investigation")


def canonical_turn_results(
    conn: Connection[dict[str, Any]], conversation_id: UUID, *, investigation_id: UUID | None = None,
) -> list[dict[str, Any]]:
    """Project only formal delivery fields from linked, conversation-owned Turns."""
    return conn.execute(f"""
        SELECT t.id,it.investigation_id,t.id=i.source_turn_id AS origin,t.result_type IS NOT NULL AS formal,
               CASE WHEN t.result_type='error' THEN 'failed'
               ELSE COALESCE(t.result_type,it.result_type) END AS result_type,
               t.user_message_id,t.assistant_message_id,
               CASE WHEN retired.report_id IS NULL THEN am.content END AS assistant_content,
               t.error_code,t.error_message,retired.report_id AS retired_report_id,
               retired.reason AS report_unavailable_reason
        FROM investigations i
        {CANONICAL_ORIGIN_JOIN}
        JOIN investigation_turns it ON it.investigation_id=i.id AND it.conversation_id=i.conversation_id
        JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
        JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
        LEFT JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
          AND am.role='assistant' AND COALESCE(t.result_type,it.result_type) IN ('report','handoff')
        LEFT JOIN canonical_report_retirements retired
          ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id
           AND COALESCE(t.result_type,it.result_type)='report'
        WHERE i.conversation_id=%s AND (%s::uuid IS NULL OR i.id=%s)
        ORDER BY um.seq,t.attempt_number,t.id
    """, (conversation_id, investigation_id, investigation_id)).fetchall()


# Only source/operation pairs with an existing authenticated observation
# snapshot contract. Dynamic target suffixes are not part of the public DTO.
_EVIDENCE_OPERATION = """
    CASE
        WHEN e.source='prometheus' AND e.target IN ('query','label_names','series') THEN e.target
        WHEN e.source='loki' AND e.target IN ('logs','stats','labels') THEN e.target
        WHEN e.source IN ('prometheus','loki') AND split_part(e.target,':',1)='label_values'
             AND strpos(e.target,':')>0 THEN 'label_values'
        WHEN e.source='tempo' AND e.target IN ('search','tags') THEN e.target
        WHEN e.source='tempo' AND split_part(e.target,':',1) IN ('trace','tag_values')
             AND strpos(e.target,':')>0 THEN split_part(e.target,':',1)
    END
"""


def _canonical_evidence_rows(
    conn: Connection[dict[str, Any]], investigation_id: UUID, retention_seconds: int,
    evidence_id: UUID | None = None,
) -> list[dict[str, Any]]:
    # The inner query identifies exactly the linked evidence. The outer
    # projection cannot return its body after retirement, even though storage
    # retains it for internal recovery. Never select raw query or call fields.
    body = (
        ", CASE WHEN reason IS NULL THEN data END AS data"
        ", CASE WHEN reason IS NULL THEN infos END AS infos"
    ) if evidence_id is not None else ""
    stored_body = ",e.value->'data' AS data,e.value->'infos' AS infos" if evidence_id is not None else ""
    return conn.execute(f"""
        SELECT id,
               CASE WHEN reason IS NULL THEN source END AS source,
               CASE WHEN reason IS NULL THEN operation END AS target,
               CASE WHEN reason IS NULL THEN observed_at END AS observed_at,
               CASE WHEN reason IS NULL THEN observed_start END AS observed_start,
               CASE WHEN reason IS NULL THEN observed_end END AS observed_end,
               CASE WHEN reason IS NULL THEN step_seconds END AS step_seconds,
               CASE WHEN reason IS NULL THEN query_duration_ms END AS query_duration_ms,
               COALESCE(retired_at,executed_at) AS executed_at,
               NULL::text AS query,NULL::text AS unit,
               CASE WHEN reason IS NULL THEN completeness END AS completeness,
               CASE WHEN reason IS NULL THEN warnings ELSE '[]'::jsonb END AS warnings,
               CASE WHEN reason IS NULL THEN sensitive_processed ELSE false END AS sensitive_processed,
               reason IS NULL AS available,reason AS unavailable_reason {body}
        FROM (
            SELECT e.id,e.source,{_EVIDENCE_OPERATION} AS operation,
                   e.observed_at,e.observed_start,e.observed_end,e.step_seconds,e.query_duration_ms,
                   e.executed_at,e.completeness,e.warnings,e.sensitive_processed,r.retired_at,
                   COALESCE(r.reason,CASE WHEN e.executed_at < statement_timestamp()-make_interval(secs => %s)
                                          THEN 'expired' END) AS reason {stored_body}
            FROM investigations i
            {CANONICAL_ORIGIN_JOIN}
            JOIN investigation_turns it ON it.investigation_id=i.id AND it.conversation_id=i.conversation_id
            JOIN turn_evidence e ON e.turn_id=it.turn_id AND e.conversation_id=it.conversation_id
            LEFT JOIN turn_evidence_retired r ON r.id=e.id
            WHERE i.id=%s AND (%s::uuid IS NULL OR e.id=%s)
              AND e.value->>'status'='success'
              AND jsonb_typeof(e.value->'data') IN ('array','object')
        ) snapshots
        WHERE operation IS NOT NULL
        ORDER BY executed_at,id
    """, (retention_seconds, investigation_id, evidence_id, evidence_id)).fetchall()


def _public_evidence_field(policy: SensitivePolicy, name: str, value: Any) -> tuple[Any, int]:
    # Honor rules for known field names as well as nested payload fields and
    # strings, without treating the DTO's schema itself as untrusted text.
    if name in policy.fields:
        return MASK, 1
    return policy.process(value)


def _evidence_texts(policy: SensitivePolicy, name: str, values: Any) -> tuple[list[str], int]:
    if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
        return [], 0
    safe, count = _public_evidence_field(policy, name, values)
    return safe if isinstance(safe, list) else [MASK], count


def _canonical_evidence_index(
    conn: Connection[dict[str, Any]], investigation_id: UUID,
    retention_seconds: int, policy: SensitivePolicy | None,
) -> list[dict[str, Any]]:
    rows = _canonical_evidence_rows(conn, investigation_id, retention_seconds)
    for row in rows:
        if row["available"] and policy is not None:
            try:
                row["warnings"], count = _evidence_texts(policy, "warnings", row["warnings"])
            except SensitiveFailure:
                # The snapshot endpoint fails closed if its current policy
                # cannot safely process all of the requested body.
                row["warnings"], count = [], 0
            row["sensitive_processed"] |= count > 0
        else:
            row["warnings"] = []
    return rows


def canonical_evidence_listing(
    pool: ConnectionPool[Connection[dict[str, Any]]], investigation_id: UUID, *,
    retention_seconds: int, policy: SensitivePolicy,
) -> list[dict[str, Any]]:
    """Project summaries only for a canonical Investigation's linked Turns."""
    with pool.connection() as conn:
        return _canonical_evidence_index(conn, investigation_id, retention_seconds, policy)


def canonical_evidence_detail(
    pool: ConnectionPool[Connection[dict[str, Any]]], investigation_id: UUID, evidence_id: UUID, *,
    retention_seconds: int, policy: SensitivePolicy,
) -> tuple[dict[str, Any] | None, str | None]:
    """Return a public snapshot or a scoped retirement reason; fail closed otherwise."""
    with pool.connection() as conn:
        rows = _canonical_evidence_rows(conn, investigation_id, retention_seconds, evidence_id)
    if not rows:
        return None, None
    row, = rows
    if not row.pop("available"):
        return None, row["unavailable_reason"]
    del row["unavailable_reason"]
    data = row.pop("data")
    infos = row.pop("infos")
    try:
        # The evidence writer persists bounded, processed adapter data, not
        # an entire WAL outcome. SQL omits other envelope fields such as
        # Tempo's configured source URL; apply current display rules too.
        warnings, warning_count = _evidence_texts(policy, "warnings", row["warnings"])
        value: dict[str, Any] | str
        if "value" in policy.fields:
            value, count = MASK, 1
        else:
            data, data_count = _public_evidence_field(policy, "data", data)
            infos, info_count = _evidence_texts(policy, "infos", infos)
            value, count = {"status": "success", "data": data, "warnings": warnings, "infos": infos,
                            "duration_ms": row["query_duration_ms"]}, data_count + info_count
    except SensitiveFailure:
        return None, None
    row.update(investigation_id=investigation_id, warnings=warnings, value=value,
               sensitive_processed=row["sensitive_processed"] or count + warning_count > 0)
    return row, None


def canonical_investigation_detail(
    pool: ConnectionPool[Connection[dict[str, Any]]], investigation_id: UUID, *,
    retention_seconds: int = DEFAULT_EVIDENCE_RETENTION_SECONDS, policy: SensitivePolicy | None = None,
) -> dict[str, Any] | None:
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
        # New calls use the independent display adapter; historical Calls keep
        # their old shape. Neither branch reads arguments, results, or intent.
        tool_calls = conn.execute(f"""
            SELECT c.id,c.tool_name,c.model_turn,c.call_index,
                   CASE c.status WHEN 'not_executed' THEN 'failed' ELSE c.status END AS status,
                   '{{}}'::jsonb AS result
            FROM investigation_turns it
            JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
            JOIN messages m ON m.id=t.user_message_id AND m.conversation_id=t.conversation_id
            JOIN LATERAL (
                SELECT p.id,p.tool_name,p.model_turn,p.call_index,{PUBLIC_TOOL_STATUS} AS status
                FROM tool_progress p WHERE p.turn_id=t.id AND p.conversation_id=t.conversation_id
                  AND p.attempt_id=t.attempt_id
                UNION ALL
                SELECT old.id,old.tool_name,old.model_turn,old.call_index,old.status
                FROM investigation_tool_calls old WHERE old.turn_id=t.id AND old.conversation_id=t.conversation_id
            ) c ON true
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
        evidence = _canonical_evidence_index(conn, investigation_id, retention_seconds, policy)
    report, report_id, reason = _report_availability(turns)
    display_name = _formal_origin_title(investigation, turns)
    if display_name is None:
        display_name = None if _retired_origin_title(turns, investigation["source_turn_id"]) else investigation["display_name"]
        if not display_name:
            first_body = next((turn["assistant_content"] for turn in turns if turn["assistant_content"]), None)
            display_name = _display_name(first_body, investigation["source_content"])
    results = [{key: value for key, value in turn.items()
                if key not in {"investigation_id", "origin", "formal", "retired_report_id", "report_unavailable_reason"}}
               for turn in turns]
    return {
        "id": investigation["id"], "conversation_id": investigation["conversation_id"],
        "source_message_id": investigation["source_message_id"], "status": investigation["status"],
        "display_name": display_name,
        "report": report, "report_available": report is not None, "report_id": report_id,
        "report_unavailable_reason": reason, "turns": results, "related_investigations": references,
        "tool_calls": tool_calls, "evidence": evidence,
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
            SELECT t.id,t.status,COALESCE(CASE WHEN t.result_type='error' THEN 'failed' ELSE t.result_type END,
                       it.result_type, CASE t.status
                       WHEN 'handed_off' THEN 'handoff' WHEN 'failed' THEN 'failed' ELSE 'report' END) AS result_type,
                   um.content AS user_content,CASE WHEN retired.report_id IS NULL THEN am.content END AS assistant_content,
                   t.error_code,t.error_message,it.investigation_id IS NOT NULL AS linked,
                   t.result_type IS NOT NULL AS formal,
                   retired.report_id AS retired_report_id,retired.reason AS report_unavailable_reason
            FROM turns t
            LEFT JOIN investigation_turns it ON it.turn_id=t.id AND it.conversation_id=t.conversation_id
            LEFT JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
            LEFT JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
            LEFT JOIN canonical_report_retirements retired
              ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id
           AND COALESCE(t.result_type,it.result_type)='report'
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
        title = _formal_origin_title(investigation, turns)
        if title is None and not _retired_origin_title(turns, investigation["source_turn_id"]):
            title = investigation["display_name"]
        if title is None:
            title_body = next((turn["assistant_content"] for turn in turns
                               if turn["result_type"] in {"report", "handoff"} and turn["assistant_content"]), None)
            if title_body is None and isinstance(legacy_report, str):
                title_body = legacy_report
            title = _display_name(title_body, investigation["source_content"] or "Investigation")
        for turn in turns:
            del turn["linked"], turn["formal"], turn["retired_report_id"], turn["report_unavailable_reason"]
        report = delivered_report if delivered_report is not None or reason is not None else legacy_report
        return {"id": investigation["id"], "conversation_id": investigation["conversation_id"], "display_name": title,
                "status": investigation["status"], "turns": turns, "report": report,
                "report_available": report is not None, "report_id": report_id, "report_unavailable_reason": reason,
                "tool_calls": tool_calls, "evidence": evidence}
