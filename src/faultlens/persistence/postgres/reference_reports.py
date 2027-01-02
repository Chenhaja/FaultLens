"""Canonical report availability shared by cleanup, conversation reads and admission."""
from __future__ import annotations

from typing import Any
from uuid import UUID


# Later linked artifacts do not turn a legacy Investigation into a canonical one.
CANONICAL_ORIGIN_JOIN = """
    JOIN investigation_turns origin
      ON origin.conversation_id=i.conversation_id AND origin.investigation_id=i.id
     AND origin.turn_id=i.source_turn_id
"""


def lock_report_reference_submission(conn: Any) -> None:
    """Hold report availability stable through admission and reference commit."""
    conn.execute("LOCK TABLE canonical_report_retirements IN ROW SHARE MODE")


def retire_canonical_reports(conn: Any, retention_seconds: int, max_bytes: int) -> None:
    """Retire availability only, using the capacity left by legacy cleanup."""
    # Wait for any admitted reference before taking the invalidation snapshot;
    # submissions taking the lock afterward see the committed tombstones.
    conn.execute("LOCK TABLE canonical_report_retirements IN EXCLUSIVE MODE")
    # Source and referencing History views both change. Publish only for newly
    # inserted tombstones, lock the scopes in one order, and commit together.
    affected = conn.execute(f"""
        WITH ranked AS (
            SELECT am.conversation_id,am.id AS report_id,it.investigation_id,am.created_at,
                   sum(pg_column_size(am.content)) OVER (ORDER BY am.created_at DESC,am.id DESC) AS retained_bytes
            FROM investigations i
            {CANONICAL_ORIGIN_JOIN}
            JOIN investigation_turns it ON it.investigation_id=i.id AND it.conversation_id=i.conversation_id
            JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
            JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
            LEFT JOIN canonical_report_retirements retired
              ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id
            WHERE i.status='completed' AND COALESCE(t.result_type,it.result_type)='report' AND t.status IN ('handed_off','succeeded')
              AND am.role='assistant' AND am.content ~ '[^[:space:]]' AND retired.report_id IS NULL
              AND t.tool_trajectory IS NULL
        ), legacy AS (
            SELECT COALESCE(sum(pg_column_size(content)),0) AS retained_bytes FROM investigation_reports
        ), saved AS (
            INSERT INTO canonical_report_retirements(conversation_id,report_id,reason)
            SELECT conversation_id,report_id,
                   CASE WHEN created_at < now()-make_interval(secs => %s) THEN 'expired' ELSE 'capacity' END
            FROM ranked CROSS JOIN legacy
            WHERE created_at < now()-make_interval(secs => %s) OR ranked.retained_bytes+legacy.retained_bytes > %s
            ORDER BY conversation_id, report_id
            ON CONFLICT DO NOTHING RETURNING conversation_id,report_id
        ), retired_investigations AS (
            SELECT s.conversation_id,r.investigation_id
            FROM saved s JOIN ranked r USING (conversation_id,report_id)
        )
        SELECT conversation_id,investigation_id FROM retired_investigations
        UNION
        SELECT x.conversation_id,x.investigation_id FROM retired_investigations r
        JOIN message_investigation_references x ON x.investigation_id=r.investigation_id
        ORDER BY conversation_id,investigation_id
    """, (retention_seconds, retention_seconds, max_bytes)).fetchall()
    for row in affected:
        conn.execute("SELECT record_change('conversation',%s,'investigation.report_retired',%s)",
                     (row["conversation_id"], row["investigation_id"]))


# Keep the formal assistant message as the only report source. A retired
# legacy report must not fall back to Turn text.
CANONICAL_REPORT_JOIN = """
    LEFT JOIN LATERAL (
        SELECT am.id AS report_id, CASE WHEN retired.report_id IS NULL THEN am.content END AS report,
               am.created_at, retired.reason AS unavailable_reason
        FROM investigation_turns it
        JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
        JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
        JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
        LEFT JOIN canonical_report_retirements retired
          ON retired.conversation_id=am.conversation_id AND retired.report_id=am.id
        WHERE i.status='completed' AND it.investigation_id=i.id AND it.conversation_id=i.conversation_id
          AND COALESCE(t.result_type,it.result_type)='report' AND t.status IN ('handed_off','succeeded')
          AND am.role='assistant' AND am.content ~ '[^[:space:]]'
          AND EXISTS (SELECT 1 FROM investigation_turns origin WHERE origin.investigation_id=i.id
                      AND origin.conversation_id=i.conversation_id AND origin.turn_id=i.source_turn_id)
          AND NOT EXISTS (SELECT 1 FROM investigation_reports_retired retired WHERE retired.investigation_id=i.id)
        ORDER BY um.seq DESC,t.attempt_number DESC,t.id DESC
        LIMIT 1
    ) canonical ON true
"""


def selectable_reports(conn: Any, reference_ids: list[UUID] | None = None) -> list[dict[str, Any]]:
    """Project the legacy structured report or canonical formal report text."""
    rows = conn.execute(f"""
        SELECT i.id,i.status,COALESCE(r.id,canonical.report_id) AS report_id,
               COALESCE(r.content,to_jsonb(canonical.report)) AS report
        FROM investigations i
        LEFT JOIN investigation_reports r ON r.investigation_id=i.id
          AND i.status IN ('completed_conclusive','completed_inconclusive')
        {CANONICAL_REPORT_JOIN}
        WHERE (%s::uuid[] IS NULL OR i.id=ANY(%s)) AND (r.id IS NOT NULL OR canonical.report IS NOT NULL)
        ORDER BY COALESCE(r.created_at,canonical.created_at) DESC,i.id
    """, (reference_ids, reference_ids)).fetchall()
    return [dict(row) for row in rows]
