"""Report-only reference projection shared by conversation reads and admission."""
from __future__ import annotations

from typing import Any
from uuid import UUID


# Keep the formal assistant message as the report's only source. A retired
# legacy report must not fall back to Turn text. This does not retire canonical
# messages; the existing retention job only covers legacy report rows.
CANONICAL_REPORT_JOIN = """
    LEFT JOIN LATERAL (
        SELECT am.id AS report_id, am.content AS report, am.created_at
        FROM investigation_turns it
        JOIN turns t ON t.id=it.turn_id AND t.conversation_id=it.conversation_id
        JOIN messages um ON um.id=t.user_message_id AND um.conversation_id=t.conversation_id
        JOIN messages am ON am.id=t.assistant_message_id AND am.conversation_id=t.conversation_id
        WHERE i.status='completed' AND it.investigation_id=i.id AND it.conversation_id=i.conversation_id
          AND it.result_type='report' AND t.status IN ('handed_off','succeeded')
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
    return conn.execute(f"""
        SELECT i.id,i.status,COALESCE(r.id,canonical.report_id) AS report_id,
               COALESCE(r.content,to_jsonb(canonical.report)) AS report
        FROM investigations i
        LEFT JOIN investigation_reports r ON r.investigation_id=i.id
          AND i.status IN ('completed_conclusive','completed_inconclusive')
        {CANONICAL_REPORT_JOIN}
        WHERE (%s::uuid[] IS NULL OR i.id=ANY(%s)) AND (r.id IS NOT NULL OR canonical.report_id IS NOT NULL)
        ORDER BY COALESCE(r.created_at,canonical.created_at) DESC,i.id
    """, (reference_ids, reference_ids)).fetchall()
