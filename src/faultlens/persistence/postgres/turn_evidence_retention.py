"""Model availability for canonical Turn evidence, not physical storage retention."""
from typing import Any


def lock_turn_evidence_availability(conn: Any) -> None:
    """Linearize model admission and recovery before any later retirement."""
    conn.execute("LOCK TABLE turn_evidence_retired IN ROW SHARE MODE")


def retire_turn_evidence(conn: Any, retention_seconds: int, max_bytes: int) -> None:
    """Retire the oldest visible snapshots using capacity left by legacy cleanup."""
    conn.execute("LOCK TABLE turn_evidence_retired IN EXCLUSIVE MODE")
    conn.execute("""
        WITH ranked AS (
            SELECT e.id,e.executed_at,
                   sum(pg_column_size(e.value)) OVER (ORDER BY e.executed_at DESC,e.id DESC) AS bytes
            FROM turn_evidence e LEFT JOIN turn_evidence_retired r ON r.id=e.id
            WHERE r.id IS NULL
        ), legacy AS (
            SELECT COALESCE(sum(pg_column_size(value)),0) AS bytes FROM investigation_evidence
        )
        INSERT INTO turn_evidence_retired(id,reason)
        SELECT ranked.id,CASE WHEN executed_at < now()-make_interval(secs => %s) THEN 'expired' ELSE 'capacity' END
        FROM ranked CROSS JOIN legacy
        WHERE executed_at < now()-make_interval(secs => %s) OR ranked.bytes+legacy.bytes > %s
        ON CONFLICT (id) DO NOTHING
    """, (retention_seconds, retention_seconds, max_bytes))
