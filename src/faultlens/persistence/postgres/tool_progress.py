"""Independent display-only tool progress for the current execution claim."""
from typing import Any
from uuid import UUID, uuid4

from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim
from faultlens.tool_pipeline import ToolExecutionIdentity, ToolProgressStatus


def record_tool_progress(
    pool: ConnectionPool[Any], identity: ToolExecutionIdentity, model_turn: int,
    tool_name: str, status: ToolProgressStatus,
) -> None:
    """Persist safe metadata under a live fence, without reading or writing WAL."""
    conversation, turn, attempt, worker = map(UUID, (
        identity.conversation_id, identity.turn_id, identity.attempt_id, identity.worker_run_id,
    ))
    with pool.connection(timeout=1) as conn:
        conn.execute("SET LOCAL statement_timeout = '1s'")
        conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,)).fetchone()
        if lock_live_turn_claim(conn, conversation, turn, attempt, worker) != "running":
            return
        conn.execute("""
            INSERT INTO tool_progress
              (id,conversation_id,turn_id,attempt_id,assistant_step_seq,call_index,model_turn,tool_name,status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (turn_id,attempt_id,assistant_step_seq,call_index) DO UPDATE
            SET status=EXCLUDED.status,updated_at=clock_timestamp()
            WHERE tool_progress.status='running'
        """, (uuid4(), conversation, turn, attempt, identity.assistant_step_seq, identity.call_index,
              model_turn, tool_name, status))
