"""Independent display-only tool progress for the current execution claim."""
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.persistence.postgres.turn_gate import lock_live_turn_claim
from faultlens.tool_pipeline import ToolDisplay, ToolExecutionIdentity, ToolProgressStatus


# Both public views select p (progress) relative to its current Turn t.
# A terminal Turn does not prove that an open tool result was confirmed.
PUBLIC_TOOL_STATUS = """CASE WHEN p.status='running' AND t.status NOT IN ('running','cancelling')
                             THEN 'unknown' ELSE p.status END"""


def record_locked_tool_progress(
    conn: Any, identity: ToolExecutionIdentity, model_turn: int,
    tool_name: str, status: ToolProgressStatus, display: ToolDisplay | None,
) -> None:
    """Write display state and invalidate its conversation in one savepoint.

    The caller owns the live claim locks. Failure rolls back both statements,
    without rolling back a separate intent savepoint or the tool's admission.
    """
    with conn.transaction():
        timeout = conn.execute("SELECT current_setting('statement_timeout') AS value").fetchone()["value"]
        conn.execute("SET LOCAL statement_timeout = '1s'")
        row = conn.execute("""
            INSERT INTO tool_progress
              (id,conversation_id,turn_id,attempt_id,assistant_step_seq,call_index,model_turn,tool_name,status,
               display_name,input_preview)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (turn_id,attempt_id,assistant_step_seq,call_index) DO UPDATE
            SET status=EXCLUDED.status,updated_at=clock_timestamp()
            WHERE tool_progress.status='running' AND EXCLUDED.status<>'running'
            RETURNING 1
        """, (uuid4(), identity.conversation_id, identity.turn_id, identity.attempt_id,
              identity.assistant_step_seq, identity.call_index, model_turn, tool_name, status,
              display.name if display else None, Jsonb(dict(display.input_preview) if display else {}))).fetchone()
        if row is not None:
            conn.execute("SELECT record_change('conversation', %s, 'tool_progress.updated', %s)",
                         (identity.conversation_id, identity.turn_id))
        conn.execute("SELECT set_config('statement_timeout', %s, true)", (timeout,))


def record_tool_progress(
    pool: ConnectionPool[Any], identity: ToolExecutionIdentity, model_turn: int,
    tool_name: str, status: ToolProgressStatus, display: ToolDisplay | None,
) -> None:
    """Settle the display row once under its exact current execution claim."""
    conversation, turn, attempt, worker = map(UUID, (
        identity.conversation_id, identity.turn_id, identity.attempt_id, identity.worker_run_id,
    ))
    with pool.connection(timeout=1) as conn:
        conn.execute("SET LOCAL statement_timeout = '1s'")
        conn.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,)).fetchone()
        if lock_live_turn_claim(conn, conversation, turn, attempt, worker) != "running":
            return
        record_locked_tool_progress(conn, identity, model_turn, tool_name, status, display)
