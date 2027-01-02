"""Turn-owned WAL writes; not a gate or a guarantee of external execution."""
from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.tool_pipeline import CallState, ToolExecutionIdentity, ToolWalEvent, ToolWalEventKind


class ToolWalFenceLost(Exception):
    """The event no longer has an authorized Turn execution owner."""


def record_tool_wal(pool: ConnectionPool[Any], event: ToolWalEvent, *, attempt_id: UUID | None = None) -> None:
    """Persist one event synchronously; the pipeline owns best-effort handling.

    A Start writes the entire pending batch atomically. Repeated Start events
    do not rewind prior observations. Running and End only advance an existing
    logical call, so a missing Start can leave no durable row. No retries.
    The caller supplies already-processed model content and safe tool results.
    """
    identity = event.identity
    if identity.worker_run_id is None:
        raise ToolWalFenceLost("tool WAL requires a claimed Turn")
    conversation_id, turn_id = UUID(identity.conversation_id), UUID(identity.turn_id)
    worker_run_id = UUID(identity.worker_run_id)
    with pool.connection(timeout=1) as conn:
        conn.execute("SET LOCAL statement_timeout = '1s'")
        # Lock the ownership and exit-proof rows through this event's commit.
        allowed = ("running", "cancelling") if event.kind is ToolWalEventKind.END else ("running",)
        owner = conn.execute(
            "SELECT t.id FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
            "WHERE t.conversation_id=%s AND t.id=%s AND t.worker_run_id=%s AND t.status=ANY(%s) "
            "AND (%s::uuid IS NULL OR t.attempt_id=%s) "
            "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t FOR SHARE OF w",
            (conversation_id, turn_id, worker_run_id, list(allowed), attempt_id, attempt_id),
        ).fetchone()
        if owner is None:
            raise ToolWalFenceLost("tool WAL owner no longer holds the Turn")
        if event.kind is ToolWalEventKind.START:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO investigation_tool_calls "
                    "(id,conversation_id,turn_id,model_turn,call_index,call_id,tool_name,arguments,assistant_content,status,completed_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending',NULL) "
                    "ON CONFLICT (conversation_id,turn_id,model_turn,call_id) DO NOTHING",
                    [
                        (uuid4(), conversation_id, turn_id, identity.model_turn, index, spec.call_id, spec.tool_name,
                         Jsonb(spec.arguments), event.assistant_content)
                        for index, spec in enumerate(event.calls)
                    ],
                )
            return
        key = (conversation_id, turn_id, identity.model_turn, identity.call_id, event.tool_name)
        if event.kind is ToolWalEventKind.RUNNING:
            conn.execute(
                "UPDATE investigation_tool_calls SET status='running' "
                "WHERE conversation_id=%s AND turn_id=%s AND model_turn=%s AND call_id=%s AND tool_name=%s "
                "AND status='pending'", key,
            )
        elif event.kind is ToolWalEventKind.END:
            if event.state not in (CallState.COMPLETED, CallState.FAILED, CallState.UNKNOWN):
                raise ValueError("tool WAL End requires a terminal call state")
            conn.execute(
                "UPDATE investigation_tool_calls SET status=%s,result=%s,completed_at=clock_timestamp() "
                "WHERE conversation_id=%s AND turn_id=%s AND model_turn=%s AND call_id=%s AND tool_name=%s "
                "AND status IN ('pending','running')",
                (event.state.value, Jsonb(event.result), *key),
            )


def record_locked_tool_intent(conn: Any, identity: ToolExecutionIdentity, tool_name: str) -> None:
    """Isolate statement failure without reacquiring a domain-owned claim lock."""
    with conn.transaction():  # savepoint; outer claim transaction remains usable
        timeout = conn.execute("SELECT current_setting('statement_timeout') AS value").fetchone()["value"]
        conn.execute("SET LOCAL statement_timeout = '1s'")
        conn.execute(
            "INSERT INTO tool_calls (conversation_id,turn_id,attempt_id,assistant_step_seq,call_index,tool_name) "
            "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (identity.conversation_id, identity.turn_id, identity.attempt_id, identity.assistant_step_seq,
             identity.call_index, tool_name),
        )
        conn.execute("SELECT set_config('statement_timeout', %s, true)", (timeout,))
