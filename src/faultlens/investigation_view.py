"""Persistence-owned ReAct Turn delivery and independent Investigation View."""
from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.react_loop import AgentRunResult, AgentRunStatus


def _display_name(content: str | None, fallback: str) -> str:
    """Prefer a short first report/handoff line; retain the original user request as fallback."""
    if isinstance(content, str):
        for line in content.splitlines():
            candidate = line.strip().lstrip("#* `>-\t").strip()
            if candidate:
                return candidate[:200]
    return fallback.strip()[:200] or "Investigation"


def _running_investigation(conn: Any, conversation_id: UUID) -> Any | None:
    """Only the persisted active Investigation in running state can continue a Turn."""
    result = conn.execute(
        "SELECT i.id,i.status FROM conversations c JOIN investigations i ON i.id=c.active_investigation_id "
        "WHERE c.id=%s AND i.status='running'", (conversation_id,),
    )
    return result.fetchone() if hasattr(result, "fetchone") else result


def deliver_turn(
    pool: ConnectionPool[Any], conversation_id: UUID, turn_id: UUID,
    messages: list[dict[str, Any]], result: AgentRunResult,
) -> UUID | None:
    """Atomically persist Turn delivery, investigation materialization, and active selection."""
    investigation_id: UUID | None = None
    with pool.connection() as conn:
        with conn.transaction():
            conversation = conn.execute(
                "SELECT active_investigation_id,next_seq FROM conversations WHERE id=%s FOR UPDATE",
                (conversation_id,),
            ).fetchone()
            if conversation is None:
                raise ValueError("conversation not found")
            turn = conn.execute(
                "SELECT id,user_message_id,status,investigation_id FROM turns WHERE id=%s AND conversation_id=%s FOR UPDATE",
                (turn_id, conversation_id),
            ).fetchone()
            if turn is None:
                raise ValueError("turn not found")
            user = conn.execute("SELECT content FROM messages WHERE id=%s", (turn["user_message_id"],)).fetchone()
            fallback = user["content"] if user else "Investigation"
            content = result.assistant_content or None
            # A cancellation is a durable terminal decision.  Preserve the
            # late result in the Turn response for audit, but do not create a
            # late assistant message or allow this delivery to mutate an
            # Investigation/active pointer.
            if turn["status"] in {"cancelled", "cancelling"}:
                conn.execute(
                    "UPDATE turns SET response=%s,error_code=%s,error_message=%s "
                    "WHERE id=%s AND conversation_id=%s AND status IN ('cancelled','cancelling')",
                    (Jsonb({"status": result.status.value, "report": content, "late": True}),
                     result.error_code, "Turn result arrived after cancellation", turn_id, conversation_id),
                )
                return None
            assistant_id = None
            if content:
                seq = conversation["next_seq"]
                assistant_id = uuid4()
                conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'assistant',%s,%s)", (assistant_id, conversation_id, content, seq))
                conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
            status = "failed" if result.status is AgentRunStatus.FAILED else "succeeded"
            result_payload = {"status": result.status.value, "report": content}
            conn.execute(
                "UPDATE turns SET status=%s,response=%s,assistant_message_id=%s,error_code=%s,error_message=%s WHERE id=%s AND conversation_id=%s AND status IN ('queued','running','handed_off')",
                (status, Jsonb(result_payload) if status == "succeeded" else None,
                 assistant_id if status == "succeeded" else None,
                 result.error_code, "Turn failed" if status == "failed" else None, turn_id, conversation_id),
            )
            active_id = conversation["active_investigation_id"]
            active = conn.execute("SELECT id,status FROM investigations WHERE id=%s FOR UPDATE", (active_id,)).fetchone() if active_id else None
            if active is not None and active["status"] != "running":
                active = None
            if result.status in {AgentRunStatus.REPORT, AgentRunStatus.HANDOFF}:
                if active is not None and active["status"] == "running":
                    investigation_id = active["id"]
                    conn.execute("UPDATE investigations SET status=%s WHERE id=%s", ("completed" if result.status is AgentRunStatus.REPORT else "running", investigation_id))
                else:
                    investigation_id = uuid4()
                    conn.execute(
                        "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,request_id,request_fingerprint,job_id,status,model_context,display_name) "
                        "VALUES (%s,%s,%s,%s,%s,%s,NULL,%s,%s,%s)",
                        (investigation_id, conversation_id, turn["user_message_id"], turn_id, turn_id, uuid4(), "turn:" + str(turn_id),
                         "completed" if result.status is AgentRunStatus.REPORT else "running", Jsonb(messages), _display_name(content, fallback)),
                    )
                    conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (investigation_id, conversation_id))
                conn.execute("UPDATE turns SET investigation_id=%s,status='handed_off' WHERE id=%s AND %s='handoff'", (investigation_id, turn_id, result.status.value))
                conn.execute("INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) VALUES (%s,%s,%s,%s)", (investigation_id, turn_id, conversation_id, result.status.value))
            elif result.status is AgentRunStatus.FAILED and active is not None and active["status"] == "running":
                investigation_id = active["id"]
                conn.execute("INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) VALUES (%s,%s,%s,'failed')", (investigation_id, turn_id, conversation_id))
    return investigation_id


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
