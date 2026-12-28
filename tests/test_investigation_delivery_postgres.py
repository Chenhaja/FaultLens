"""PostgreSQL seam tests for ReAct Turn delivery."""
from __future__ import annotations

import os
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row
from procrastinate.schema import SchemaManager

from faultlens.persistence.postgres.conversation_repository import deliver_turn
from faultlens.react_loop import AgentRunResult, AgentRunStatus

ROOT = Path(__file__).resolve().parents[1]
DSN = os.environ.get(
    "FAULTLENS_INVESTIGATION_VIEW_DSN",
    "host=127.0.0.1 port=55441 dbname=faultlens_rcaeval_real user=chen",
)


def _schema_dsn(schema: str) -> str:
    return DSN + f" options='-c search_path={schema}'"


@pytest.fixture
def delivery_db():
    schema = "delivery_" + uuid4().hex
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            with psycopg.connect(_schema_dsn(schema)) as isolated:
                isolated.execute(SchemaManager.get_schema())
                isolated.execute("CREATE TABLE faultlens_schema_version (version integer PRIMARY KEY)")
                isolated.execute("INSERT INTO faultlens_schema_version VALUES (0)")
                for number in range(1, 37):
                    migration = ROOT / "migrations" / f"{number:03d}_*.sql"
                    files = list(migration.parent.glob(migration.name))
                    assert len(files) == 1
                    isolated.execute(files[0].read_text(encoding="utf-8"))
                isolated.execute("UPDATE faultlens_schema_version SET version=36")
        from psycopg_pool import ConnectionPool
        pool = ConnectionPool(_schema_dsn(schema), min_size=1, max_size=1, open=True, kwargs={"row_factory": dict_row})
        pool.wait(timeout=10)
    except (OSError, psycopg.Error) as exc:
        pytest.skip(f"PostgreSQL acceptance endpoint unavailable: {type(exc).__name__}")
    try:
        yield pool
    finally:
        pool.close()
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _seed_turn(pool) -> tuple[UUID, UUID, UUID]:
    conversation_id, message_id, turn_id = uuid4(), uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO conversations(id) VALUES (%s)", (conversation_id,))
        conn.execute(
            "INSERT INTO messages(id,conversation_id,role,content,seq) VALUES (%s,%s,'user','why is the service down?',1)",
            (message_id, conversation_id),
        )
        conn.execute(
            "UPDATE conversations SET next_seq=2 WHERE id=%s", (conversation_id,),
        )
        job_id = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) VALUES ('test','test','{}') RETURNING id"
        ).fetchone()["id"]
        conn.execute(
            "INSERT INTO turns(id,conversation_id,user_message_id,job_id,status) VALUES (%s,%s,%s,%s,'queued')",
            (turn_id, conversation_id, message_id, job_id),
        )
    return conversation_id, message_id, turn_id


def _row(pool, query: str, params=()):
    with pool.connection() as conn:
        return conn.execute(query, params).fetchone()


def test_none_persists_assistant_turn_and_checkpoint_without_investigation(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)

    assert deliver_turn(
        delivery_db, conversation_id, turn_id,
        [{"role": "assistant", "content": "ordinary answer"}],
        AgentRunResult(AgentRunStatus.NONE, report="ordinary answer", model_turn=1),
    ) is None

    turn = _row(delivery_db, "SELECT status,response,assistant_message_id,investigation_id,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "succeeded"
    assert turn["response"]["status"] == "none"
    assert turn["assistant_message_id"] is not None
    assert turn["investigation_id"] is None
    assert turn["turn_checkpoint"] == [{"role": "assistant", "content": "ordinary answer"}]
    assert turn["model_turn"] == 1
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0


def test_report_materializes_completed_investigation_and_turn_relation(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)

    investigation_id = deliver_turn(
        delivery_db, conversation_id, turn_id,
        [{"role": "tool", "content": "observation"}, {"role": "assistant", "content": "## outage report"}],
        AgentRunResult(AgentRunStatus.REPORT, report="## outage report", model_turn=2),
    )

    assert investigation_id is not None
    investigation = _row(delivery_db, "SELECT status,source_message_id,source_turn_id,turn_id,model_context,display_name FROM investigations WHERE id=%s", (investigation_id,))
    assert investigation["status"] == "completed"
    assert investigation["source_message_id"] == message_id
    assert investigation["source_turn_id"] == turn_id
    assert investigation["turn_id"] == turn_id
    assert investigation["model_context"][0]["role"] == "tool"
    assert investigation["display_name"] == "outage report"
    turn = _row(delivery_db, "SELECT status,investigation_id,response,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "handed_off"
    assert turn["investigation_id"] == investigation_id
    assert turn["response"]["status"] == "report"
    assert turn["turn_checkpoint"][-1]["role"] == "assistant"
    assert turn["model_turn"] == 2
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigation_turns WHERE investigation_id=%s AND turn_id=%s AND result_type='report'", (investigation_id, turn_id))["n"] == 1
    assert _row(delivery_db, "SELECT investigation_id FROM messages WHERE id=%s", (message_id,))["investigation_id"] == investigation_id


def test_handoff_materializes_running_investigation_and_question_receipt(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)
    receipt = {"status": "question", "question_id": "q1", "question": "which region?"}

    investigation_id = deliver_turn(
        delivery_db, conversation_id, turn_id, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="which region?", question_receipt=receipt, model_turn=1),
    )

    assert investigation_id is not None
    assert _row(delivery_db, "SELECT status FROM investigations WHERE id=%s", (investigation_id,))["status"] == "running"
    turn = _row(delivery_db, "SELECT status,response,investigation_id FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "handed_off"
    assert turn["investigation_id"] == investigation_id
    assert turn["response"]["question_receipt"] == receipt
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == investigation_id


def test_failed_turn_is_durable_but_does_not_fail_active_investigation(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)
    active_id = uuid4()
    with delivery_db.connection() as conn:
        conn.execute(
            "INSERT INTO investigations(id,turn_id,conversation_id,source_message_id,source_turn_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,'running','[]')",
            (active_id, turn_id, conversation_id, message_id, turn_id),
        )
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (active_id, conversation_id))

    deliver_turn(delivery_db, conversation_id, turn_id, [], AgentRunResult(AgentRunStatus.FAILED, error_code="model_error", model_turn=1))

    turn = _row(delivery_db, "SELECT status,response,error_code,error_message,investigation_id FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "failed"
    assert turn["response"]["status"] == "failed"
    assert turn["error_code"] == "model_error"
    assert turn["error_message"] == "Turn failed"
    assert turn["investigation_id"] is None
    assert _row(delivery_db, "SELECT status FROM investigations WHERE id=%s", (active_id,))["status"] == "running"
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == active_id


def test_delivery_failure_rolls_back_all_turn_side_effects(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)
    with delivery_db.connection() as conn:
        conn.execute("CREATE FUNCTION reject_delivery() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'delivery rejected'; END $$")
        conn.execute("CREATE TRIGGER reject_delivery BEFORE INSERT ON investigations FOR EACH ROW EXECUTE FUNCTION reject_delivery()")

    with pytest.raises(psycopg.Error):
        deliver_turn(
            delivery_db, conversation_id, turn_id,
            [{"role": "tool", "content": "observation"}],
            AgentRunResult(AgentRunStatus.REPORT, report="report", model_turn=1),
            summary={"summary": "must roll back with the Turn"},
        )

    turn = _row(delivery_db, "SELECT status,assistant_message_id,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "queued"
    assert turn["assistant_message_id"] is None
    assert turn["turn_checkpoint"] is None
    assert turn["model_turn"] == 0
    conversation = _row(delivery_db, "SELECT active_investigation_id,context_summary FROM conversations WHERE id=%s", (conversation_id,))
    assert conversation == {"active_investigation_id": None, "context_summary": None}
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0
    assert _row(delivery_db, "SELECT count(*) AS n FROM messages WHERE conversation_id=%s", (conversation_id,))["n"] == 1
