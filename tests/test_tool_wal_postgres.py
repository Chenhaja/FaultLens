"""The Tool WAL writer's durable PostgreSQL contract, in a fresh test schema."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from procrastinate.schema import SchemaManager
from psycopg import sql
from psycopg.rows import dict_row

from faultlens import migrate
from faultlens.db import create_pool
from faultlens.persistence.postgres.tool_wal import ToolWalFenceLost, record_tool_wal
from faultlens.tool_pipeline import (
    CallState, ToolCall, ToolWalCallSpec, ToolWalEvent, ToolWalEventKind, ToolWalIdentity, execute_batch,
)


@pytest.fixture
def isolated_wal_settings(monkeypatch):
    dsn = os.getenv("FAULTLENS_TOOL_WAL_TEST_DSN")
    if not dsn:
        pytest.skip("set FAULTLENS_TOOL_WAL_TEST_DSN to an isolated PostgreSQL test server")
    schema_name = "tool_wal_test_" + uuid4().hex
    schema = sql.Identifier(schema_name)
    scoped_dsn = psycopg.conninfo.make_conninfo(dsn, options=f"-c search_path={schema_name}")
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            settings = SimpleNamespace(dsn=scoped_dsn)
            monkeypatch.setattr(migrate.Settings, "load", lambda: settings)
            yield settings
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.fixture
def wal_db(isolated_wal_settings):
    migrate.main()
    with create_pool(isolated_wal_settings) as pool:
        yield pool


def _seed_claimed_turn(pool):
    conversation, turn, message, worker = [uuid4() for _ in range(4)]
    with pool.connection() as conn:
        conn.execute("INSERT INTO conversations (id) VALUES (%s)", (conversation,))
        conn.execute(
            "INSERT INTO messages (id, conversation_id, role, content, seq) VALUES (%s,%s,'user','test',1)",
            (message, conversation),
        )
        job = conn.execute(
            "INSERT INTO procrastinate_jobs (queue_name,task_name,args) VALUES ('test','test','{}') RETURNING id",
        ).fetchone()["id"]
        conn.execute("INSERT INTO worker_runs (id) VALUES (%s)", (worker,))
        conn.execute(
            "INSERT INTO turns (id,conversation_id,user_message_id,job_id,status,worker_run_id,attempt_id) "
            "VALUES (%s,%s,%s,%s,'running',%s,%s)", (turn, conversation, message, job, worker, uuid4()),
        )
    return conversation, turn, worker


def _batch_rows(pool, turn):
    # The storage shape itself is a consumer contract for #67 and #77.
    with pool.connection() as conn:
        return conn.execute(
            "SELECT id,investigation_id,conversation_id,turn_id,model_turn,call_index,call_id,tool_name,arguments,"
            "assistant_content,status,result,completed_at FROM investigation_tool_calls "
            "WHERE turn_id=%s ORDER BY model_turn,call_index", (turn,),
        ).fetchall()


def test_start_writes_ordered_pending_rows_without_investigation_then_running_and_end_update_them(wal_db):
    conversation, turn, worker = _seed_claimed_turn(wal_db)
    identity = ToolWalIdentity(str(conversation), str(turn), 2, "", str(worker))
    observed = []

    def record(event):
        record_tool_wal(wal_db, event)
        observed.append(_batch_rows(wal_db, turn))

    async def execute(call):
        return {"status": "success", "observed": call.name}

    result = asyncio.run(execute_batch(
        [ToolCall("z-first", "traces", {"limit": 1}), ToolCall("a-second", "metrics", {})],
        execute, wal=record, wal_identity=identity, assistant_content="Compare sources.",
    ))

    start, running, first_end, second_running, end = observed
    assert [(row["call_index"], row["call_id"], row["tool_name"], row["arguments"]) for row in start] == [
        (0, "z-first", "traces", {"limit": 1}), (1, "a-second", "metrics", {}),
    ]
    assert all((r["investigation_id"], r["conversation_id"], r["turn_id"], r["model_turn"], r["assistant_content"]) ==
               (None, conversation, turn, 2, "Compare sources.") for r in start)
    assert [(r["status"], r["result"], r["completed_at"]) for r in start] == [("pending", None, None)] * 2
    assert [r["status"] for r in running] == ["running", "pending"]
    assert [r["status"] for r in first_end] == ["completed", "pending"]
    assert [r["status"] for r in second_running] == ["completed", "running"]
    assert [r["id"] for r in end] == [r["id"] for r in start]
    assert [r["status"] for r in end] == ["completed", "completed"]
    assert [r["result"] for r in end] == [c.result for c in result.calls]
    assert all(r["completed_at"] is not None for r in end)
    with wal_db.connection() as conn:
        assert conn.execute("SELECT count(*) AS n FROM investigations").fetchone()["n"] == 0


def test_worker_replacement_fences_events_without_changing_the_logical_call(wal_db):
    conversation, turn, old_worker = _seed_claimed_turn(wal_db)
    ident = ToolWalIdentity(str(conversation), str(turn), 2, "c", str(old_worker))
    start = ToolWalEvent(ToolWalEventKind.START, ident, "batch", calls=(ToolWalCallSpec("c", "traces", {}),))
    end = ToolWalEvent(ToolWalEventKind.END, ident, "traces", CallState.COMPLETED, {"status": "success"})
    record_tool_wal(wal_db, start)
    before, = _batch_rows(wal_db, turn)
    assert before["assistant_content"] is None

    with wal_db.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=1 WHERE id=%s", (old_worker,))
    with pytest.raises(ToolWalFenceLost):
        record_tool_wal(wal_db, end)
    assert _batch_rows(wal_db, turn) == [before]

    new_worker = uuid4()
    with wal_db.connection() as conn:
        conn.execute("UPDATE worker_runs SET reconciled_at=now() WHERE id=%s", (old_worker,))
        conn.execute("INSERT INTO worker_runs (id) VALUES (%s)", (new_worker,))
        conn.execute("UPDATE turns SET worker_run_id=%s WHERE id=%s", (new_worker, turn))
    new_ident = ToolWalIdentity(str(conversation), str(turn), 2, "c", str(new_worker))
    record_tool_wal(wal_db, ToolWalEvent(ToolWalEventKind.START, new_ident, "batch", calls=start.calls))
    assert _batch_rows(wal_db, turn) == [before]
    with pytest.raises(ToolWalFenceLost):
        record_tool_wal(wal_db, end)
    # End can settle an existing pending row when Running was lost.
    record_tool_wal(wal_db, ToolWalEvent(ToolWalEventKind.END, new_ident, "traces", CallState.COMPLETED, end.result))
    record_tool_wal(wal_db, ToolWalEvent(ToolWalEventKind.START, new_ident, "batch", calls=start.calls))
    after, = _batch_rows(wal_db, turn)
    assert after["id"] == before["id"]
    assert after["status"] == "completed"
    assert after["result"] == {"status": "success"}


def test_missed_start_leaves_no_wal_row_but_tool_result_remains_available(wal_db, caplog):
    conversation, turn, worker = _seed_claimed_turn(wal_db)
    identity = ToolWalIdentity(str(conversation), str(turn), 1, "", str(worker))
    with wal_db.connection() as conn:
        conn.execute("CREATE FUNCTION fail_pending() RETURNS trigger LANGUAGE plpgsql AS $$ "
                     "BEGIN RAISE EXCEPTION 'test pending write failure'; END $$")
        conn.execute("CREATE TRIGGER fail_pending BEFORE INSERT ON investigation_tool_calls "
                     "FOR EACH ROW WHEN (NEW.call_index = 1) EXECUTE FUNCTION fail_pending()")

    async def execute(call):
        return call.call_id

    result = asyncio.run(execute_batch(
        [ToolCall("a", "traces", {}), ToolCall("b", "metrics", {})], execute,
        wal=lambda event: record_tool_wal(wal_db, event), wal_identity=identity,
    ))
    assert [call.result for call in result.calls] == ["a", "b"]
    assert _batch_rows(wal_db, turn) == []
    assert "tool WAL event persistence failed (start)" in caplog.text
    assert "test pending write failure" not in caplog.text


def test_database_rejects_cross_conversation_turn_ownership_and_duplicate_logical_calls(wal_db):
    conversation, turn, worker = _seed_claimed_turn(wal_db)
    other_conversation = uuid4()
    with wal_db.connection() as conn:
        conn.execute("INSERT INTO conversations (id) VALUES (%s)", (other_conversation,))
    misplaced = ToolWalIdentity(str(other_conversation), str(turn), 1, "", str(worker))
    specs = (ToolWalCallSpec("c", "traces", {}),)
    with pytest.raises(ToolWalFenceLost):
        record_tool_wal(wal_db, ToolWalEvent(ToolWalEventKind.START, misplaced, "batch", calls=specs))

    def insert_direct(owner):
        with wal_db.connection() as conn:
            conn.execute(
                "INSERT INTO investigation_tool_calls "
                "(id,conversation_id,turn_id,model_turn,call_index,call_id,tool_name,arguments,status,completed_at) "
                "VALUES (%s,%s,%s,1,0,'c','traces','{}','pending',NULL)", (uuid4(), owner, turn),
            )

    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        insert_direct(other_conversation)
    insert_direct(conversation)
    with pytest.raises(psycopg.errors.UniqueViolation):
        insert_direct(conversation)


def test_upgrade_preserves_legacy_tool_receipts_and_evidence(isolated_wal_settings):
    migrations = Path(__file__).resolve().parents[1] / "migrations"
    investigation, tool_row, evidence = [uuid4() for _ in range(3)]
    with psycopg.connect(isolated_wal_settings.dsn) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version (version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for number in range(1, 37):
            path, = migrations.glob(f"{number:03d}_*.sql")
            conn.execute(path.read_text(encoding="utf-8"))
        conn.execute("UPDATE faultlens_schema_version SET version=36")
        conn.execute(
            "INSERT INTO investigations (id,turn_id,status,model_context) VALUES (%s,%s,'running','[]')",
            (investigation, investigation),
        )
        conn.execute(
            "INSERT INTO investigation_tool_calls "
            "(id,investigation_id,model_round,call_id,tool_name,arguments,status,result,user_visible) "
            "VALUES (%s,%s,2,'observed','prometheus_query','{}','succeeded','{\"status\":\"success\"}',true)",
            (tool_row, investigation),
        )
        conn.execute(
            "INSERT INTO investigation_evidence (id,investigation_id,tool_call_id,source,target,completeness,value) "
            "VALUES (%s,%s,%s,'prometheus','local','complete','{}')", (evidence, investigation, tool_row),
        )

    migrate.main()
    migrate.main()

    with psycopg.connect(isolated_wal_settings.dsn, row_factory=dict_row) as conn:
        row = conn.execute(
            "SELECT c.id,c.model_round,c.status,c.result,c.turn_id,e.id AS evidence_id "
            "FROM investigation_tool_calls c JOIN investigation_evidence e "
            "ON e.investigation_id=c.investigation_id AND e.tool_call_id=c.id "
            "WHERE c.investigation_id=%s AND c.user_visible", (investigation,),
        ).fetchone()
        assert row == {"id": tool_row, "model_round": 2, "status": "succeeded", "result": {"status": "success"},
                       "turn_id": None, "evidence_id": evidence}
