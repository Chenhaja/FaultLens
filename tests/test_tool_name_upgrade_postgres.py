"""Real PostgreSQL upgrade coverage; no model or telemetry provider is called."""
from __future__ import annotations

import subprocess
import sys
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
from procrastinate.schema import SchemaManager
import pytest

from test_conversation_http import Harness, ROOT, app


def test_schema_30_upgrade_removes_only_tool_name_gate_and_retains_records(app: Harness) -> None:
    """Build the actual pre-31 schema, then run the deployed migration entrypoint."""
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version(version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            target = int(migration.name.split("_", 1)[0])
            if target > 30:
                break
            conn.execute(migration.read_text(encoding="utf-8"))
            conn.execute("UPDATE faultlens_schema_version SET version=%s", (target,))

    # Enqueue through the public native queue API, without starting a Worker.
    queued = subprocess.run(
        [
            sys.executable,
            "-s",
            "-c",
            "from faultlens.config import Settings; from faultlens.queue import create_queue; "
            "queue, _, task = create_queue(Settings.load()); "
            "\nwith queue.open():\n print(task.defer(investigation_id='migration-test'))",
        ],
        env=app.env,
        cwd=ROOT,
        capture_output=True,
        timeout=20,
    )
    assert queued.returncode == 0, queued.stderr.decode(errors="replace")
    job_id = int(queued.stdout.decode().strip())
    investigation_id, old_id = uuid4(), uuid4()
    old_arguments = {"query": "up", "mode": "instant"}
    old_result = {"status": "success", "evidence_ids": [], "requeried": False}
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(
            "INSERT INTO investigations(id,request_id,request_fingerprint,job_id,status,model_context) "
            "VALUES (%s,%s,'migration-test',%s,'queued','[]'::jsonb)",
            (investigation_id, uuid4(), job_id),
        )
        conn.execute(
            "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
            "VALUES (%s,%s,'old-call','prometheus_query',%s,'succeeded',%s)",
            (old_id, investigation_id, Jsonb(old_arguments), Jsonb(old_result)),
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            with conn.transaction():
                conn.execute(
                    "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                    "VALUES (%s,%s,'new-call','future_domain_lookup','{}'::jsonb,'succeeded','{}'::jsonb)",
                    (uuid4(), investigation_id),
                )

    for _ in range(2):
        upgraded = subprocess.run(
            [sys.executable, "-s", "-m", "faultlens.migrate"],
            env=app.env,
            cwd=ROOT,
            capture_output=True,
            timeout=30,
        )
        assert upgraded.returncode == 0, upgraded.stderr.decode(errors="replace")

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        latest_version = max(int(path.name.split("_", 1)[0]) for path in (ROOT / "migrations").glob("*.sql"))
        assert conn.execute("SELECT version FROM faultlens_schema_version").fetchall() == [(latest_version,)]
        preserved = conn.execute(
            "SELECT id,arguments,status,result FROM investigation_tool_calls "
            "WHERE investigation_id=%s AND call_id=%s",
            (investigation_id, "old-call"),
        ).fetchone()
        assert preserved == (old_id, old_arguments, "succeeded", old_result)
        constraints = conn.execute(
            "SELECT conname FROM pg_constraint "
            "WHERE conrelid='investigation_tool_calls'::regclass AND contype='c'"
        ).fetchall()
        assert ("investigation_tool_calls_tool_name_check",) not in constraints
        assert ("investigation_tool_calls_status_check",) in constraints
        assert ("investigation_tool_calls_model_round_check",) in constraints
        conn.execute(
            "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
            "VALUES (%s,%s,'new-call','future_domain_lookup','{}'::jsonb,'succeeded','{}'::jsonb)",
            (uuid4(), investigation_id),
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            with conn.transaction():
                conn.execute(
                    "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                    "VALUES (%s,%s,'bad-status','future_domain_lookup','{}'::jsonb,'invented','{}'::jsonb)",
                    (uuid4(), investigation_id),
                )
    assert app.calls == []
