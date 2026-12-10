from __future__ import annotations

import asyncio
import os
from pathlib import Path
from uuid import uuid4

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from faultlens.investigation_graph import build_investigation_graph, execution_config

DSN = os.environ.get("FAULTLENS_TEST_DSN", "host=localhost dbname=faultlens_test user=postgres")
os.environ.setdefault("PGPASSFILE", str(Path.home() / ".pgpass"))
if not conninfo_to_dict(DSN).get("dbname", "").endswith("_test"):
    raise ValueError("Graph persistence tests require a dedicated database ending in _test")


def test_investigation_runtime_is_checkpointed_and_resumes_saved_state() -> None:
    calls: list[tuple[str, int]] = []

    async def run_attempt(state: dict[str, object]) -> dict[str, object]:
        calls.append((str(state["investigation_id"]), int(state["job_id"])))
        return {"result": "saved"}

    graph = build_investigation_graph(InMemorySaver(), run_attempt)
    config = execution_config("stable-id")

    async def exercise() -> tuple[dict[str, object], object]:
        first = await graph.ainvoke({"investigation_id": "stable-id", "job_id": 8}, config)
        resumed = await graph.aget_state(config)
        return first, resumed

    first, resumed = asyncio.run(exercise())

    assert first["result"] == "saved"
    assert resumed.values["investigation_id"] == "stable-id"
    assert resumed.values["result"] == "saved"
    assert resumed.next == ()
    assert calls == [("stable-id", 8)]


def test_postgres_checkpointer_persists_graph_state_for_stable_thread() -> None:
    schema = "test_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    dsn = DSN + f" options='-c search_path={schema}'"
    calls: list[tuple[str, int]] = []

    async def run_attempt(state: dict[str, object]) -> dict[str, object]:
        calls.append((str(state["investigation_id"]), int(state["job_id"])))
        return {"result": "saved-in-postgres"}

    async def exercise() -> tuple[dict[str, object], object]:
        async with AsyncPostgresSaver.from_conn_string(dsn) as checkpointer:
            await checkpointer.setup()
            graph = build_investigation_graph(checkpointer, run_attempt)
            config = execution_config("stable-investigation")
            result = await graph.ainvoke(
                {"investigation_id": "stable-investigation", "job_id": 29}, config
            )
            persisted = await graph.aget_state(config)
            return result, persisted

    try:
        result, persisted = asyncio.run(exercise(), loop_factory=asyncio.SelectorEventLoop)
    finally:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))

    assert result["result"] == "saved-in-postgres"
    assert persisted.values["investigation_id"] == "stable-investigation"
    assert persisted.values["job_id"] == 29
    assert persisted.values["result"] == "saved-in-postgres"
    assert persisted.next == ()
    assert calls == [("stable-investigation", 29)]
