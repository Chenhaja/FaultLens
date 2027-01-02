"""Tool progress contract and empty-queue HTTP/worker smoke test."""
from __future__ import annotations

import psycopg

from faultlens.tool_pipeline import user_progress
from test_conversation_http import Harness, ROOT, app
from test_recovery_http import ONCE


def test_user_progress_contract_silences_mechanical_calls_and_exposes_safe_meaningful_steps() -> None:
    before = user_progress("prometheus_query")
    after = user_progress("prometheus_query", {"status": "success", "evidence_ids": ["one", "two"]})
    assert before is not None and before.rationale and before.next_step
    assert after is not None and after.observation == "已取得 2 份观测材料。"
    assert after.next_step
    assert user_progress("prometheus_read_evidence") is None
    assert user_progress("submit_report") is None


def drain(app: Harness) -> None:
    app.worker(ONCE + "\nworker.main()\n")
    assert app.processes[-1].wait(timeout=45) == 0, app.log_text()


def test_latest_schema_starts_http_and_drains_worker_without_model(app: Harness) -> None:
    app.start()
    assert app.client.get("/api/conversations").status_code == 200
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        latest_version = max(int(path.name.split("_", 1)[0]) for path in (ROOT / "migrations").glob("*.sql"))
        assert conn.execute("SELECT version FROM faultlens_schema_version").fetchall() == [(latest_version,)]
    drain(app)
    assert app.calls == []
