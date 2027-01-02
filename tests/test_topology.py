"""Observed topology is tested only through its public append/query boundaries."""
from __future__ import annotations

import subprocess
import sys
from datetime import timezone
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import pytest

from test_conversation_http import Harness, ROOT


@pytest.fixture
def database(tmp_path: Any) -> Any:
    app = Harness(tmp_path)
    try:
        result = subprocess.run([sys.executable, "-s", "-m", "faultlens.migrate"], env=app.env, cwd=ROOT, capture_output=True)
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
            yield conn
    finally:
        app.close()


def trace_payload(callee: str = "database") -> dict[str, Any]:
    return {"source": "http://tempo.test", "data": {"batches": [
        {"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
         "scopeSpans": [{"spans": [{"traceId": "trace-1", "spanId": "root", "startTimeUnixNano": "1700000000000000000", "endTimeUnixNano": "1700000000012000000"}]}]},
        {"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": callee}}]},
         "scopeSpans": [{"spans": [{"traceId": "trace-1", "spanId": "child", "parentSpanId": "root", "startTimeUnixNano": "1700000000001000000", "endTimeUnixNano": "1700000000005000000"}]}]},
    ]}}


def save_evidence(conn: Any, payload: dict[str, Any], *, completeness: str = "complete", target: str = "trace:trace-1") -> Any:
    investigation, call, evidence = uuid4(), uuid4(), uuid4()
    job = conn.execute("INSERT INTO procrastinate_jobs(queue_name,task_name,args) VALUES ('test','test','{}') RETURNING id").fetchone()["id"]
    conn.execute("INSERT INTO investigations(id,turn_id,request_id,request_fingerprint,job_id,status,model_context) VALUES (%s,%s,%s,'test',%s,'running','[]')", (investigation, investigation, uuid4(), job))
    conn.execute("INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) VALUES (%s,%s,'trace','tempo_read_trace','{}','succeeded','{}')", (call, investigation))
    conn.execute("INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,completeness,value) VALUES (%s,%s,%s,'tempo',%s,%s,%s)", (evidence, investigation, call, target, completeness, Jsonb(payload)))
    return evidence


def test_trace_supported_service_relation_is_reusable_with_provenance(database: Any) -> None:
    from faultlens.topology import append_trace_observation, query_observations

    evidence = save_evidence(database, trace_payload())
    observation = append_trace_observation(database, evidence, connection_id="http://tempo.test", scope="production", trigger="investigation", reason="trace_read")
    rows = query_observations(database, connection_id="http://tempo.test", scope="production")
    assert len(rows) == 1
    row = rows[0]
    assert row["id"] == observation
    assert row["evidence_id"] == evidence
    assert row["connection_id"] == "http://tempo.test" and row["scope"] == "production"
    assert row["source"] == "tempo" and row["trigger"] == "investigation" and row["reason"] == "trace_read"
    assert row["completeness"] == "complete"
    assert row["edges"] == [{"caller": "checkout", "callee": "database", "trace_id": "trace-1", "caller_span_id": "root", "callee_span_id": "child"}]
    assert row["observed_start"].astimezone(timezone.utc).isoformat() == "2023-11-14T22:13:20+00:00"
    assert row["observed_end"].astimezone(timezone.utc).isoformat() == "2023-11-14T22:13:20.012000+00:00"
    assert row["absence"] == "unknown"
    assert query_observations(database, connection_id="http://tempo.test", scope="staging") == []


def test_ambiguous_span_identity_cannot_create_verified_relation(database: Any) -> None:
    from faultlens.topology import append_trace_observation, query_observations

    payload = trace_payload()
    conflicting = trace_payload("payments")["data"]["batches"][1]
    payload["data"]["batches"].append(conflicting)
    evidence = save_evidence(database, payload)
    append_trace_observation(database, evidence, connection_id="tempo", scope=None, trigger="manual", reason="refresh")
    row = query_observations(database, connection_id="tempo", scope=None)[0]
    assert row["edges"] == []
    assert "ambiguous_span_identity" in row["limitations"]
    assert "unknown_scope" in row["limitations"]


def test_unresolved_endpoint_and_partial_trace_remain_visible_without_negative_facts(database: Any) -> None:
    from faultlens.topology import append_trace_observation, query_observations

    payload = trace_payload()
    payload["data"]["batches"][0]["scopeSpans"][0]["spans"].clear()
    evidence = save_evidence(database, payload, completeness="partial")
    append_trace_observation(database, evidence, connection_id="tempo", scope="production", trigger="investigation", reason="trace_read")
    row = query_observations(database, connection_id="tempo", scope="production")[0]
    assert row["edges"] == []
    assert "unresolved_endpoint" in row["limitations"]
    assert "trace_partial" in row["limitations"]
    assert row["absence"] == "unknown"


def test_repeated_conflicting_trace_observations_are_both_retained(database: Any) -> None:
    from faultlens.topology import append_trace_observation, query_observations

    first = save_evidence(database, trace_payload("database"))
    second = save_evidence(database, trace_payload("payments"))
    for evidence in (first, second):
        append_trace_observation(database, evidence, connection_id="tempo", scope="production", trigger="scheduled", reason="refresh")
    rows = query_observations(database, connection_id="tempo", scope="production")
    assert len(rows) == 2
    assert {row["edges"][0]["callee"] for row in rows} == {"database", "payments"}
    assert {row["evidence_id"] for row in rows} == {first, second}
