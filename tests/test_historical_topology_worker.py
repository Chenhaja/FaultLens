from __future__ import annotations

import json
import threading
import time
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
import pytest

from faultlens.service_mappings import append_mapping
from faultlens.topology import append_trace_observation
from test_conversation_http import Harness, app, runtime_items
from test_tempo_http import TempoFixture
from test_topology import save_evidence, trace_payload


def test_worker_request_includes_scoped_historical_topology_separately_from_current_evidence(tmp_path: Any) -> None:
    app = Harness(tmp_path)
    fixture = TempoFixture()
    try:
        app.env.update(
            FAULTLENS_TEMPO_URL=fixture.url,
            FAULTLENS_MAX_INPUT_TOKENS="8192",
            FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
            FAULTLENS_MAX_CONTEXT_BYTES="32768",
            FAULTLENS_MAX_RESPONSE_BYTES="32768",
        )
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "historical context only", "certainty": "inconclusive", "conclusion": "Current relationship not yet verified", "evidence": [], "alternatives": ["other causes"], "gaps": ["need current trace"], "recommendations": ["read current trace within checkout scope"], "risks": ["historical topology is not current evidence"], "recovery_status": "not verified"})}}]}}]},
        ]
        app.start()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
            evidence_id = save_evidence(conn, trace_payload())
            append_trace_observation(
                conn, evidence_id, connection_id=fixture.url, scope=None,
                trigger="manual", reason="test historical topology",
            )
            append_mapping(
                conn, service="checkout", connection_id=fixture.url, scope=None,
                source="tempo", query_identifier="trace-1", status="verified",
                evidence_id=evidence_id, uncertainty="verified historical mapping; scope unknown",
            )
            append_mapping(
                conn, service="checkout", connection_id=fixture.url, scope=None,
                source="tempo", query_identifier="candidate-only-sentinel", status="candidate",
                evidence_id=None, uncertainty="not verified",
            )
            from faultlens.service_mappings import list_mappings
            saved_mappings = list_mappings(conn, connection_id=fixture.url, scope=None)
            assert any(row["status"] == "verified" and row["query_identifier"] == "trace-1"
                       and row["connection_id"] == fixture.url and row["scope"] is None
                       and row["evidence_id"] == evidence_id for row in saved_mappings), saved_mappings
        accepted = app.client.post("/api/investigations", json={
            "submission_id": str(uuid4()), "question": "Why is checkout slow? CURRENT_ANSWER_SENTINEL", "reference_ids": [],
        })
        assert accepted.status_code == 202, accepted.text
        investigation_id = accepted.json()["id"]
        app.worker()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            threading.Event().wait(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\n" + app.log_text()
        request, = app.calls
        snapshots = runtime_items(request["body"], "historical_topology")
        assert len(snapshots) == 1
        snapshot = snapshots[0]
        assert snapshot["source"] == "topology_observations_and_service_mappings"
        context_data = snapshot["data"]
        assert context_data["observations"][0]["trace_id"] == "trace-1"
        assert context_data["observations"][0]["evidence_id"] == str(evidence_id)
        assert context_data["verified_mappings"][0]["service"] == "checkout"
        assert context_data["verified_mappings"][0]["query_identifier"] == "trace-1"
        assert context_data["verified_mappings"][0]["status"] == "verified"
        assert "candidate-only-sentinel" not in json.dumps(snapshot)
        assert "CURRENT_ANSWER_SENTINEL" not in json.dumps(snapshot)
        assert fixture.calls == []
        assert not app.reply_overflow
    finally:
        fixture.close()
        app.close()


def test_legacy_worker_delivers_the_mapping_receipts_for_current_evidence(app: Harness) -> None:
    upstream = TempoFixture()
    try:
        app.env.update(
            FAULTLENS_TEMPO_URL=upstream.url,
            FAULTLENS_MAX_INPUT_TOKENS="16384",
            FAULTLENS_MODEL_CONTEXT_TOKENS="16512",
            FAULTLENS_MAX_CONTEXT_BYTES="32768",
            FAULTLENS_MAX_RESPONSE_BYTES="32768",
        )

        def tool(call_id: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": None, "tool_calls": [{
                    "id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)},
                }],
            }}]}

        def mapping(call_id: str, **overrides: Any) -> dict[str, Any]:
            arguments = {"source": "tempo", "service": "checkout", "query_identifier": "trace-1",
                         "status": "candidate", "uncertainty": "source supplied PRIVATE-749"}
            return tool(call_id, "submit_service_mapping", arguments | overrides)

        def results(body: dict[str, Any]) -> dict[str, Any]:
            return {msg["tool_call_id"]: json.loads(msg["content"]) for msg in body["messages"] if msg["role"] == "tool"}

        def verify(body: dict[str, Any]) -> dict[str, Any]:
            evidence_id, = results(body)["trace"]["evidence_ids"]
            return mapping("verified", status="verified", evidence_id=evidence_id)

        def report(body: dict[str, Any]) -> dict[str, Any]:
            return tool("report", "submit_report", {
                "coverage": "One scoped trace", "certainty": "inconclusive", "conclusion": "Mapping evidence scoped",
                "evidence": results(body)["trace"]["evidence_ids"], "alternatives": ["Other services"],
                "gaps": ["Unknown scope"], "recommendations": ["Check current scope"],
                "risks": ["Partial coverage"], "recovery_status": "unknown",
            })

        app.replies = [mapping("candidate"), tool("trace", "tempo_read_trace", {"trace_id": "trace-1"}),
                       verify, mapping("rejected", status="verified"), report]
        app.start(worker=True)
        response = app.client.post("/api/investigations", json={
            "question": "Identify checkout in this trace", "submission_id": str(uuid4()), "reference_ids": [],
        })
        assert response.status_code == 202, response.text
        investigation_id = response.json()["id"]
        detail = app.independent_detail(investigation_id)
        assert detail["status"] == "completed_inconclusive", detail
        assert len(app.calls) == 5 and not app.reply_overflow
        assert not any(call["tool_name"] == "submit_service_mapping" for call in detail["tool_calls"])
        assert upstream.calls == [("/api/traces/trace-1", {})]
        assert "submit_service_mapping" in {item["function"]["name"] for item in app.calls[0]["body"]["tools"]}
        accepted = results(app.calls[-1]["body"])
        assert accepted["candidate"]["mapping_status"] == "candidate"
        assert accepted["verified"]["mapping_status"] == "verified"
        assert accepted["candidate"]["scope"] == accepted["verified"]["scope"] == "unknown"
        assert accepted["rejected"] == {"status": "rejected", "reason": "evidence or mapping validation failed"}
        assert "PRIVATE-749" not in json.dumps(app.calls) + json.dumps(detail) + app.log_text()
        # These records are private, not part of the legacy public progress contract.
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT call_id,model_round,status,result FROM investigation_tool_calls "
                "WHERE investigation_id=%s AND tool_name='submit_service_mapping' ORDER BY model_round", (investigation_id,),
            ).fetchall() == [("candidate", 1, "succeeded", accepted["candidate"]),
                             ("verified", 3, "succeeded", accepted["verified"]),
                             ("rejected", 4, "failed", accepted["rejected"])]
            assert conn.execute(
                "SELECT id::text,status,scope,evidence_id::text,uncertainty FROM service_mapping_versions "
                "WHERE connection_id=%s AND service='checkout' AND uncertainty LIKE 'source supplied %%' ORDER BY version",
                (upstream.url,),
            ).fetchall() == [(accepted["candidate"]["mapping_id"], "candidate", None, None, "source supplied [REDACTED]"),
                             (accepted["verified"]["mapping_id"], "verified", None, accepted["trace"]["evidence_ids"][0],
                              "source supplied [REDACTED]")]
    finally:
        upstream.close()


def test_legacy_worker_records_mapping_executor_failure_without_borrowing_a_connection(app: Harness) -> None:
    upstream = TempoFixture()
    try:
        app.env.update(FAULTLENS_TEMPO_URL=upstream.url, FAULTLENS_MAX_INPUT_TOKENS="16384",
                       FAULTLENS_MODEL_CONTEXT_TOKENS="16512", FAULTLENS_MAX_CONTEXT_BYTES="32768")
        app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": "mapping", "type": "function", "function": {
                    "name": "submit_service_mapping", "arguments": json.dumps({
                        "source": "loki", "service": "checkout", "query_identifier": "checkout",
                        "status": "candidate", "uncertainty": "No current logs",
                    }),
                },
            }],
        }}]}]
        app.start(worker=True)
        response = app.client.post("/api/investigations", json={
            "question": "Identify the checkout log source", "submission_id": str(uuid4()),
        })
        assert response.status_code == 202, response.text
        investigation_id = response.json()["id"]
        detail = app.independent_detail(investigation_id)
        assert (detail["status"], detail["failure_code"]) == ("failed", "service_mapping_source_unavailable")
        assert len(app.calls) == 1 and not app.reply_overflow
        assert upstream.calls == []
        # Unlike the self-settling controls, executor failure is recorded by admission.
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            assert conn.execute(
                "SELECT state,result FROM investigation_tool_lifecycle "
                "WHERE investigation_id=%s AND model_round=1 AND call_id='mapping'", (investigation_id,),
            ).fetchone() == ("failed", {"status": "failed", "error_code": "tool_execution_failed"})
    finally:
        upstream.close()


@pytest.mark.parametrize("limit", [None, "bytes", "tokens"], ids=["included", "byte-limit", "token-limit"])
def test_conversation_turn_uses_verified_service_mappings_as_context_only(tmp_path: Any, limit: str | None) -> None:
    app = Harness(tmp_path)
    fixture = TempoFixture()
    try:
        app.env.update(
            FAULTLENS_TEMPO_URL=fixture.url,
            FAULTLENS_MAX_INPUT_TOKENS="4096",
            FAULTLENS_MODEL_CONTEXT_TOKENS="4224",
            FAULTLENS_MAX_CONTEXT_BYTES="16384",
        )
        # Keep the baseline request (including the current Tempo and control
        # tool schemas) within both budgets. Only the optional mapping should
        # cross the selected limit; the other limit still admits the mapping.
        if limit == "bytes":
            app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "8192"
        elif limit == "tokens":
            app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "2048"
        uncertainty = "historical <snapshot> PRIVATE-789" if limit is None else "unfit-mapping " * 650
        app.start()
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
            evidence_id = save_evidence(conn, trace_payload())
            for service, connection, scope in (
                ("checkout", fixture.url, None),
                ("different-scope-sentinel", fixture.url, "production"),
                ("unconfigured-connection-sentinel", "http://other-tempo.test", None),
            ):
                append_mapping(
                    conn, service=service, connection_id=connection, scope=scope,
                    source="tempo", query_identifier="trace-1", status="verified",
                    evidence_id=evidence_id, uncertainty=uncertainty,
                )
            append_mapping(
                conn, service="candidate-only-sentinel", connection_id=fixture.url, scope=None,
                source="tempo", query_identifier="not verified", status="candidate",
                evidence_id=None, uncertainty="unverified",
            )
        conversation = app.create()
        assert app.send(conversation, "What is the historical identifier for checkout?").status_code == 202
        app.worker()
        history = app.history(conversation, "succeeded")
        assert history["active_investigation"] is None
        request, = app.calls
        body = request["body"]
        items = runtime_items(body, "verified_service_mappings")
        if limit is None:
            item, = items
            mapping, = item["data"]
            assert mapping == {
                "service": "checkout", "connection_id": fixture.url, "scope": None,
                "source": "tempo", "query_identifier": "trace-1", "status": "verified",
                "evidence_id": str(evidence_id), "recorded_at": mapping["recorded_at"],
                "uncertainty": "historical <snapshot> [REDACTED]",
            }
        else:
            assert items == []
            assert body["messages"][-1]["content"] == "What is the historical identifier for checkout?"
        prompt = json.dumps(body, ensure_ascii=False)
        for excluded in ("different-scope-sentinel", "unconfigured-connection-sentinel",
                         "candidate-only-sentinel", "PRIVATE-789", "<snapshot>"):
            assert excluded not in prompt
        assert not any("trace-1" in msg["content"] for msg in body["messages"] if msg["role"] == "system")
        assert not runtime_items(body, "tcp_tls_authorizations")
        assert not runtime_items(body, "http_health_authorizations")
        assert fixture.calls == [] and not app.reply_overflow
    finally:
        fixture.close()
        app.close()
