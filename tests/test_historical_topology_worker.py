from __future__ import annotations

import json
import threading
import time
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

from faultlens.service_mappings import append_mapping
from faultlens.topology import append_trace_observation
from test_conversation_http import Harness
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
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "create", "type": "function", "function": {"name": "create_investigation", "arguments": json.dumps({"question": "Why is checkout slow? CURRENT_ANSWER_SENTINEL", "scope": "checkout only"})}}]}}]},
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
        app.worker()
        conversation = app.create()
        assert app.send(conversation, "Why is checkout slow? CURRENT_ANSWER_SENTINEL").status_code == 202
        history = app.history(conversation, "handed_off")
        investigation_id = history["turns"][0]["investigation_id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            threading.Event().wait(0.05)
        assert detail["status"] == "completed_inconclusive", json.dumps(detail) + "\n" + app.log_text()
        request_messages = app.calls[1]["body"]["messages"]
        snapshots = [message["content"] for message in request_messages
                     if message.get("role") == "system" and "Historical service topology" in message.get("content", "")]
        assert len(snapshots) == 1
        snapshot = snapshots[0]
        assert "historical_observations_not_current_evidence" in snapshot
        assert "trace-1" in snapshot and str(evidence_id) in snapshot
        context_data = json.loads(snapshot.split(": ", 1)[1])
        assert context_data["verified_mappings"][0]["service"] == "checkout"
        assert context_data["verified_mappings"][0]["query_identifier"] == "trace-1"
        assert context_data["verified_mappings"][0]["status"] == "verified"
        assert "candidate-only-sentinel" not in snapshot
        assert "CURRENT_ANSWER_SENTINEL" not in snapshot
        assert "current Trace evidence" in snapshot
        assert fixture.calls == []
        assert not app.reply_overflow
    finally:
        fixture.close()
        app.close()
