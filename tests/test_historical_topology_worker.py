from __future__ import annotations

import json
from typing import Any

import psycopg
from psycopg.rows import dict_row
import pytest

from faultlens.service_mappings import append_mapping
from test_conversation_http import Harness, runtime_items
from test_tempo_http import TempoFixture
from test_topology import save_evidence, trace_payload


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
