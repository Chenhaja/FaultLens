"""Verify linked-evidence mapping through the product API and Worker."""
from __future__ import annotations

import psycopg

from test_conversation_http import Harness, app
from test_turn_loki_queries import _observations, _tool_reply, loki


def test_worker_saves_a_mapping_from_an_earlier_handoff_without_requery(app: Harness, loki):
    app.env.update(
        FAULTLENS_LOKI_URL=loki.url, FAULTLENS_LOKI_TIMEOUT_SECONDS="2",
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
    )
    loki.payload = {"status": "success", "data": ["checkout"]}
    question = "Which environment?"
    answer = "The verified checkout mapping is saved."
    mapping_tool = "submit_service_mapping"
    app.replies = [
        _tool_reply(("discover", "loki_discover", {"operation": "label_values", "label": "app"})),
        _tool_reply(("question", "ask_user", {"question": question, "missing_information_significance": "Scope"})),
    ]
    app.start(worker=True)
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    initial = app.send(conversation, "Find the checkout application label")
    assert initial.status_code == 202
    first = app.history(conversation, "handed_off")
    assert first["messages"][-1]["content"] == question
    investigation = first["active_investigation"]
    assert investigation["status"] == "running"
    (_, observation), = _observations(app.calls[1]["body"]["messages"])
    evidence_id, = observation["evidence_ids"]

    batch = _tool_reply(
        ("invalid", mapping_tool, {}),
        ("verified", mapping_tool, {"service": "checkout", "source": "loki", "query_identifier": "app",
                                   "status": "verified", "evidence_id": evidence_id,
                                   "uncertainty": "Deployment scope unknown"}),
    )
    batch["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = "{malformed"
    app.replies.extend([
        batch,
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": answer}}]},
    ])
    next_turn = app.send(conversation, "Production. Save the verified mapping using the earlier observation.")
    assert next_turn.status_code == 202
    final = app.history(conversation, "succeeded")
    assert [turn["id"] for turn in final["turns"]] == [initial.json()["id"], next_turn.json()["id"]]
    assert "result_type" not in final["turns"][-1]  # Only linked results expose this field.
    assert final["turns"][-1].get("investigation_id") is None
    assert final["active_investigation"] == investigation
    assert final["messages"][-1]["content"] == answer
    assert len(app.calls) == 4 and not app.reply_overflow
    assert mapping_tool in {schema["function"]["name"] for schema in app.calls[2]["body"]["tools"]}
    assert loki.calls == ["/loki/api/v1/label/app/values"]
    (bad_id, rejection), (mapping_id, receipt) = _observations(app.calls[3]["body"]["messages"])[-2:]
    assert (bad_id, mapping_id) == ("invalid", "verified")
    assert rejection == {"status": "rejected", "error_code": "invalid_service_mapping_arguments"}
    assert receipt["status"] == "saved" and receipt["mapping_status"] == "verified"
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute(
            "SELECT connection_id, evidence_turn_id::text, evidence_id::text, status, version "
            "FROM service_mapping_versions WHERE id=%s", (receipt["mapping_id"],),
        ).fetchall() == [(loki.url, initial.json()["id"], evidence_id, "verified", 1)]
        assert conn.execute(
            "SELECT call_id,mapping_id::text,error_code FROM turn_service_mapping_receipts "
            "WHERE conversation_id=%s AND turn_id=%s ORDER BY call_id", (conversation, next_turn.json()["id"]),
        ).fetchall() == [("invalid", None, "invalid_service_mapping_arguments"),
                         ("verified", receipt["mapping_id"], None)]
