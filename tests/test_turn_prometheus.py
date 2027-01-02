"""Claimed Turns use only the configured Prometheus source."""
from __future__ import annotations

import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
from threading import local
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from procrastinate import App
from procrastinate.jobs import Status
from psycopg.types.json import Jsonb

from faultlens import bootstrap, loki as loki_adapter, prometheus as prometheus_adapter, supervisor, tempo as tempo_adapter, worker
from faultlens.api import create_app
from faultlens.bootstrap import assemble_claimed_turn, complete_conversation
from faultlens.config import Settings
from faultlens.conversations import cancel_turn, history
from faultlens.harness import run_turn
from faultlens.investigation_view import canonical_investigation_detail
from faultlens.model import ModelFailure
from faultlens.persistence.postgres.conversation_repository import deliver_turn
from faultlens.react_loop import AgentRunResult, AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_pipeline import ToolWalEventKind
from faultlens.tool_registry import ExecutionMode, build_default_registry
from faultlens.topology_refresh_background import BackgroundTopologyRefresh
from test_conversation_http import Harness, app, runtime_items, stream_reply
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings
from test_prometheus_http import PrometheusFixture, configure_conversation_metric
from test_turn_loki_queries import loki
from test_turn_recovery import _Interrupted, _assembled, _claimed_turn, _replace_owner
from test_turn_tempo_search import tempo


REPORT = {"choices": [{"finish_reason": "stop", "message": {
    "role": "assistant", "content": "Reviewed the bounded Prometheus observation.",
}}]}
PROMETHEUS_TOOLS = {
    "ask_user", "read_context_message", "submit_service_mapping",
    "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
}


@pytest.fixture(scope="module")
def evidence_tokenizer():
    default = Path(__file__).resolve().parents[1] / ".local" / "deepseek-v41"
    return load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(default)))


@pytest.fixture
def prometheus():
    source = PrometheusFixture()
    try:
        yield source
    finally:
        source.close()


def _batch(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
        for call_id, name, arguments in calls
    ]}}]}


def _claimed(pool, complete, *, conversation_id=None, worker_run_id=None, topology_refresh=None, **options):
    conversation, _, turn = _seed_turn(pool, conversation_id)
    attempt, worker = uuid4(), worker_run_id or uuid4()
    with pool.connection() as conn:
        if worker_run_id is None:
            conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    defaults = dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(),
        sensitive_fields=("private_field",), sensitive_patterns=(), model_name="fixture-model", thinking="disabled",
        max_output_tokens=128, max_context=65_536, max_input_tokens=8192, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda _: 100),
        prometheus_url=None, prometheus_username=None, prometheus_password=None, prometheus_bearer_token=None,
        prometheus_timeout=1, prometheus_max_response=2048, prometheus_max_points=10,
        tempo_url=None, loki_url=None, allow_egress=True, allow_insecure_monitoring_http=False,
    )
    settings = SimpleNamespace(**(defaults | options))
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=complete, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
        topology_refresh=topology_refresh,
    )


def _tool_results(messages):
    return [(message["tool_call_id"], json.loads(message["content"]))
            for message in messages if message["role"] == "tool"]


def test_claimed_turn_commits_sanitized_prometheus_discovery_before_model_delivery(delivery_db, prometheus):
    simulated_token = uuid4().hex
    prometheus.payload = {"status": "success", "data": [{
        "job": "api", "private_field": "fixture field", "echoed_token": simulated_token,
    }]}
    search = {"operation": "series", "match": ['{job="api"}'],
              "start": "2023-11-14T22:13:20Z", "end": "2023-11-14T22:14:20Z"}
    calls = []

    async def complete(_settings, messages, *, tools):
        calls.append(messages)
        if len(calls) == 1:
            assert {schema["function"]["name"] for schema in tools} == PROMETHEUS_TOOLS
            return _batch(("discover", "prometheus_discover", search))
        assert len(calls) == 2
        (call_id, observed), = _tool_results(messages)
        assert call_id == "discover" and observed["status"] == "success"
        assert observed["completeness"] == "complete" and observed["requeried"] is True
        assert observed["data"]["data"] == [{
            "job": "api", "private_field": "[REDACTED]", "echoed_token": "[REDACTED]",
        }]
        evidence_id, = observed["evidence_ids"]
        assert _row(delivery_db, "SELECT id,source,target,connection_id,model_turn,call_id,observed_start,"
                                "observed_end,value,sensitive_processed FROM turn_evidence WHERE turn_id=%s",
                    (turn.turn_id,)) == {
            "id": UUID(evidence_id), "source": "prometheus", "target": "series", "connection_id": prometheus.url,
            "model_turn": 1, "call_id": "discover", "value": observed["data"], "sensitive_processed": True,
            "observed_start": datetime.fromisoformat(search["start"]),
            "observed_end": datetime.fromisoformat(search["end"]),
        }
        return REPORT

    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url, prometheus_bearer_token=simulated_token)
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.REPORT, result.error_code
    assert prometheus.calls == ["/api/v1/series?start=1700000000.000&end=1700000060.000&match%5B%5D=%7Bjob%3D%22api%22%7D"]
    assert prometheus.authorizations == ["Bearer " + simulated_token]


QUERY = {"query": "up", "mode": "range", "start": "2023-11-14T22:13:20Z",
         "end": "2023-11-14T22:14:20Z", "step_seconds": 15}
LABELS = {"operation": "label_names"}
QUERY_PATH = "/api/v1/query_range?query=up&start=1700000000.000&end=1700000060.000&step=15s"
LABELS_PATH = "/api/v1/labels"
SERIES = {"operation": "series", "match": ['{job="api"}']}
WINDOW = {"start": QUERY["start"], "end": QUERY["end"]}


def _run_batch(pool, batch, **settings):
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append((messages, {schema["function"]["name"] for schema in tools}))
        assert len(requests) <= 2
        return batch if len(requests) == 1 else REPORT

    turn = _claimed(pool, complete, **settings)
    return turn, asyncio.run(run_turn(turn)), requests


def test_claimed_turn_delivers_rejected_arguments_and_valid_observation_in_model_order(
    delivery_db, prometheus, evidence_tokenizer, monkeypatch,
):
    simulated_secret = "fixture-private-value"
    malformed_marker = "do-not-retain-malformed-text"
    prometheus.payload = {"status": "success", "data": [{"job": "api", "private_field": simulated_secret}]}
    batch = _batch(
        ("syntax", "prometheus_discover", {}), ("observe", "prometheus_discover", SERIES),
        ("array", "prometheus_discover", [malformed_marker]),
        ("schema", "read_context_message", {"message_id": simulated_secret, "offset": "0"}),
    )
    batch["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = '{"query":"' + malformed_marker
    replies = iter([stream_reply(batch), stream_reply(REPORT)])
    requests = []

    def model(request):
        assert request.url.host == "model.invalid"
        requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(next(replies)))

    original = httpx.AsyncClient
    monkeypatch.setattr("faultlens.model.httpx.AsyncClient", lambda **opts: original(
        transport=httpx.MockTransport(model), **opts,
    ))
    turn = _claimed(
        delivery_db, complete_conversation, prometheus_url=prometheus.url, model_name="deepseek-flash",
        token_counter=evidence_tokenizer, model_url="https://model.invalid/chat/completions", model_timeout=1,
        model_context_tokens=8320, max_context=65_536, max_response=16_384, sensitive_secrets=(simulated_secret,),
    )
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.REPORT, result.error_code
    assert len(requests) == 2 and prometheus.calls == ["/api/v1/series?match%5B%5D=%7Bjob%3D%22api%22%7D"]
    results = _tool_results(requests[1]["messages"])
    assert [call_id for call_id, _ in results] == ["syntax", "observe", "array", "schema"]
    bad_observation = {"status": "failed", "error_code": "invalid_observation_arguments",
                       "evidence_ids": [], "requeried": False}
    assert results[0][1] == results[2][1] == bad_observation
    assert results[1][1]["status"] == "success"
    assert results[1][1]["data"]["data"] == [{"job": "api", "private_field": "[REDACTED]"}]
    assert results[3][1] == {"status": "failed", "error_code": "invalid_arguments"}
    with delivery_db.connection() as conn:
        wal = conn.execute("SELECT call_id,status,arguments,result FROM investigation_tool_calls "
                           "WHERE turn_id=%s ORDER BY call_index", (turn.turn_id,)).fetchall()
        checkpoint = conn.execute("SELECT turn_checkpoint FROM turns WHERE id=%s", (turn.turn_id,)).fetchone()
    assert [(row["call_id"], row["status"], row["result"]) for row in wal] == [
        (call_id, "completed" if call_id == "observe" else "failed", outcome) for call_id, outcome in results
    ]
    assert wal[1]["arguments"] == SERIES
    for payload in (requests[1], wal, checkpoint):
        encoded = json.dumps(payload)
        assert simulated_secret not in encoded and malformed_marker not in encoded


@pytest.mark.parametrize("arguments", ["{malformed", '{"question":" ","missing_information_significance":"scope"}', "{}"])
def test_claimed_turn_returns_invalid_ask_user_to_model_without_creating_a_handoff(
    delivery_db, evidence_tokenizer, arguments,
):
    batch = _batch(("question", "ask_user", {}))
    batch["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] = arguments
    turn, result, requests = _run_batch(
        delivery_db, batch, model_name="deepseek-flash", token_counter=evidence_tokenizer,
    )
    assert result.status is AgentRunStatus.NONE and result.question_receipt is None
    assert len(requests) == 2
    assert _tool_results(requests[1][0]) == [("question", {"status": "failed", "error_code": "invalid_arguments"})]
    assert _row(delivery_db, "SELECT status,investigation_id FROM turns WHERE id=%s", (turn.turn_id,)) == {
        "status": "succeeded", "investigation_id": None,
    }


@pytest.mark.parametrize("violation", ["duplicate-id", "missing-id", "unknown-tool", "mixed-ask-user"])
def test_claimed_turn_rejects_unrecoverable_tool_batches_before_any_execution(
    delivery_db, prometheus, evidence_tokenizer, violation,
):
    name = {"unknown-tool": "tcp_tls_check", "mixed-ask-user": "ask_user"}.get(violation, "prometheus_discover")
    batch = _batch(("observe", "prometheus_discover", LABELS), ("unadmitted", name, LABELS))
    second = batch["choices"][0]["message"]["tool_calls"][1]
    if violation == "duplicate-id":
        second["id"] = "observe"
    if violation == "missing-id":
        del second["id"]
    turn, result, requests = _run_batch(
        delivery_db, batch, prometheus_url=prometheus.url, model_name="deepseek-flash", token_counter=evidence_tokenizer,
    )
    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == {"unknown-tool": "unsupported_tool_call", "mixed-ask-user": "invalid_tool_arguments"}.get(
        violation, "invalid_model_response",
    )
    assert len(requests) == 1 and not prometheus.calls
    assert _row(delivery_db, "SELECT call_id FROM investigation_tool_calls WHERE turn_id=%s", (turn.turn_id,)) is None


def _wait_for_topology(dispatcher):
    # Background refresh has no production drain; synchronize on its in-process slot.
    assert dispatcher._slot.acquire(timeout=5)
    dispatcher._slot.release()


def _reject_evidence_insert(pool):
    with pool.connection() as conn:
        conn.execute("""
            CREATE FUNCTION fixture_reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'fixture snapshot storage failed'; END $$
        """)
        conn.execute("""
            CREATE TRIGGER fixture_reject_snapshot BEFORE INSERT ON turn_evidence
            FOR EACH ROW WHEN (NEW.call_id = 'transient') EXECUTE FUNCTION fixture_reject_snapshot()
        """)


def test_authenticated_investigation_evidence_only_reads_retained_linked_snapshots(
    delivery_db, prometheus, evidence_tokenizer, monkeypatch,
):
    prometheus.payload = {"status": "success", "data": {"resultType": "matrix", "result": [
        {"metric": {"job": "api", "private_field": "capture-secret", "label": "read-secret"},
         "values": [[1700000000, "42"]]},
    ]}, "warnings": ["read-secret"]}
    selector = 'up{job="selector-marker"}'
    options = dict(prometheus_url=prometheus.url, token_counter=evidence_tokenizer, model_name="deepseek-flash")
    origin_requests = []

    async def open_investigation(_settings, messages, *, tools):
        origin_requests.append(messages)
        if len(origin_requests) == 1:
            return _batch(("observe", "prometheus_query", {**QUERY, "query": selector}))
        assert len(origin_requests) == 2
        return _batch(("clarify", "ask_user", {
            "question": "Which region?", "missing_information_significance": "Determines scope",
        }))

    turn = _claimed(delivery_db, open_investigation, **options)
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.HANDOFF
    observed = dict(_tool_results(origin_requests[1]))["observe"]
    evidence_id, = observed["evidence_ids"]
    conversation = UUID(turn.conversation_id)
    investigation_id = history(delivery_db, conversation)["active_investigation"]["id"]
    prometheus.payload = {"status": "success", "data": ["job"]}
    _, result, followup_requests = _run_batch(
        delivery_db, _batch(("discover", "prometheus_discover", LABELS)), conversation_id=conversation,
        worker_run_id=UUID(turn.worker_run_id), **options,
    )
    assert result.status is AgentRunStatus.REPORT
    delivered = history(delivery_db, conversation)["turns"]
    assert len(delivered) == 2 and delivered[-1]["investigation_id"] == investigation_id
    followup_id, = dict(_tool_results(followup_requests[1][0]))["discover"]["evidence_ids"]
    _, unlinked_message, unlinked = _seed_turn(delivery_db, conversation)
    deliver_turn(delivery_db, conversation, unlinked, [], AgentRunResult(AgentRunStatus.NONE, report="Ordinary answer"))
    foreign_conversation, _, foreign = _seed_turn(delivery_db)
    # Even a public report in another Investigation does not authorize the same ID here.
    foreign_investigation = deliver_turn(delivery_db, foreign_conversation, foreign, [],
                                         AgentRunResult(AgentRunStatus.REPORT, report="Other report"))
    _, _, legacy_followup = _seed_turn(delivery_db, conversation)
    legacy, legacy_call, legacy_id = uuid4(), uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO investigations(id,turn_id,conversation_id,source_message_id,source_turn_id,status,model_context) "
                     "VALUES (%s,%s,%s,%s,%s,'running','[]')",
                     (legacy, unlinked, turn.conversation_id, unlinked_message, unlinked))
        # A later link does not make a legacy Investigation's origin canonical.
        conn.execute("INSERT INTO investigation_turns(investigation_id,conversation_id,turn_id,result_type) "
                     "VALUES (%s,%s,%s,'failed')", (legacy, turn.conversation_id, legacy_followup))
        conn.execute("INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                     "VALUES (%s,%s,'legacy','query','{}','succeeded','{}')", (legacy_call, legacy))
        conn.execute("INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,query,completeness,value) "
                     "VALUES (%s,%s,%s,'prometheus','legacy-target','legacy-query','complete',%s)",
                     (legacy_id, legacy, legacy_call, Jsonb({"legacy": "unchanged"})))
        other_ids = [uuid4() for _ in range(5)]
        for other_id, owner, source, target in zip(
            other_ids, (unlinked, foreign, legacy_followup, UUID(turn.turn_id), UUID(turn.turn_id)),
            ("prometheus", "prometheus", "prometheus", "http_health", "prometheus"),
            ("query", "query", "query", "health", "internal-record"), strict=True,
        ):
            conn.execute("INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,completeness,value) "
                         "SELECT %s,conversation_id,id,1,'internal',%s,%s,'complete',%s FROM turns WHERE id=%s",
                         (other_id, source, target, Jsonb({"status": "success", "data": ["other evidence"]}), owner))

    settings = SimpleNamespace(
        dsn=delivery_db.conninfo, auth_user="fixture", auth_password="fixture", origins=("http://testserver",),
        model_key="", sensitive_secrets=("read-secret",), sensitive_fields=("private_field",), sensitive_patterns=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    root = f"/api/investigations/{investigation_id}"
    endpoint = f"{root}/evidence/{evidence_id}"
    with TestClient(create_app()) as client:
        assert [client.get(path).status_code for path in (root, f"{root}/evidence", endpoint)] == [401, 401, 401]
        client.auth = (settings.auth_user, settings.auth_password)
        response = client.get(root)
        assert response.status_code == 200
        index = client.get(f"{root}/evidence")
        assert index.status_code == 200
        assert response.json()["evidence"] == index.json()["evidence"]
        cards = {card["id"]: card for card in index.json()["evidence"]}
        assert set(cards) == {evidence_id, followup_id}
        card = cards[evidence_id]
        assert card["source"] == "prometheus" and card["target"] == "query"
        followup = client.get(f"{root}/evidence/{followup_id}")
        assert followup.status_code == 200 and followup.json()["value"]["data"] == ["job"]
        assert card["available"] is True and card["unavailable_reason"] is None
        assert card["query"] is None and card["warnings"] == ["[REDACTED]"] and "value" not in card

        snapshot = client.get(endpoint)
        assert snapshot.status_code == 200
        body = snapshot.json()
        assert set(body) == set(card) - {"available", "unavailable_reason"} | {"investigation_id", "value"}
        assert body["value"]["data"]["result"] == [{
            "metric": {"job": "api", "private_field": "[REDACTED]", "label": "[REDACTED]"},
            "values": [[1700000000, "42"]],
        }]
        for forbidden in (selector, "selector-marker", "capture-secret", "read-secret", prometheus.url,
                          "connection_id", "recovery_receipt", "call_id"):
            assert forbidden not in snapshot.text
        for other_id in other_ids:
            assert client.get(f"{root}/evidence/{other_id}").status_code == 404
        assert client.get(f"/api/investigations/{foreign_investigation}/evidence/{evidence_id}").status_code == 404
        legacy_path = f"/api/investigations/{legacy}/evidence"
        assert [item["id"] for item in client.get(legacy_path).json()["evidence"]] == [str(legacy_id)]
        assert client.get(f"{legacy_path}/{other_ids[2]}").status_code == 404
        old = client.get(f"{legacy_path}/{legacy_id}").json()
        assert old["query"] == "legacy-query" and old["value"] == {"legacy": "unchanged"}

        with delivery_db.connection() as conn:
            conn.execute("UPDATE turn_evidence SET executed_at=now()-interval '2 hours' WHERE id=%s", (evidence_id,))
        expired = client.get(endpoint)
        assert expired.status_code == 410 and expired.json() == {"detail": "证据已清理：超过配置保留期限"}
        with delivery_db.connection() as conn:
            # The durable retirement still applies if the configured age limit grows.
            conn.execute("UPDATE turn_evidence SET executed_at=now() WHERE id=%s", (evidence_id,))
            conn.execute("INSERT INTO turn_evidence_retired(id,reason) VALUES (%s,'capacity') "
                         "ON CONFLICT (id) DO UPDATE SET reason=excluded.reason", (evidence_id,))
        retired = client.get(endpoint)
        assert retired.status_code == 410 and retired.json() == {"detail": "证据已清理：超过配置保留容量"}
        after = {card["id"]: card for card in client.get(root).json()["evidence"]}
        tombstone = after[evidence_id]
        assert after[followup_id] == cards[followup_id]
        assert tombstone["source"] is None and tombstone["warnings"] == []
        assert tombstone["available"] is False and tombstone["unavailable_reason"] == "capacity"
        assert client.get(f"/api/investigations/{foreign_investigation}/evidence/{evidence_id}").status_code == 404
        assert body["value"]["data"]["result"][0]["values"][0][1] not in retired.text
    assert len(prometheus.calls) == len(origin_requests) == len(followup_requests) == 2


def test_claimed_snapshot_write_failure_is_live_only_and_preserves_sibling_report(
    delivery_db, prometheus, evidence_tokenizer, monkeypatch,
):
    marker = "not-retained-fixture-series"
    payloads = {
        "/api/v1/series": [{"service_name": marker, "private_field": "fixture redaction input"}],
        "/api/v1/labels": ["job"],
    }
    current = local()
    prometheus.on_request = lambda path: setattr(current, "path", path.partition("?")[0])
    prometheus.reply = lambda: (200, {"status": "success", "data": payloads[current.path]})
    _reject_evidence_insert(delivery_db)
    requests = []
    report = "Reviewed a retained label list and a non-retrievable observation; attribution remains uncertain."

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) == 1:
            return _batch(("transient", "prometheus_discover", {**SERIES, **WINDOW}),
                          ("retained", "prometheus_discover", LABELS))
        results = dict(_tool_results(messages))
        if len(requests) == 2:
            assert list(results) == ["transient", "retained"]
            transient = results["transient"]
            assert transient["status"] == "temporary" and transient["persistence"] == "not_persisted"
            assert transient["reloadable"] is False and transient["evidence_ids"] == []
            assert transient["data"]["data"] == [{"service_name": marker, "private_field": "[REDACTED]"}]
            assert any(message["role"] == "system" and "Do not quote" in message["content"] for message in messages)
            assert results["retained"]["status"] == "success" and results["retained"]["data"]["data"] == ["job"]
            assert len(results["retained"]["evidence_ids"]) == 1
            return _batch(("verify", "submit_service_mapping", {
                "service": "fixture-service", "source": "prometheus", "query_identifier": "series",
                "status": "verified", "uncertainty": "No retained reference.",
            }))
        assert len(requests) == 3 and results["verify"]["status"] == "rejected"
        assert marker not in json.dumps(messages)
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]}

    dispatcher = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url, topology_refresh=dispatcher,
                    model_name="deepseek-flash", token_counter=evidence_tokenizer, max_context=32768)
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.REPORT, result.error_code
    assert len(requests) == 3
    assert sorted(path.partition("?")[0] for path in prometheus.calls) == ["/api/v1/labels", "/api/v1/series"]
    _wait_for_topology(dispatcher)

    retained_id, = dict(_tool_results(requests[1]))["retained"]["evidence_ids"]
    with delivery_db.connection() as conn:
        assert conn.execute("SELECT id::text,call_id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)).fetchall() == [
            {"id": retained_id, "call_id": "retained"},
        ]
        wal = conn.execute("SELECT call_id,result FROM investigation_tool_calls WHERE turn_id=%s ORDER BY model_turn,call_index",
                           (turn.turn_id,)).fetchall()
        checkpoint = conn.execute("SELECT turn_checkpoint,recovery_frontier FROM turns WHERE id=%s", (turn.turn_id,)).fetchone()
        assert conn.execute("SELECT id FROM service_mapping_versions").fetchone() is None
    durable = wal[0]["result"]
    assert wal[0]["call_id"] == "transient" and durable["persistence"] == "not_persisted"
    assert durable["evidence_ids"] == [] and durable["reloadable"] is False and not durable.get("data")
    assert dict(_tool_results(checkpoint["turn_checkpoint"]))["transient"] == durable
    api_settings = SimpleNamespace(
        dsn=delivery_db.conninfo, auth_user="fixture", auth_password="fixture", origins=("http://testserver",),
        model_key="", sensitive_secrets=(), sensitive_fields=(), sensitive_patterns=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
    )
    monkeypatch.setattr(Settings, "load", lambda: api_settings)
    with TestClient(create_app()) as client:
        client.auth = (api_settings.auth_user, api_settings.auth_password)
        response = client.get(f"/api/conversations/{turn.conversation_id}")
        assert response.status_code == 200
        past = response.json()
        delivered, = past["turns"]
        response = client.get(f"/api/investigations/{delivered['investigation_id']}")
        assert response.status_code == 200
        investigation = response.json()
    assert investigation["report"] == past["messages"][-1]["content"] == report
    retained, = investigation["evidence"]
    assert retained["id"] == retained_id and retained["target"] == "label_names" and retained["available"]
    assert checkpoint["recovery_frontier"] is None
    assert marker not in json.dumps([wal, checkpoint, past, investigation], default=str)


@pytest.mark.parametrize("loss", ["selection", "claim", "cancellation"])
def test_claimed_transient_snapshot_cannot_cross_lost_admission(delivery_db, prometheus, loss):
    marker = "transient-not-admitted"
    prometheus.payload = {"status": "success", "data": [marker]}
    _reject_evidence_insert(delivery_db)
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        assert len(requests) == 1, "lost admission must not start a second model request"
        return _batch(("transient", "prometheus_discover", LABELS))

    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url)
    recorder = turn.tool_wal

    async def lose_admission_after_tool_end(event):
        await recorder(event)
        if event.kind is not ToolWalEventKind.END:
            return
        if loss == "cancellation":
            assert cancel_turn(delivery_db, UUID(turn.conversation_id), UUID(turn.turn_id))["status"] == "cancelling"
        else:
            with delivery_db.connection() as conn:
                if loss == "claim":
                    conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
                else:
                    investigation_id = uuid4()
                    conn.execute(
                        "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,"
                        "request_id,job_id,status,model_context) SELECT %s,conversation_id,user_message_id,id,id,"
                        "%s,job_id,'queued','[]'::jsonb FROM turns WHERE id=%s",
                        (investigation_id, uuid4(), turn.turn_id),
                    )
                    conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s",
                                 (investigation_id, turn.conversation_id))

    turn.tool_wal = lose_admission_after_tool_end
    if loss == "cancellation":
        with pytest.raises(ModelFailure, match="context_cancelled"):
            asyncio.run(run_turn(turn))
    elif loss == "claim":
        with pytest.raises(RuntimeError):
            asyncio.run(run_turn(turn))
    else:
        assert asyncio.run(run_turn(turn)).error_code == "observation_not_allowed"
    wal = _row(delivery_db, "SELECT result FROM investigation_tool_calls WHERE turn_id=%s", (turn.turn_id,))
    assert wal["result"]["persistence"] == "not_persisted" and marker not in json.dumps(wal)
    assert len(requests) == 1 and prometheus.calls == [LABELS_PATH]


def test_claimed_snapshot_failure_drops_payload_that_exceeds_model_token_budget(delivery_db, prometheus, evidence_tokenizer):
    marker = "bounded-temporary-marker"
    prometheus.payload = {"status": "success", "data": [f"{marker}-{index}" for index in range(450)]}
    _reject_evidence_insert(delivery_db)
    turn, result, requests = _run_batch(
        delivery_db, _batch(("transient", "prometheus_discover", LABELS)), prometheus_url=prometheus.url,
        model_name="deepseek-flash", token_counter=evidence_tokenizer, max_context=65536,
        prometheus_max_response=32768, max_input_tokens=3200,
    )
    assert result.status is AgentRunStatus.REPORT, result.error_code
    assert len(requests) == 2 and prometheus.calls == [LABELS_PATH]
    observed = dict(_tool_results(requests[1][0]))["transient"]
    assert observed["persistence"] == "not_persisted" and not observed.get("data")
    assert marker not in json.dumps(requests[1][0])
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def test_claimed_temporary_snapshot_can_reach_the_final_no_tools_request(delivery_db, prometheus, evidence_tokenizer):
    _reject_evidence_insert(delivery_db)
    marker = "terminal-fixture-observation"
    prometheus.payload = {"status": "success", "data": [marker]}
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) < 29:
            return _batch((f"invalid-{len(requests)}", "prometheus_discover", {"operation": "invalid"}))
        if len(requests) == 29:
            return _batch(("transient", "prometheus_discover", LABELS))
        assert len(requests) == 30 and tools == []
        return REPORT

    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url, model_name="deepseek-flash",
                    token_counter=evidence_tokenizer, max_context=32768)
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    final_history, = runtime_items({"messages": requests[-1]}, "turn_tool_history")
    observed = dict(_tool_results(final_history["data"]))["transient"]
    assert observed["data"]["data"] == [marker] and observed["evidence_ids"] == []
    assert prometheus.calls == [LABELS_PATH]


def test_claimed_recovery_reuses_only_snapshot_failure_metadata_without_reread(delivery_db, prometheus, evidence_tokenizer):
    marker = "not-reloadable-fixture-metric"
    prometheus.payload = {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"job": marker}, "value": [1700000000, "1"]},
    ]}}
    _reject_evidence_insert(delivery_db)
    claim = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _batch(("transient", "prometheus_query", {"mode": "instant", "query": "up"}))

    original = _assembled(delivery_db, claim, evidence_tokenizer, initial,
                          prometheus_url=prometheus.url, prometheus_bearer_token=None)
    recorder = original.tool_wal

    async def stop_after_durable_tool_end(event):
        await recorder(event)
        if event.kind is ToolWalEventKind.END:
            raise _Interrupted

    original.tool_wal = stop_after_durable_tool_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(original))
    frontier = _row(delivery_db, "SELECT recovery_frontier FROM turns WHERE id=%s", (original.turn_id,))["recovery_frontier"]
    assert frontier["committed_evidence_ids"] == [] and marker not in json.dumps(frontier)

    async def complete(_settings, messages, *, tools):
        (call_id, observed), = _tool_results(messages)
        assert call_id == "transient" and observed["persistence"] == "not_persisted"
        assert observed["evidence_ids"] == [] and not observed.get("data") and marker not in json.dumps(messages)
        return REPORT

    replacement = _assembled(delivery_db, _replace_owner(delivery_db, claim), evidence_tokenizer, complete,
                             recovering=True, prometheus_url=prometheus.url, prometheus_bearer_token=None)
    assert asyncio.run(run_turn(replacement)).status is AgentRunStatus.REPORT
    assert prometheus.calls == ["/api/v1/query?query=up"]


def test_claimed_recovery_does_not_resume_after_snapshot_commit_outcome_unknown(
    delivery_db, prometheus, evidence_tokenizer,
):
    with delivery_db.connection() as conn:
        conn.execute("""
            CREATE FUNCTION fixture_unknown_snapshot_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'fixture unknown commit outcome' USING ERRCODE = '40003'; END $$
        """)
        conn.execute("""
            CREATE CONSTRAINT TRIGGER fixture_unknown_snapshot_commit AFTER INSERT ON turn_evidence
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_unknown_snapshot_commit()
        """)

    claim = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _batch(("metric", "prometheus_query", {"mode": "instant", "query": "up"}))

    original = _assembled(delivery_db, claim, evidence_tokenizer, initial, prometheus_url=prometheus.url)
    recorder = original.tool_wal

    async def stop_after_durable_tool_end(event):
        await recorder(event)
        if event.kind is ToolWalEventKind.END:
            assert event.result == {"status": "failed", "error_code": "tool_execution_failed"}
            raise _Interrupted

    original.tool_wal = stop_after_durable_tool_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(original))
    assert prometheus.calls == ["/api/v1/query?query=up"]

    async def forbidden_model(*args, **kwargs):
        pytest.fail("recovery promoted a fatal infrastructure failure to a model-visible tool result")

    replacement = _assembled(delivery_db, _replace_owner(delivery_db, claim), evidence_tokenizer, forbidden_model,
                             recovering=True, prometheus_url=prometheus.url)
    result = asyncio.run(run_turn(replacement))
    assert result.error_code == "turn_recovery_unproven"
    assert prometheus.calls == ["/api/v1/query?query=up"]
    recovered, = history(delivery_db, claim[0])["turns"]
    assert recovered["id"] == claim[1] and recovered["status"] == "failed"
    assert recovered["assistant_message_id"] is None and recovered["investigation_id"] is None


def test_claimed_timed_series_derives_only_candidates_from_committed_evidence(delivery_db, prometheus):
    prometheus.payload = {"status": "success", "data": [
        {"service_name": "checkout", "job": "raw-series-marker"},
        {"service_name": "checkout"},
        {"service_name": "payments"},
        {"service_name": "invalid selector{}"},
        {"service_name": ["not-an-identifier"]},
    ]}
    dispatcher = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
    series = {**SERIES, **WINDOW}
    turn, result, requests = _run_batch(
        delivery_db, _batch(("series", "prometheus_discover", series)),
        prometheus_url=prometheus.url, topology_refresh=dispatcher,
    )
    assert result.status is AgentRunStatus.REPORT and len(requests) == 2
    (call_id, observed), = _tool_results(requests[1][0])
    assert call_id == "series" and observed["status"] == "success"
    evidence_id, = observed["evidence_ids"]

    _wait_for_topology(dispatcher)
    with delivery_db.connection() as conn:
        assert conn.execute(
            "SELECT id::text,target,observed_start,observed_end FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,),
        ).fetchall() == [{"id": evidence_id, "target": "series", "observed_start": datetime.fromisoformat(series["start"]),
                         "observed_end": datetime.fromisoformat(series["end"])}]
        mappings = conn.execute(
            "SELECT m.service,m.query_identifier,m.status,m.source,m.scope,m.evidence_id::text,m.connection_id "
            "FROM service_mapping_versions m JOIN turn_topology_batches b ON b.id=m.turn_topology_batch_id "
            "WHERE b.turn_id=%s ORDER BY m.service", (turn.turn_id,),
        ).fetchall()
        assert conn.execute("SELECT count(*) AS n FROM topology_refresh_evidence").fetchone() == {"n": 0}
    delivered, = history(delivery_db, UUID(turn.conversation_id))["turns"]
    detail = canonical_investigation_detail(delivery_db, delivered["investigation_id"])
    assert detail["report"] == REPORT["choices"][0]["message"]["content"]
    card, = detail["evidence"]
    assert str(card["id"]) == evidence_id and card["target"] == "series" and card["available"]
    call, = detail["tool_calls"]
    assert isinstance(call["id"], UUID)
    assert call == {"id": call["id"], "tool_name": "prometheus_discover", "model_turn": 1,
                    "call_index": 0, "status": "completed", "result": {}}
    assert "raw-series-marker" not in json.dumps(detail, default=str)
    assert prometheus.calls == ["/api/v1/series?start=1700000000.000&end=1700000060.000&match%5B%5D=%7Bjob%3D%22api%22%7D"]
    assert mappings == [
        {"service": service, "query_identifier": service, "status": "candidate", "source": "prometheus", "scope": None,
         "evidence_id": evidence_id, "connection_id": prometheus.url}
        for service in ("checkout", "payments")
    ]


@pytest.mark.parametrize(("args", "data", "path", "target"), [
    pytest.param({**LABELS, **WINDOW}, ["service_name"], "/api/v1/labels", "label_names", id="timed-label-names"),
    pytest.param({"operation": "label_values", "label": "service_name", **WINDOW}, ["checkout"],
                 "/api/v1/label/service_name/values", "label_values:service_name", id="timed-label-values"),
    pytest.param(SERIES, [{"service_name": "checkout"}], "/api/v1/series", "series", id="untimed-series"),
    pytest.param({**SERIES, **WINDOW, "end": WINDOW["start"]}, [{"service_name": "checkout"}],
                 "/api/v1/series", "series", id="zero-width-series"),
    pytest.param({**SERIES, **WINDOW, "end": "2023-11-16T22:13:20Z"}, [{"service_name": "checkout"}],
                 "/api/v1/series", "series", id="oversized-window"),
    pytest.param({**SERIES, **WINDOW}, {"service_name": "checkout"}, "/api/v1/series", None, id="malformed-series"),
])
def test_claimed_discovery_does_not_derive_candidates_without_valid_timed_series(
    delivery_db, prometheus, args, data, path, target,
):
    prometheus.payload = {"status": "success", "data": data}
    dispatcher = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
    turn, result, requests = _run_batch(
        delivery_db, _batch(("discover", "prometheus_discover", args)),
        prometheus_url=prometheus.url, topology_refresh=dispatcher,
    )
    assert result.status is AgentRunStatus.REPORT and len(requests) == 2
    (_, observed), = _tool_results(requests[1][0])
    _wait_for_topology(dispatcher)
    snapshot = _row(delivery_db, "SELECT id::text,target FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if target is None:
        assert observed["error_code"] == "invalid_response" and snapshot is None
    else:
        assert observed["status"] == "success"
        assert snapshot == {"id": observed["evidence_ids"][0], "target": target}
    assert _row(delivery_db, "SELECT service FROM service_mapping_versions") is None
    assert [request.partition("?")[0] for request in prometheus.calls] == [path]


@pytest.mark.parametrize(("tool", "arguments", "path", "target", "data"), [
    ("prometheus_discover", LABELS, LABELS_PATH, "label_names", ["job"]),
    ("prometheus_query", QUERY, QUERY_PATH, "query", {"resultType": "matrix", "result": [
        {"metric": {"job": "api"}, "values": [[1700000000, "1"]]},
    ]}),
])
def test_claimed_prometheus_retries_one_disconnect_under_the_same_logical_call(
    delivery_db, prometheus, tool, arguments, path, target, data,
):
    replies = iter([None, (200, {"status": "success", "data": data, "warnings": ["fixture warning"]})])
    prometheus.reply = lambda: next(replies)
    turn, result, requests = _run_batch(delivery_db, _batch(("observe", tool, arguments)), prometheus_url=prometheus.url)
    assert result.status is AgentRunStatus.REPORT
    assert prometheus.calls == [path, path]
    (call_id, observed), = _tool_results(requests[1][0])
    assert call_id == "observe"
    evidence_id, = observed["evidence_ids"]
    duration = observed["query_duration_ms"]
    assert observed == {
        "status": "success", "evidence_ids": [evidence_id], "warnings": ["fixture warning"],
        "completeness": "partial", "query_duration_ms": duration, "requeried": True,
        "data": {"status": "success", "data": data, "warnings": ["fixture warning"], "infos": [],
                 "duration_ms": duration},
    }
    with delivery_db.connection() as conn:
        snapshots = conn.execute(
            "SELECT id,source,target,query,value,model_turn,call_id,connection_id,observed_start,observed_end,"
            "observed_at,step_seconds FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,),
        ).fetchall()
        wal = conn.execute(
            "SELECT model_turn,call_id,tool_name,status,result FROM investigation_tool_calls WHERE turn_id=%s",
            (turn.turn_id,),
        ).fetchall()
    query = target == "query"
    assert snapshots == [{
        "id": UUID(evidence_id), "source": "prometheus", "target": target, "query": "up" if query else None,
        "value": observed["data"], "model_turn": 1, "call_id": "observe", "connection_id": prometheus.url,
        "observed_start": datetime.fromisoformat(QUERY["start"]) if query else None,
        "observed_end": datetime.fromisoformat(QUERY["end"]) if query else None,
        "observed_at": None, "step_seconds": 15 if query else None,
    }]
    assert wal == [{"model_turn": 1, "call_id": "observe", "tool_name": tool,
                    "status": "completed", "result": observed}]


@pytest.mark.parametrize(("responses", "requests_made", "code"), [
    ([None, None], 2, "prometheus_http_error"),
    ([(403, {})], 1, "prometheus_http_error"),
    ([(503, {})], 1, "prometheus_http_error"),
    ([(200, {"status": "error", "errorType": "bad_data"})], 1, "prometheus_query_failed"),
    ([(200, {"status": "success", "data": {}})], 1, "invalid_response"),
    ([(200, {"status": "success", "data": ["x" * 4096]})], 1, "response_limit"),
    ([(200, {"status": "success", "data": []})], 1, None),
], ids=["exhausted", "forbidden", "unavailable", "bad-data", "wrong-shape", "byte-limit", "empty"])
def test_claimed_discovery_only_retries_transport_failures(delivery_db, prometheus, responses, requests_made, code):
    replies = iter(responses)
    prometheus.reply = lambda: next(replies)
    turn, result, requests = _run_batch(delivery_db, _batch(("labels", "prometheus_discover", LABELS)),
                                        prometheus_url=prometheus.url)
    assert result.status is AgentRunStatus.REPORT
    assert prometheus.calls == [LABELS_PATH] * requests_made
    (_, observed), = _tool_results(requests[1][0])
    evidence = _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if code is None:
        assert observed["status"] == "success" and observed["completeness"] == "empty"
        assert evidence == {"id": UUID(observed["evidence_ids"][0])}
    else:
        assert observed == {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}
        assert evidence is None


@pytest.mark.parametrize(("response", "code"), [
    pytest.param((403, {}), "prometheus_http_error", id="forbidden"),
    pytest.param((503, {}), "prometheus_http_error", id="unavailable"),
    pytest.param((200, {"status": "error", "errorType": "bad_data"}), "prometheus_query_failed", id="bad-data"),
])
def test_claimed_prometheus_query_does_not_retry_http_or_domain_failures(delivery_db, prometheus, response, code):
    prometheus.reply = lambda: response
    _, result, requests = _run_batch(delivery_db, _batch(("observe", "prometheus_query", QUERY)),
                                     prometheus_url=prometheus.url)
    assert result.status is AgentRunStatus.REPORT
    assert prometheus.calls == [QUERY_PATH]
    assert _tool_results(requests[1][0]) == [
        ("observe", {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}),
    ]


@pytest.mark.parametrize(("tool", "arguments", "path"), [
    ("prometheus_discover", LABELS, LABELS_PATH), ("prometheus_query", QUERY, QUERY_PATH),
])
@pytest.mark.parametrize("loss", ["cancelling", "stale-owner"])
def test_claimed_prometheus_rechecks_ownership_and_cancellation_before_retry(
    delivery_db, prometheus, tool, arguments, path, loss,
):
    async def complete(_settings, messages, *, tools):
        return _batch(("observe", tool, arguments))

    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url)

    def lose_fence_then_disconnect():
        with delivery_db.connection() as conn:
            if loss == "cancelling":
                conn.execute("UPDATE turns SET status='cancelling' WHERE id=%s", (turn.turn_id,))
            else:
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
        return None

    prometheus.reply = lose_fence_then_disconnect
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.FAILED
    assert prometheus.calls == [path]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def test_claimed_discovery_reports_invalid_arguments_in_order_without_suppressing_a_sibling(delivery_db, prometheus):
    tool = "prometheus_discover"
    turn, result, requests = _run_batch(delivery_db, _batch(
        ("url", tool, {**LABELS, "url": "http://127.0.0.1:1"}),
        ("invalid-label", tool, {"operation": "label_values", "label": "job/values"}),
        ("invalid-match", tool, {"operation": "series", "match": ["up"] * 11}),
        ("invalid-range", tool, {**LABELS, "start": QUERY["end"], "end": QUERY["start"]}),
        ("values", tool, {"operation": "label_values", "label": "job"}),
    ), prometheus_url=prometheus.url)
    assert result.status is AgentRunStatus.REPORT
    assert requests[0][1] == PROMETHEUS_TOOLS
    assert prometheus.calls == ["/api/v1/label/job/values"]
    *failures, (call_id, observed) = _tool_results(requests[1][0])
    assert [(name, value["error_code"]) for name, value in failures] == [
        ("url", "invalid_observation_arguments"), ("invalid-label", "invalid_label"),
        ("invalid-match", "invalid_discovery_match"), ("invalid-range", "invalid_range"),
    ]
    assert all(value["status"] == "failed" and not value["evidence_ids"] for _, value in failures)
    assert call_id == "values" and observed["status"] == "success"
    assert _row(delivery_db, "SELECT target,call_id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
        "target": "label_values:job", "call_id": "values",
    }


@pytest.mark.parametrize("configured", [False, True])
def test_claimed_discovery_obeys_configured_source_and_egress_permission(delivery_db, prometheus, configured):
    turn, result, requests = _run_batch(delivery_db, _batch(("labels", "prometheus_discover", LABELS)),
                                        prometheus_url=prometheus.url if configured else None, allow_egress=False)
    assert requests[0][1] == (PROMETHEUS_TOOLS if configured else {"ask_user", "read_context_message"})
    if configured:
        assert result.status is AgentRunStatus.REPORT
        assert _tool_results(requests[1][0]) == [("labels", {
            "status": "failed", "error_code": "egress_denied", "evidence_ids": [], "requeried": False,
        })]
    else:
        assert result.status is AgentRunStatus.FAILED and result.error_code == "unsupported_tool_call"
        assert len(requests) == 1
    assert prometheus.calls == []
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def test_claimed_prometheus_discovery_feeds_scoped_read_and_verified_mapping(delivery_db, prometheus, evidence_tokenizer):
    prometheus.payload = {"status": "success", "data": ["checkout"]}
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) == 1:
            assert {schema["function"]["name"] for schema in tools} == PROMETHEUS_TOOLS
            return _batch(("discover", "prometheus_discover", {"operation": "label_values", "label": "job"}))
        results = dict(_tool_results(messages))
        if len(requests) == 2:
            evidence_id, = results["discover"]["evidence_ids"]
            return _batch(
                ("read", "prometheus_read_evidence", {"evidence_id": evidence_id}),
                ("map", "submit_service_mapping", {
                    "service": "checkout", "source": "prometheus", "query_identifier": "job",
                    "status": "verified", "evidence_id": evidence_id, "uncertainty": "Fixture source only.",
                }),
            )
        assert len(requests) == 3 and list(results) == ["discover", "read", "map"]
        assert results["read"]["status"] == "success" and results["read"]["requeried"] is False
        assert results["read"]["evidence_ids"] == results["discover"]["evidence_ids"]
        assert {"path": "/value/data/0", "value": "checkout"} in results["read"]["data"]["records"]
        assert results["map"]["status"] == "saved" and results["map"]["mapping_status"] == "verified"
        return REPORT

    turn = _claimed(delivery_db, complete, prometheus_url=prometheus.url, token_counter=evidence_tokenizer,
                    model_name="deepseek-flash")
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.REPORT, result.error_code
    assert prometheus.calls == ["/api/v1/label/job/values"]
    assert _row(delivery_db, "SELECT t.status,it.result_type,i.status AS investigation_status FROM turns t "
                            "JOIN investigation_turns it ON (it.conversation_id,it.turn_id)=(t.conversation_id,t.id) "
                            "JOIN investigations i ON i.id=it.investigation_id WHERE t.id=%s", (turn.turn_id,)) == {
        "status": "handed_off", "result_type": "report", "investigation_status": "completed",
    }


@pytest.mark.parametrize(("failed_source", "source_status", "error_code", "attempts"), [
    pytest.param("loki", 401, "loki_unauthorized", 1, id="domain-failure"),
    pytest.param("loki", None, "loki_http_error", 2, id="retry-exhausted"),
    pytest.param("loki", 200, "invalid_response", 1, id="decoder-recursion"),
    pytest.param("prometheus", 200, "invalid_response", 1, id="prometheus-decoder-recursion"),
    pytest.param("tempo", 200, "invalid_response", 1, id="tempo-decoder-recursion"),
])
def test_worker_keeps_cross_source_read_only_sibling_after_failure(
    delivery_db, monkeypatch, evidence_tokenizer, prometheus, loki, tempo, failed_source, source_status, error_code, attempts,
):
    origin = "http://testserver"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking="disabled", allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32, token_counter=evidence_tokenizer,
        conversation_concurrency=2, sensitive_fields=("private_field",), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
        loki_url=loki.url, loki_timeout=5, prometheus_url=prometheus.url, prometheus_timeout=2,
        tempo_url=tempo.url, tempo_timeout=2,
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    run_worker = App.run_worker_async

    async def drain_queue(queue, **kwargs):
        await run_worker(queue, **(kwargs | {"wait": False, "install_signal_handlers": False, "listen_notify": False}))

    monkeypatch.setattr(App, "run_worker_async", drain_queue)
    private_value = "synthetic-private-series-value"
    prometheus.payload = {"status": "success", "data": [{"job": "api", "private_field": private_value}]}
    if source_status == 200:
        # Inject at just the selected adapter's decoder, leaving the loopback fixture response ordinary JSON.
        def fail_decode(_body):
            raise RecursionError(f"synthetic {failed_source} decoder failure")

        adapter = {"loki": loki_adapter, "prometheus": prometheus_adapter, "tempo": tempo_adapter}[failed_source]
        monkeypatch.setattr(adapter, "json", SimpleNamespace(loads=fail_decode))
    else:
        loki.reply = lambda _path, _payload: None if source_status is None else (source_status, {})

    calls = {
        "loki": ("loki_discover", {"operation": "labels"}),
        "prometheus": ("prometheus_discover", SERIES),
        "tempo": ("tempo_discover", {"operation": "tags"}),
    }
    sibling_source = "loki" if failed_source == "prometheus" else "prometheus"
    failed_tool, sibling_tool = calls[failed_source][0], calls[sibling_source][0]
    sibling_target = "labels" if sibling_source == "loki" else "series"
    sibling_data = ["app", "level"] if sibling_source == "loki" else [{"job": "api", "private_field": "[REDACTED]"}]
    report = f"{failed_source} was unavailable. {sibling_source} returned an observation; the cause remains unverified."
    replies = iter([
        _batch(("z-failed", *calls[failed_source]), ("a-sibling", *calls[sibling_source])),
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
    ])
    requests = []

    def model_stub(request):
        assert str(request.url) == settings.model_url, "Unexpected outbound request"
        requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(stream_reply(next(replies))))

    async_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(
        transport=httpx.MockTransport(model_stub), **kwargs,
    ))

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201, created.text
        url = f"/api/conversations/{created.json()['id']}"
        queued = client.post(f"{url}/messages", json={
            "content": f"Compare {failed_source} with {sibling_source}", "submission_id": str(uuid4()),
        })
        assert queued.status_code == 202 and queued.json()["status"] == "queued", queued.text
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(worker.run(), timeout=20))

        assert len(requests) == 2
        assert {schema["function"]["name"] for schema in requests[0]["tools"]} >= {failed_tool, sibling_tool}
        (failed_id, failed), (sibling_id, sibling) = _tool_results(requests[1]["messages"])
        assert (failed_id, sibling_id) == ("z-failed", "a-sibling")
        assert failed == {"status": "failed", "error_code": error_code, "evidence_ids": [], "requeried": False}
        assert sibling["status"] == "success" and sibling["data"]["data"] == sibling_data
        assert private_value not in json.dumps(requests[1])
        evidence_id, = sibling["evidence_ids"]

        history = client.get(url)
        assert history.status_code == 200
        turn, = history.json()["turns"]
        assert (turn["id"], turn["result_type"]) == (queued.json()["id"], "report")
        assert [message["content"] for message in history.json()["messages"] if message["role"] == "assistant"] == [report]
        root = f"/api/investigations/{turn['investigation_id']}"
        detail = client.get(root)
        assert detail.status_code == 200 and detail.json()["status"] == "completed" and detail.json()["report"] == report
        assert [(call["tool_name"], call["status"]) for call in detail.json()["tool_calls"]] == [
            (failed_tool, "failed"), (sibling_tool, "completed"),
        ]
        index = client.get(f"{root}/evidence")
        assert index.status_code == 200 and index.json()["evidence"] == detail.json()["evidence"]
        card, = index.json()["evidence"]
        assert (card["id"], card["source"], card["target"]) == (evidence_id, sibling_source, sibling_target)
        assert card["available"] and card["query"] is None and "value" not in card
        assert card["sensitive_processed"] is (sibling_source == "prometheus")
        snapshot = client.get(f"{root}/evidence/{evidence_id}")
        assert snapshot.status_code == 200 and snapshot.json()["value"]["data"] == sibling_data
        for response in (history, detail, index, snapshot):
            assert all(value not in response.text for value in (private_value, prometheus.url, loki.url, tempo.url))
        loki_attempts = attempts if failed_source == "loki" else int(sibling_source == "loki")
        assert loki.calls == ["/loki/api/v1/labels"] * loki_attempts
        assert prometheus.calls == ["/api/v1/series?match%5B%5D=%7Bjob%3D%22api%22%7D"]
        assert tempo.calls == ([("/api/search/tags", {})] if failed_source == "tempo" else [])
        assert len(requests) == 2


@pytest.mark.parametrize("source_status", [None, 403, 503], ids=["disconnect", "forbidden", "unavailable"])
def test_worker_recovery_spends_one_prometheus_request_on_the_unfinished_batch(
    delivery_db, monkeypatch, evidence_tokenizer, prometheus, source_status,
):
    origin = "http://testserver"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="fixture", auth_password="fixture-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking="disabled", allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32, token_counter=evidence_tokenizer,
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
        prometheus_url=prometheus.url, prometheus_timeout=2, prometheus_bearer_token="fixture-source-token",
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    sample = {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"job": "api"}, "value": [1700000000, "1"]},
    ]}}

    def source_reply():
        if len(prometheus.calls) == 2:
            return None if source_status is None else (source_status, {})
        return 200, sample  # An unintended retry would appear to acquire evidence.

    prometheus.reply = source_reply
    batch = _batch(*((name, "prometheus_query", {"query": name, "mode": "instant"})
                     for name in ("saved", "refresh", "bounded")))
    replies = iter((batch, REPORT))
    model_requests = []

    def model_stub(request):
        assert str(request.url) == settings.model_url
        model_requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(stream_reply(next(replies))))

    async_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(
        transport=httpx.MockTransport(model_stub), **kwargs,
    ))

    assemble = worker.assemble_claimed_turn

    def serial_batch(**kwargs):
        turn = assemble(**kwargs)
        # Simulate exit before either unfinished sibling can dispatch.
        turn.tool_execution_mode = lambda _: ExecutionMode.SERIAL
        return turn

    monkeypatch.setattr(worker, "assemble_claimed_turn", serial_batch)
    wal = bootstrap.record_tool_wal
    interrupted = []

    def interrupt_before_end(pool, event, *, attempt_id):
        if event.kind is ToolWalEventKind.END:
            assert event.identity.call_id == "saved"
            interrupted.append((UUID(event.identity.worker_run_id), event.result))
            raise _Interrupted
        wal(pool, event, attempt_id=attempt_id)

    monkeypatch.setattr(bootstrap, "record_tool_wal", interrupt_before_end)

    async def one_queue_job(queue, **_):
        # Keep the production queue task and claims, without a native Worker process.
        queue_worker = await queue.job_manager.register_worker()
        job = await queue.job_manager.fetch_job(["conversations"], queue_worker)
        assert job is not None
        await queue.tasks[job.task_name](SimpleNamespace(job=job), **job.task_kwargs)
        await queue.job_manager.finish_job(job, Status.SUCCEEDED, delete_job=False)

    monkeypatch.setattr(App, "run_worker_async", one_queue_job)

    async def recover():
        with pytest.raises(_Interrupted):
            await worker.run()
        (exited, _), = interrupted
        assert prometheus.calls == ["/api/v1/query?query=saved"] and len(model_requests) == 1
        with delivery_db.connection() as conn:
            # Supply exit proof that would normally come from the native supervisor.
            conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=74 WHERE id=%s", (exited,))
        await supervisor.reconcile(settings, delivery_db, exited)
        monkeypatch.setattr(bootstrap, "record_tool_wal", wal)
        await worker.run()

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201
        url = f"/api/conversations/{created.json()['id']}"
        accepted = client.post(f"{url}/messages", json={
            "content": "Inspect the available metrics", "submission_id": str(uuid4()),
        })
        assert accepted.status_code == 202 and accepted.json()["status"] == "queued"
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(recover(), timeout=20))

        assert prometheus.calls == ["/api/v1/query?query=saved", "/api/v1/query?query=refresh"]
        assert prometheus.authorizations == ["Bearer fixture-source-token"] * 2
        assert len(model_requests) == 2
        _, saved = interrupted[0]
        assert _tool_results(model_requests[1]["messages"]) == [
            ("saved", saved),
            ("refresh", {"status": "failed", "error_code": "prometheus_http_error", "requeried": False,
                         "evidence_ids": [], "recovery_observation": "new"}),
            ("bounded", {"status": "unknown", "error_code": "tool_outcome_unknown"}),
        ]
        response = client.get(url)
        assert response.status_code == 200
        turn, = response.json()["turns"]
        assert (turn["id"], turn["result_type"]) == (accepted.json()["id"], "report")
        assert [m["content"] for m in response.json()["messages"] if m["role"] == "assistant"] == [
            REPORT["choices"][0]["message"]["content"],
        ]
        evidence = client.get(f"/api/investigations/{turn['investigation_id']}/evidence")
        assert evidence.status_code == 200
        card, = evidence.json()["evidence"]
        assert [card["id"]] == saved["evidence_ids"] and card["available"]


def test_worker_api_delivers_discovery_with_one_retry_and_no_history_requery(app: Harness, prometheus):
    configure_conversation_metric(app, prometheus)
    replies = iter([None, (200, {"status": "success", "data": [{"job": "api", "private_field": "hidden"}]})])
    prometheus.reply = lambda: next(replies)
    app.replies = [_batch(
        ("bad-target", "prometheus_discover", {**LABELS, "url": "http://127.0.0.1:1"}),
        ("discover", "prometheus_discover", {"operation": "series", "match": ['{job="api"}']}),
    ), REPORT]
    app.start()
    app.worker()
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    response = app.send(conversation, "Discover available series in the configured Prometheus source")
    assert response.status_code == 202
    turn_id = response.json()["id"]
    # The source Turn retains the compatibility state; its result is a formal report.
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == turn_id and turn["result_type"] == "report"
    assert history["active_investigation"]["status"] == "completed"
    assert len(app.calls) == 2 and not app.reply_overflow
    tools = {schema["function"]["name"] for schema in app.calls[0]["body"]["tools"]}
    assert tools == PROMETHEUS_TOOLS
    (bad_id, failed), (call_id, observed) = _tool_results(app.calls[1]["body"]["messages"])
    assert (bad_id, call_id) == ("bad-target", "discover")
    assert failed == {"status": "failed", "error_code": "invalid_observation_arguments", "evidence_ids": [],
                      "requeried": False}
    assert observed["status"] == "success" and observed["data"]["data"] == [
        {"job": "api", "private_field": "[REDACTED]"},
    ]
    evidence_id, = observed["evidence_ids"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT id::text,source,model_turn,call_id,value,sensitive_processed FROM turn_evidence "
                            "WHERE conversation_id=%s AND turn_id=%s", (conversation, turn_id)).fetchall() == [
            (evidence_id, "prometheus", 1, "discover", observed["data"], True),
        ]
        assert conn.execute("SELECT call_id,status,result FROM investigation_tool_calls "
                            "WHERE turn_id=%s ORDER BY call_index", (turn_id,)).fetchall() == [
            ("bad-target", "failed", failed), ("discover", "completed", observed),
        ]
    detail = app.client.get(f"/api/investigations/{turn['investigation_id']}")
    assert detail.status_code == 200 and detail.json()["report"] == REPORT["choices"][0]["message"]["content"]
    assert app.history(conversation) == history
    assert prometheus.calls == ["/api/v1/series?match%5B%5D=%7Bjob%3D%22api%22%7D"] * 2
    assert len(app.calls) == 2
