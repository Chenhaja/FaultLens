"""Claimed Turns use only the configured Prometheus source."""
from __future__ import annotations

import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import psycopg
import pytest

from faultlens.bootstrap import assemble_claimed_turn
from faultlens.conversations import history
from faultlens.harness import run_turn
from faultlens.investigation_view import canonical_investigation_detail
from faultlens.react_loop import AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_registry import build_default_registry
from faultlens.topology_refresh_background import BackgroundTopologyRefresh
from test_conversation_http import Harness, app
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings
from test_prometheus_http import PrometheusFixture, configure_conversation_metric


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


def _claimed(pool, complete, *, topology_refresh=None, **options):
    conversation, _, turn = _seed_turn(pool)
    attempt, worker = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    defaults = dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(),
        sensitive_fields=("private_field",), sensitive_patterns=(), model_name="fixture-model", thinking="disabled",
        max_output_tokens=128, max_input_tokens=8192, token_reserve=0,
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


def _wait_for_topology(dispatcher):
    # Background refresh has no production drain; synchronize on its in-process slot.
    assert dispatcher._slot.acquire(timeout=5)
    dispatcher._slot.release()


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
    assert detail["evidence"] == detail["tool_calls"] == []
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
