"""Configured Loki queries at the claimed Conversation Turn seam."""
from __future__ import annotations

import asyncio
from base64 import b64encode
from datetime import datetime
import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import psycopg
import pytest

from faultlens.bootstrap import assemble_claimed_turn
from faultlens.harness import run_turn
from faultlens.react_loop import AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tool_registry import build_default_registry
from test_conversation_http import Harness, app
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings
from test_loki_http import LokiFixture


RANGE = {"query": '{app="api"}', "start": "2023-11-14T22:13:20Z", "end": "2023-11-14T22:14:20Z"}
LOGS = {**RANGE, "limit": 2, "direction": "forward"}
LOG_REQUEST = ("/loki/api/v1/query_range", {
    "query": [RANGE["query"]], "start": ["1700000000000000000"], "end": ["1700000060000000000"],
    "limit": ["2"], "direction": ["forward"],
})
REPORT = "Reviewed the bounded Loki observation."
STATS_REQUEST = ("/loki/api/v1/index/stats", {key: values for key, values in LOG_REQUEST[1].items()
                                                  if key not in {"limit", "direction"}})


def _tool_reply(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
        for call_id, name, arguments in calls
    ]}}]}


def _report_reply():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": REPORT}}]}


@pytest.fixture
def loki():
    fixture = LokiFixture()
    try:
        yield fixture
    finally:
        fixture.close()


def _claimed_turn(pool, complete, *, conversation_id=None, **overrides):
    conversation, _, turn = _seed_turn(pool, conversation_id)
    attempt, worker = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    values = dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(),
        sensitive_patterns=(), model_name="fixture-model", thinking="disabled", max_output_tokens=128,
        max_context=65_536, max_input_tokens=8192, token_reserve=0, token_counter=SimpleNamespace(estimate=lambda _: 100),
        tempo_url=None, prometheus_url=None, loki_url=None, loki_username=None, loki_password=None,
        loki_bearer_token=None, loki_timeout=1, loki_max_response=2048, loki_max_entries=2,
        loki_max_points=10, allow_egress=True, allow_insecure_monitoring_http=False,
    )
    settings = SimpleNamespace(**(values | overrides))
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=complete, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
    )


def _observations(messages):
    return [(message["tool_call_id"], json.loads(message["content"])) for message in messages if message["role"] == "tool"]


def _calls(loki):
    return [(url.path, parse_qs(url.query)) for url in map(urlsplit, loki.calls)]


def test_claimed_turn_commits_loki_log_snapshot_before_the_model_sees_it(delivery_db, loki):
    messages_seen = []

    async def complete(_settings, messages, *, tools):
        messages_seen.append(messages)
        if len(messages_seen) == 1:
            assert "loki_query_logs" in {schema["function"]["name"] for schema in tools}
            return _tool_reply(("logs", "loki_query_logs", LOGS))
        (call_id, result), = _observations(messages)
        assert call_id == "logs"
        evidence_id, = result["evidence_ids"]
        assert _row(delivery_db, "SELECT id,source,target,connection_id,query,observed_start,observed_end,"
                                "model_turn,call_id,value FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
            "id": UUID(evidence_id), "source": "loki", "target": "logs", "connection_id": loki.url,
            "query": RANGE["query"], "observed_start": datetime.fromisoformat(RANGE["start"]),
            "observed_end": datetime.fromisoformat(RANGE["end"]), "model_turn": 1, "call_id": "logs",
            "value": result["data"],
        }
        return _report_reply()

    turn = _claimed_turn(delivery_db, complete, loki_url=loki.url)
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    assert len(messages_seen) == 2 and _calls(loki) == [LOG_REQUEST]
    (_, result), = _observations(messages_seen[1])
    assert result["status"] == "success" and result["completeness"] == "complete" and result["requeried"] is True
    assert result["data"]["data"]["result"][0]["values"] == [["1700000000000000000", "timeout"]]


def _run_query(pool, reply, **settings):
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append((messages, {schema["function"]["name"] for schema in tools}))
        assert len(requests) <= 2, "unexpected model request"
        return reply if len(requests) == 1 else _report_reply()

    turn = _claimed_turn(pool, complete, **settings)
    return turn, asyncio.run(run_turn(turn)), requests


@pytest.mark.parametrize(("statuses", "outcome"), [
    pytest.param([None, 200], "success", id="transient-disconnect"),
    pytest.param([None, None], "loki_http_error", id="retry-exhausted"),
    pytest.param([401], "loki_unauthorized", id="no-auth-retry"),
    pytest.param([400], "loki_http_error", id="no-http-status-retry"),
])
def test_claimed_loki_only_retries_a_transient_transport_failure_once(delivery_db, loki, statuses, outcome):
    events = iter(statuses)

    def reply(_path, payload):
        status = next(events)
        return None if status is None else (status, payload)

    loki.reply = reply
    turn, result, requests = _run_query(delivery_db, _tool_reply(("logs", "loki_query_logs", LOGS)), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT
    assert _calls(loki) == [LOG_REQUEST] * len(statuses)
    (_, observed), = _observations(requests[1][0])
    snapshot = _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if outcome == "success":
        assert observed["status"] == "success" and snapshot == {"id": UUID(observed["evidence_ids"][0])}
    else:
        assert observed == {"status": "failed", "error_code": outcome, "evidence_ids": [], "requeried": False}
        assert snapshot is None


@pytest.mark.parametrize("auth_scheme", ["basic", "bearer"])
def test_claimed_loki_sends_configured_auth_and_masks_echoed_credentials(delivery_db, loki, auth_scheme):
    synthetic_credential = uuid4().hex
    if auth_scheme == "basic":
        auth = {"loki_username": "fixture-user", "loki_password": synthetic_credential}
        expected_header = "Basic " + b64encode(f"fixture-user:{synthetic_credential}".encode()).decode()
    else:
        auth = {"loki_bearer_token": synthetic_credential}
        expected_header = f"Bearer {synthetic_credential}"
    loki.payload = {
        "status": "success", "data": {"resultType": "streams", "result": [
            {"stream": {"app": "api"}, "values": [["1", f"echo {synthetic_credential}"]]},
        ]}, "warnings": [f"echo {synthetic_credential}"],
    }
    turn, result, requests = _run_query(
        delivery_db, _tool_reply(("logs", "loki_query_logs", LOGS)), loki_url=loki.url, **auth,
    )
    assert result.status is AgentRunStatus.REPORT
    (_, observed), = _observations(requests[1][0])
    if observed["data"]["data"]["result"][0]["values"][0][1] != "echo [REDACTED]":
        pytest.fail("echoed synthetic credentials were not masked")
    assert observed["warnings"] == ["echo [REDACTED]"]
    assert _row(delivery_db, "SELECT value,warnings,sensitive_processed FROM turn_evidence WHERE turn_id=%s",
                (turn.turn_id,)) == {"value": observed["data"], "warnings": observed["warnings"], "sensitive_processed": True}
    assert _calls(loki) == [LOG_REQUEST]
    if loki.authorization_headers != [expected_header]:
        pytest.fail("Loki stub did not receive the configured authorization header")


@pytest.mark.parametrize(("arguments", "expected_request", "target", "data", "warnings", "completeness"), [
    pytest.param({"operation": "labels"}, ("/loki/api/v1/labels", {}), "labels", ["app", "level"], [],
                 "complete", id="labels-without-range"),
    pytest.param({"operation": "labels"}, ("/loki/api/v1/labels", {}), "labels", [], [],
                 "empty", id="empty"),
    pytest.param({"operation": "label_values", "label": "app", "start": RANGE["start"], "end": RANGE["end"]},
                 ("/loki/api/v1/label/app/values", {"start": ["1700000000000000000"], "end": ["1700000060000000000"]}),
                 "label_values:app", ["fixture-private", "api"], ["partial fixture-private"], "partial", id="label-values"),
])
def test_claimed_loki_discovery_commits_scoped_sanitized_metadata_before_model(
    delivery_db, loki, arguments, expected_request, target, data, warnings, completeness,
):
    loki.payload = {"status": "success", "data": data, "warnings": warnings}
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) == 1:
            assert "loki_discover" in {schema["function"]["name"] for schema in tools}
            return _tool_reply(("discover", "loki_discover", arguments))
        (call_id, observed), = _observations(messages)
        assert call_id == "discover" and observed["status"] == "success" and observed["requeried"] is True
        expected_data = ["[REDACTED]", "api"] if warnings else data
        expected_warnings = ["partial [REDACTED]"] if warnings else []
        assert observed["data"]["data"] == expected_data and observed["warnings"] == expected_warnings
        assert observed["completeness"] == completeness
        assert _row(delivery_db, "SELECT id::text,source,target,connection_id,query,observed_start,observed_end,"
                                "model_turn,call_id,completeness,value,warnings,sensitive_processed "
                                "FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
            "id": observed["evidence_ids"][0], "source": "loki", "target": target, "connection_id": loki.url,
            "query": None, "model_turn": 1, "call_id": "discover", "completeness": completeness,
            "observed_start": datetime.fromisoformat(arguments["start"]) if "start" in arguments else None,
            "observed_end": datetime.fromisoformat(arguments["end"]) if "end" in arguments else None,
            "value": observed["data"], "warnings": expected_warnings, "sensitive_processed": bool(warnings),
        }
        return _report_reply()

    turn = _claimed_turn(delivery_db, complete, loki_url=loki.url, loki_bearer_token="fixture-private")
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    assert len(requests) == 2 and _calls(loki) == [expected_request]


@pytest.mark.parametrize(("arguments", "payload", "code", "count"), [
    pytest.param({"operation": "label_values"}, None, "invalid_label", 0, id="label-required"),
    pytest.param({"operation": "labels", "start": RANGE["start"]}, None, "invalid_range", 0, id="incomplete-range"),
    pytest.param({"operation": "label_values", "label": "invalid/label"}, None, "invalid_label", 0, id="invalid-label"),
    pytest.param({"operation": "labels"}, {"status": "success", "data": {"bad": "shape"}},
                 "invalid_response", 1, id="not-label-list"),
])
def test_claimed_loki_discovery_rejects_bad_arguments_or_response_without_retry(delivery_db, loki, arguments, payload, code, count):
    loki.payload = payload
    turn, result, requests = _run_query(delivery_db, _tool_reply(("discover", "loki_discover", arguments)), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT and len(loki.calls) == count
    assert _observations(requests[1][0]) == [("discover", {
        "status": "failed", "error_code": code, "evidence_ids": [], "requeried": False,
    })]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def test_claimed_loki_discovery_retries_a_transient_failure_once(delivery_db, loki):
    events = iter([None, (200, {"status": "success", "data": ["api"]})])
    loki.reply = lambda *_: next(events)
    turn, result, requests = _run_query(delivery_db, _tool_reply(("discover", "loki_discover", {
        "operation": "label_values", "label": "app",
    })), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT and _calls(loki) == [("/loki/api/v1/label/app/values", {})] * 2
    (_, observed), = _observations(requests[1][0])
    assert observed["status"] == "success" and observed["data"]["data"] == ["api"]
    assert _row(delivery_db, "SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
        "id": observed["evidence_ids"][0],
    }


@pytest.mark.parametrize("entries", [0, 1], ids=["empty", "complete"])
def test_claimed_loki_stats_uses_the_same_scoped_snapshot_seam(delivery_db, loki, entries):
    loki.payload = {"status": "success", "data": {"entries": entries, "streams": entries, "bytes": 7 * entries}}
    turn, result, requests = _run_query(delivery_db, _tool_reply(("stats", "loki_query_stats", RANGE)), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT
    assert requests[0][1] == {"ask_user", "read_context_message", "submit_service_mapping", "loki_discover",
                             "loki_query_logs", "loki_query_stats", "loki_read_evidence"}
    assert _calls(loki) == [STATS_REQUEST]
    (call_id, observed), = _observations(requests[1][0])
    assert call_id == "stats" and observed["status"] == "success"
    assert observed["data"]["data"] == loki.payload["data"]
    completeness = "complete" if entries else "empty"
    assert observed["completeness"] == completeness
    assert _row(delivery_db, "SELECT id::text,source,target,completeness FROM turn_evidence WHERE turn_id=%s",
                (turn.turn_id,)) == {"id": observed["evidence_ids"][0], "source": "loki", "target": "stats",
                                     "completeness": completeness}


def test_claimed_loki_caps_log_entries_even_when_the_server_ignores_the_limit(delivery_db, loki):
    loki.payload = {"status": "success", "data": {"resultType": "streams", "result": [
        {"stream": {"instance": "one"}, "values": [["1", "first"]]},
        {"stream": {"instance": "two"}, "values": [["2", "second"], ["3", "beyond limit"]]},
        {"stream": {"instance": "three"}, "values": [["4", "beyond limit"]]},
    ]}}
    turn, result, requests = _run_query(delivery_db, _tool_reply(("logs", "loki_query_logs", LOGS)), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT and _calls(loki) == [LOG_REQUEST]
    (_, observed), = _observations(requests[1][0])
    assert observed["completeness"] == "partial"
    assert observed["warnings"] == ["loki_log_entry_limit_reached"]
    assert observed["data"]["data"]["result"] == [
        {"stream": {"instance": "one"}, "values": [["1", "first"]]},
        {"stream": {"instance": "two"}, "values": [["2", "second"]]},
    ]
    assert _row(delivery_db, "SELECT value FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
        "value": observed["data"],
    }


@pytest.mark.parametrize(("payload", "outcome"), [
    pytest.param({"status": "success", "data": {"resultType": "streams", "result": []}}, "empty", id="empty"),
    pytest.param({"status": "success", "data": {"resultType": "matrix", "result": []}}, "invalid_response", id="non-logs"),
    pytest.param({"status": "error", "error": "synthetic LogQL error"}, "loki_query_failed", id="domain-error"),
    pytest.param({"status": "success", "data": {"resultType": "streams", "result": "x" * 3000}},
                 "response_limit", id="response-limit"),
])
def test_claimed_log_response_classifies_empty_and_invalid_results_without_retry(delivery_db, loki, payload, outcome):
    loki.payload = payload
    turn, result, requests = _run_query(delivery_db, _tool_reply(("logs", "loki_query_logs", LOGS)), loki_url=loki.url)
    assert result.status is AgentRunStatus.REPORT and _calls(loki) == [LOG_REQUEST]
    (_, observed), = _observations(requests[1][0])
    snapshot = _row(delivery_db, "SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if outcome == "empty":
        assert observed["status"] == "success" and observed["completeness"] == "empty"
        assert snapshot == {"id": observed["evidence_ids"][0]}
    else:
        assert observed == {"status": "failed", "error_code": outcome, "evidence_ids": [], "requeried": False}
        assert snapshot is None


@pytest.mark.parametrize(("configured", "overrides", "code"), [
    pytest.param(False, {}, "unsupported_tool_call", id="unconfigured"),
    pytest.param(True, {"allow_egress": False}, "egress_denied", id="egress-denied"),
    pytest.param(True, {"loki_max_entries": 1}, "query_limit", id="configured-entry-limit"),
])
def test_claimed_loki_rejects_unavailable_or_unbounded_dispatch_without_network(delivery_db, loki, configured, overrides, code):
    turn, result, requests = _run_query(delivery_db, _tool_reply(("logs", "loki_query_logs", LOGS)),
                                         loki_url=loki.url if configured else None, **overrides)
    if configured:
        assert result.status is AgentRunStatus.REPORT
        assert _observations(requests[1][0]) == [("logs", {
            "status": "failed", "error_code": code, "evidence_ids": [], "requeried": False,
        })]
    else:
        assert result.status is AgentRunStatus.FAILED and result.error_code == code
        assert len(requests) == 1 and requests[0][1] == {"ask_user", "read_context_message"}
    assert not loki.calls
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


@pytest.mark.parametrize(("name", "arguments", "expected_request"), [
    pytest.param("loki_query_logs", LOGS, LOG_REQUEST, id="logs"),
    pytest.param("loki_discover", {"operation": "labels"}, ("/loki/api/v1/labels", {}), id="discovery"),
])
@pytest.mark.parametrize("loss", ["cancelling", "stale-owner"])
@pytest.mark.parametrize("disconnect", [True, False], ids=["before-retry", "before-save"])
def test_claimed_loki_rechecks_the_turn_fence_before_retry_or_saving_evidence(
    delivery_db, loki, loss, disconnect, name, arguments, expected_request,
):
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(messages)
        assert len(requests) == 1, "lost Turn tried to resume the model"
        return _tool_reply(("observed", name, arguments))

    turn = _claimed_turn(delivery_db, complete, loki_url=loki.url)

    def lose_fence(_path, payload):
        with delivery_db.connection() as conn:
            if loss == "cancelling":
                conn.execute("UPDATE turns SET status='cancelling' WHERE id=%s", (turn.turn_id,))
            else:
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
        return None if disconnect else (200, payload)

    loki.reply = lose_fence
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.FAILED
    assert _calls(loki) == [expected_request]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


@pytest.mark.parametrize("wal_failure", [False, True], ids=["wal-available", "wal-unavailable"])
def test_native_worker_delivers_ordered_loki_siblings_and_history_does_not_requery(app: Harness, loki, wal_failure):
    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_LOKI_TIMEOUT_SECONDS="2",
                   FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
                   FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    logs_seen = 0

    def loki_reply(path, payload):
        nonlocal logs_seen
        if urlsplit(path).path == LOG_REQUEST[0]:
            logs_seen += 1
            if logs_seen == 1:
                return None
            payload["data"]["result"][0]["values"][0][1] = '{"private_field":"synthetic log field","event":"timeout"}'
        return 200, payload

    loki.reply = loki_reply
    app.replies = [
        _tool_reply(("rejected", "loki_discover", {"operation": "labels", "url": "http://127.0.0.1:1"}),
                    ("discover", "loki_discover", {"operation": "labels"}),
                    ("logs", "loki_query_logs", LOGS), ("stats", "loki_query_stats", RANGE)),
        _report_reply(),
    ]
    app.start()
    if wal_failure:
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
            conn.execute("""
                CREATE FUNCTION fail_loki_wal() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'fixture WAL unavailable'; END $$;
                CREATE TRIGGER fail_loki_wal BEFORE INSERT ON investigation_tool_calls
                FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL) EXECUTE FUNCTION fail_loki_wal();
            """)
    app.worker()
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    response = app.send(conversation, "Review the configured API service logs and index statistics")
    assert response.status_code == 202
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == response.json()["id"] and turn["result_type"] == "report"
    assert len(app.calls) == 2 and not app.reply_overflow
    assert {schema["function"]["name"] for schema in app.calls[0]["body"]["tools"]} == {
        "ask_user", "read_context_message", "submit_service_mapping", "loki_discover", "loki_query_logs",
        "loki_query_stats", "loki_read_evidence",
    }
    observed = _observations(app.calls[1]["body"]["messages"])
    assert [call_id for call_id, _ in observed] == ["rejected", "discover", "logs", "stats"]
    rejected, discovery, logs, stats = [result for _, result in observed]
    assert rejected == {"status": "failed", "error_code": "invalid_observation_arguments",
                        "evidence_ids": [], "requeried": False}
    assert discovery["status"] == logs["status"] == stats["status"] == "success"
    assert discovery["data"]["data"] == ["app", "level"]
    assert json.loads(logs["data"]["data"]["result"][0]["values"][0][1]) == {
        "private_field": "[REDACTED]", "event": "timeout",
    }
    assert stats["data"]["data"]["entries"] == 1
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT id::text,call_id,target,value,sensitive_processed FROM turn_evidence "
                            "WHERE turn_id=%s ORDER BY call_id", (turn["id"],)).fetchall() == [
            (discovery["evidence_ids"][0], "discover", "labels", discovery["data"], False),
            (logs["evidence_ids"][0], "logs", "logs", logs["data"], True),
            (stats["evidence_ids"][0], "stats", "stats", stats["data"], False),
        ]
        receipts = conn.execute("SELECT call_id,status,result FROM investigation_tool_calls "
                                "WHERE turn_id=%s ORDER BY call_index", (turn["id"],)).fetchall()
    assert receipts == ([] if wal_failure else [
        ("rejected", "failed", rejected), ("discover", "completed", discovery),
        ("logs", "completed", logs), ("stats", "completed", stats),
    ])
    if wal_failure:
        assert "tool WAL event persistence failed (start)" in app.log_text()
    detail_url = f"/api/investigations/{turn['investigation_id']}"
    detail = app.client.get(detail_url)
    assert detail.status_code == 200 and detail.json()["report"] == REPORT
    assert app.history(conversation) == history
    assert app.client.get(detail_url).json() == detail.json()
    calls = _calls(loki)
    assert len(calls) == 4 and calls.count(LOG_REQUEST) == 2 and calls.count(STATS_REQUEST) == 1
    assert calls.count(("/loki/api/v1/labels", {})) == 1
    assert len(app.calls) == 2
