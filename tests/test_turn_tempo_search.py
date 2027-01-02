"""Claimed conversation Turns search only the configured Tempo connection."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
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
from test_tempo_http import TempoFixture


SEARCH = {
    "query": '{ resource.service.name = "checkout" }',
    "start": "2023-11-14T22:13:20.658334+00:00",
    "end": "2023-11-14T22:14:20+00:00",
    "limit": 2,
}
SEARCH_REQUEST = ("/api/search", {"query": [SEARCH["query"]], "start": ["1700000000"],
                                 "end": ["1700000060"], "limit": ["2"]})
REPORT = "Reviewed the bounded Tempo search snapshot."


def _search_reply(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": "tempo_search", "arguments": json.dumps(arguments)}}
        for call_id, arguments in calls
    ]}}]}


def _report_reply():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": REPORT}}]}


@pytest.fixture
def tempo():
    fixture = TempoFixture()
    try:
        yield fixture
    finally:
        fixture.close()


def _claimed_search(pool, complete, **settings):
    conversation, _, turn = _seed_turn(pool)
    attempt, worker = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    values = dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(),
        sensitive_fields=(), sensitive_patterns=(), model_name="fixture-model", thinking="disabled",
        max_output_tokens=128, max_input_tokens=8192, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda _: 100),
        tempo_url=None, tempo_username=None, tempo_password=None, tempo_bearer_token=None,
        tempo_timeout=1, tempo_max_response=2048, tempo_max_traces=2,
        prometheus_url=None, loki_url=None, allow_egress=True, allow_insecure_monitoring_http=False,
    )
    config = SimpleNamespace(**(values | settings))
    return assemble_claimed_turn(
        pool=pool, settings=config, policy=SensitivePolicy(config), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=complete, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
    )


def _run_search(pool, replies, **settings):
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append((list(messages), {schema["function"]["name"] for schema in tools}))
        assert len(requests) <= len(replies), "unexpected model request"
        return replies[len(requests) - 1]

    turn = _claimed_search(pool, complete, **settings)
    return turn, asyncio.run(run_turn(turn)), requests


def _observations(request):
    return [(message["tool_call_id"], json.loads(message["content"]))
            for message in request[0] if message["role"] == "tool"]


def test_claimed_turn_commits_tempo_search_before_delivering_the_normalized_result(delivery_db, tempo):
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append((list(messages), {schema["function"]["name"] for schema in tools}))
        if len(requests) == 1:
            return _search_reply(("search", SEARCH))
        (call_id, observed), = _observations(requests[-1])
        assert call_id == "search"
        assert _row(delivery_db, "SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
            "id": observed["evidence_ids"][0],
        }
        return _report_reply()

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url)
    result = asyncio.run(run_turn(turn))

    assert result.status is AgentRunStatus.REPORT
    assert requests[0][1] == {"ask_user", "read_context_message", "tempo_search"}
    assert tempo.calls == [SEARCH_REQUEST]
    (call_id, observed), = _observations(requests[1])
    assert call_id == "search" and observed["status"] == "success" and observed["requeried"] is True
    assert observed["data"]["data"]["traces"][0]["rootServiceName"] == "checkout"
    assert observed["warnings"] == ["tempo_search_range_rounded_outward_to_seconds"]
    evidence_id, = observed["evidence_ids"]
    assert _row(delivery_db, "SELECT id,source,target,query,connection_id,observed_start,observed_end,"
                            "model_turn,call_id,completeness,value FROM turn_evidence WHERE turn_id=%s",
                (turn.turn_id,)) == {
        "id": UUID(evidence_id), "source": "tempo", "target": "search", "query": SEARCH["query"],
        "connection_id": tempo.url, "observed_start": datetime.fromisoformat(SEARCH["start"]),
        "observed_end": datetime.fromisoformat(SEARCH["end"]), "model_turn": 1, "call_id": "search",
        "completeness": "partial", "value": observed["data"],
    }
    assert _row(delivery_db, "SELECT status,result FROM investigation_tool_calls WHERE turn_id=%s", (turn.turn_id,)) == {
        "status": "completed", "result": observed,
    }


@pytest.mark.parametrize(("reply", "expected_calls", "status", "code_or_completeness"), [
    pytest.param([None, (200, {"traces": []})], 2, "success", "empty", id="disconnect-then-empty"),
    pytest.param([None, None], 2, "failed", "tempo_http_error", id="retry-exhausted"),
    pytest.param([(403, {})], 1, "failed", "tempo_unauthorized", id="no-auth-retry"),
    pytest.param([(400, {})], 1, "failed", "tempo_unavailable", id="no-bad-request-retry"),
    pytest.param([(200, {"traces": []})], 1, "success", "empty", id="no-empty-retry"),
    pytest.param([(200, {"traces": [{"traceID": "x" * 3000}]})], 1, "failed", "response_limit", id="byte-limit"),
    pytest.param([(200, {"traces": [{"traceID": s} for s in ("one", "two", "three")]})],
                 1, "success", "partial", id="trace-limit"),
])
def test_claimed_search_only_retries_transient_transport_failures(delivery_db, tempo, reply, expected_calls,
                                                               status, code_or_completeness):
    events = iter(reply)
    tempo.search_reply = lambda: next(events)
    # A whole-second range keeps the empty/truncated classification independent of rounding warnings.
    exact = {**SEARCH, "start": "2023-11-14T22:13:20Z"}
    turn, result, requests = _run_search(delivery_db, [_search_reply(("search", exact)), _report_reply()],
                                         tempo_url=tempo.url)
    assert result.status is AgentRunStatus.REPORT
    assert tempo.calls == [SEARCH_REQUEST] * expected_calls
    (_, observed), = _observations(requests[1])
    assert observed["status"] == status
    snapshot = _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if status == "success":
        assert observed["completeness"] == code_or_completeness
        assert snapshot == {"id": UUID(observed["evidence_ids"][0])}
        if code_or_completeness == "partial":
            assert observed["data"]["data"]["traces"] == [{"traceID": "one"}, {"traceID": "two"}]
    else:
        assert observed["error_code"] == code_or_completeness
        assert snapshot is None and not observed["evidence_ids"]


def test_claimed_tempo_search_does_not_deliver_echoed_connection_secrets(delivery_db, tempo):
    simulated_secret = uuid4().hex
    tempo.search_reply = lambda: (200, {"traces": [{"traceID": "trace-1", "upstream_echo": simulated_secret}]})
    turn, result, requests = _run_search(delivery_db, [_search_reply(("search", SEARCH)), _report_reply()],
                                         tempo_url=tempo.url, tempo_bearer_token=simulated_secret)
    assert result.status is AgentRunStatus.REPORT
    (_, observed), = _observations(requests[1])
    if observed["data"]["data"]["traces"][0]["upstream_echo"] != "[REDACTED]":
        pytest.fail("upstream echo not masked")
    assert _row(delivery_db, "SELECT value,sensitive_processed FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
        "value": observed["data"], "sensitive_processed": True,
    }


def test_claimed_search_is_not_admitted_without_a_connection(delivery_db, tempo):
    turn, result, requests = _run_search(delivery_db, [_search_reply(("search", SEARCH))])
    assert requests[0][1] == {"ask_user", "read_context_message"}
    assert result.status is AgentRunStatus.FAILED and result.error_code == "unsupported_tool_call"
    assert len(requests) == 1 and tempo.calls == []
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def test_claimed_search_without_egress_returns_a_per_call_denial(delivery_db, tempo):
    turn, result, requests = _run_search(delivery_db, [_search_reply(("search", SEARCH)), _report_reply()],
                                         tempo_url=tempo.url, allow_egress=False)
    assert result.status is AgentRunStatus.REPORT
    assert _observations(requests[1]) == [("search", {
        "status": "failed", "error_code": "egress_denied", "evidence_ids": [], "requeried": False,
    })]
    assert tempo.calls == []
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


@pytest.mark.parametrize("loss", ["cancelling", "stale-owner"])
def test_claimed_search_rechecks_ownership_and_cancellation_before_retry_or_evidence(delivery_db, tempo, loss):
    async def complete(_settings, messages, *, tools):
        return _search_reply(("search", SEARCH))

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url)

    def lose_fence_then_disconnect():
        with delivery_db.connection() as conn:
            if loss == "cancelling":
                conn.execute("UPDATE turns SET status='cancelling' WHERE id=%s", (turn.turn_id,))
            else:
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
        return None

    tempo.search_reply = lose_fence_then_disconnect
    # An interrupted attempt must not admit a second transport request, even
    # though the first failure qualifies for retry.
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.FAILED
    assert tempo.calls == [SEARCH_REQUEST]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


@pytest.mark.parametrize("wal_failure", [False, True], ids=["durable-wal", "wal-unavailable"])
def test_worker_delivers_ordered_tempo_search_and_reads_history_without_requery(app: Harness, tempo, wal_failure):
    app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                   FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                   FAULTLENS_MAX_RESPONSE_BYTES="32768")
    tempo.search_reply = lambda: (200, {"traces": [{"traceID": "trace-1", "rootServiceName": "checkout",
                                                   "private_field": "synthetic field value"}]})
    # The first call is model-admitted but violates the tool's argument schema.
    # Its arbitrary target must never be used; its sibling still gets evidence.
    app.replies = [_search_reply(("invalid", {**SEARCH, "url": "http://127.0.0.1:1"}), ("search", SEARCH)),
                   _report_reply()]
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        if wal_failure:
            conn.execute("""
                CREATE FUNCTION fail_observation_wal() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'fixture WAL unavailable'; END $$;
                CREATE TRIGGER fail_observation_wal BEFORE INSERT ON investigation_tool_calls
                FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL) EXECUTE FUNCTION fail_observation_wal();
            """)
    app.worker()
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    response = app.send(conversation, "Search the configured checkout service traces")
    assert response.status_code == 202
    turn_id = response.json()["id"]
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == turn_id and turn["result_type"] == "report"
    assert len(app.calls) == 2 and not app.reply_overflow
    tools = {schema["function"]["name"] for schema in app.calls[0]["body"]["tools"]}
    assert tools == {"ask_user", "read_context_message", "tempo_search"}
    tool_messages = [message for message in app.calls[1]["body"]["messages"] if message["role"] == "tool"]
    assert [message["tool_call_id"] for message in tool_messages] == ["invalid", "search"]
    failed, observed = [json.loads(message["content"]) for message in tool_messages]
    assert failed == {"status": "failed", "error_code": "invalid_observation_arguments", "evidence_ids": [],
                      "requeried": False}
    assert observed["status"] == "success" and observed["data"]["data"]["traces"][0]["private_field"] == "[REDACTED]"
    evidence_id, = observed["evidence_ids"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        # Canonical public history does not expose raw evidence or WAL; verify
        # storage ownership and content separately on the isolated fixture DB.
        assert conn.execute("SELECT id::text,value,sensitive_processed FROM turn_evidence "
                            "WHERE turn_id=%s AND call_id='search'", (turn_id,)).fetchall() == [
            (evidence_id, observed["data"], True),
        ]
        receipts = conn.execute("SELECT call_id,status,result FROM investigation_tool_calls "
                                "WHERE turn_id=%s ORDER BY call_index", (turn_id,)).fetchall()
        assert receipts == ([] if wal_failure else [("invalid", "failed", failed), ("search", "completed", observed)])
        if wal_failure:
            assert "tool WAL event persistence failed (start)" in app.log_text()
    detail = app.client.get(f"/api/investigations/{turn['investigation_id']}")
    assert detail.status_code == 200 and detail.json()["report"] == REPORT
    assert detail.json()["evidence"] == [] and detail.json()["tool_calls"] == []
    assert app.history(conversation) == history
    assert app.client.get(f"/api/investigations/{turn['investigation_id']}").json() == detail.json()
    assert tempo.calls == [SEARCH_REQUEST] and len(app.calls) == 2
