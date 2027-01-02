"""Claimed conversation Turns search only the configured Tempo connection."""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from faultlens.bootstrap import assemble_claimed_turn
from faultlens.harness import run_turn
from faultlens.react_loop import AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_registry import build_default_registry
from test_conversation_http import Harness, app, runtime_items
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
TEMPO_TOOLS = {"tempo_discover", "tempo_search", "tempo_read_trace", "tempo_read_evidence"}


def _tempo_reply(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
        for call_id, name, arguments in calls
    ]}}]}


def _search_reply(*calls):
    return _tempo_reply(*((call_id, "tempo_search", arguments) for call_id, arguments in calls))


@pytest.mark.parametrize(("args", "path", "target", "key", "value"), [
    ({"operation": "tags"}, "/api/search/tags", "tags", "tagNames", ["service.name"]),
    ({"operation": "tag_values", "tag": "service.name"}, "/api/search/tag/service.name/values",
     "tag_values:service.name", "values", ["checkout"]),
])
def test_claimed_tempo_discovery_persists_the_configured_metadata_read(delivery_db, tempo, args, path, target, key, value):
    turn, result, requests = _run_search(delivery_db, [_tempo_reply(("discover", "tempo_discover", args)), _report_reply()],
                                         tempo_url=tempo.url)
    assert result.status is AgentRunStatus.REPORT
    assert {"tempo_discover", "tempo_read_evidence"} <= requests[0][1]
    assert tempo.calls == [(path, {})]
    (_, observed), = _observations(requests[1])
    assert observed["status"] == "success" and observed["data"]["data"][key] == value
    assert _row(delivery_db, "SELECT id::text,source,target,query,connection_id,value FROM turn_evidence WHERE turn_id=%s",
                (turn.turn_id,)) == {"id": observed["evidence_ids"][0], "source": "tempo", "target": target,
                                      "query": None, "connection_id": tempo.url, "value": observed["data"]}


def test_claimed_tempo_trace_delivers_sanitized_span_lineage_after_snapshot_commit(delivery_db, tempo):
    tempo.trace_payload = {"batches": [{"scopeSpans": [{"spans": [
        {"traceId": "trace-1", "spanId": "root"},
        {"traceId": "trace-1", "spanId": "child", "parentSpanId": "root", "private_field": "synthetic detail"},
    ]}]}]}
    replies = iter([_tempo_reply(("trace", "tempo_read_trace", {"trace_id": "trace-1"}))])

    async def complete(_settings, messages, *, tools):
        first = next(replies, None)
        if first is not None:
            assert "tempo_read_trace" in {schema["function"]["name"] for schema in tools}
            return first
        (call_id, observed), = _observations((messages, None))
        assert call_id == "trace" and observed["status"] == "success"
        spans = observed["data"]["data"]["batches"][0]["scopeSpans"][0]["spans"]
        assert spans[1]["parentSpanId"] == spans[0]["spanId"] == "root"
        assert spans[1]["private_field"] == "[REDACTED]"
        assert _row(delivery_db, "SELECT id::text,source,target,query,connection_id,value,sensitive_processed "
                                "FROM turn_evidence WHERE turn_id=%s AND call_id='trace'", (turn.turn_id,)) == {
            "id": observed["evidence_ids"][0], "source": "tempo", "target": "trace:trace-1", "query": None,
            "connection_id": tempo.url, "value": observed["data"], "sensitive_processed": True,
        }
        return _report_reply()

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url, sensitive_fields=("private_field",))
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.REPORT
    assert tempo.calls == [("/api/traces/trace-1", {})]


@pytest.fixture(scope="module")
def topology_tokenizer():
    path = Path(__file__).resolve().parents[1] / ".local" / "deepseek-v41"
    return load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(path)))


def test_claimed_batch_callback_failure_keeps_ordered_committed_results_and_report(
    delivery_db, tempo, caplog, topology_tokenizer,
):
    observed_at_handoff = []
    requests = []

    def reject_schedule(identity, batch):
        observed_at_handoff.append((identity.model_turn, tuple(call.call_id for call in batch.calls)))
        raise RuntimeError("synthetic sensitive scheduler diagnostics")

    async def complete(_settings, messages, *, tools):
        requests.append(list(messages))
        if len(requests) == 1:
            return _search_reply(("good", SEARCH), ("bad", {**SEARCH, "end": SEARCH["start"]}))
        assert observed_at_handoff == [(1, ("good", "bad"))]
        (good_id, good), (bad_id, bad) = _observations((messages, None))
        assert (good_id, good["status"], bad_id, bad["status"]) == ("good", "success", "bad", "failed")
        assert _row(delivery_db, "SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) == {
            "id": good["evidence_ids"][0],
        }
        return _report_reply()

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url, token_counter=topology_tokenizer,
                           model_name="deepseek-flash", after_batch=lambda _: reject_schedule,
                           max_context=65536, max_input_tokens=8192)
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    assert tempo.calls == [SEARCH_REQUEST]
    failures = [record for record in caplog.records if getattr(record, "event", None) == "after_tool_batch_failed"]
    assert len(failures) == 1 and failures[0].turn_id == turn.turn_id and failures[0].model_round == 1
    assert "synthetic sensitive scheduler diagnostics" not in caplog.text


def test_claimed_turn_derives_topology_from_committed_trace_without_wal(delivery_db, tempo, topology_tokenizer):
    from faultlens.topology_refresh_background import BackgroundTopologyRefresh

    tempo.trace_payload = _trace_with_two_services()
    requests = []

    async def complete(_settings, messages, *, tools):
        requests.append(list(messages))
        if len(requests) == 1:
            return _tempo_reply(("sample", "tempo_read_trace", {"trace_id": "trace-1"}))
        (_, observation), = _observations((messages, None))
        assert observation["status"] == "success"
        return _report_reply()

    background = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url, topology_refresh=background,
                           token_counter=topology_tokenizer, model_name="deepseek-flash", max_context=65536)
    turn.tool_wal = None
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    assert tempo.calls == [("/api/traces/trace-1", {})] and len(requests) == 2
    (_, observation), = _observations((requests[1], None))
    evidence_id = observation["evidence_ids"][0]
    deadline = monotonic() + 5
    derived = None
    while monotonic() < deadline:
        derived = _row(delivery_db, "SELECT edges,scope FROM topology_observations WHERE evidence_id=%s", (evidence_id,))
        if derived is not None:
            break
        sleep(0.025)
    assert derived is not None
    assert derived["scope"] is None
    assert [(edge["caller"], edge["callee"]) for edge in derived["edges"]] == [("checkout", "payments")]
    assert _row(delivery_db, "SELECT count(*) AS n FROM topology_refresh_evidence") == {"n": 0}
    assert _row(delivery_db, "SELECT array_agg(service ORDER BY service) AS candidates FROM service_mapping_versions "
                "WHERE status='candidate' AND evidence_id=%s", (evidence_id,)) == {"candidates": ["checkout", "payments"]}

    from faultlens.investigations import cleanup_evidence
    from faultlens.service_mappings import list_mappings
    from faultlens.topology import query_observations

    cleanup_evidence(delivery_db, retention_seconds=0, max_bytes=1)
    with delivery_db.connection() as conn:
        assert query_observations(conn, connection_id=tempo.url, scope=None) == []
        assert list_mappings(conn, connection_id=tempo.url, scope=None) == []

    async def follow_up(_settings, messages, *, tools):
        items = runtime_items({"messages": messages}, "historical_topology")
        expected = [{"caller": "checkout", "callee": "payments"}]
        if reused_history:
            item, = items
            assert item["source"] == "derived_turn_topology"
            relationship, = item["data"]
            assert relationship["edges"] == expected and relationship["scope"] == "unknown"
            assert evidence_id not in json.dumps(items) and "trace-1" not in json.dumps(items)
        else:
            assert items == []
        return _report_reply()

    worker_id = UUID(turn.worker_run_id)
    for conversation_id, tempo_url, reused_history in (
        (UUID(turn.conversation_id), tempo.url, True),
        (UUID(turn.conversation_id), "http://127.0.0.1:1", False),
        (None, tempo.url, False),
    ):
        next_turn = _claimed_search(delivery_db, follow_up, conversation_id=conversation_id, worker_id=worker_id,
                                    tempo_url=tempo_url, token_counter=topology_tokenizer,
                                    model_name="deepseek-flash", max_context=65536)
        assert asyncio.run(run_turn(next_turn)).status is AgentRunStatus.NONE
        saved = _row(delivery_db, "SELECT turn_checkpoint FROM turns WHERE id=%s", (next_turn.turn_id,))
        assert "derived_turn_topology" not in json.dumps(saved)


@pytest.mark.parametrize("at", [None, "2023-11-14T22:13:20Z"])
def test_claimed_prometheus_instant_topology_uses_only_explicit_observation_time(
    delivery_db, topology_tokenizer, at,
):
    from faultlens.topology_refresh_background import BackgroundTopologyRefresh
    from test_prometheus_http import PrometheusFixture

    upstream = PrometheusFixture()
    try:
        upstream.payload = {"status": "success", "data": {"resultType": "vector", "result": [
            {"metric": {"service_name": "checkout"}, "value": [1700000000, "1"]},
        ]}}
        argument = {"query": 'up{service_name="checkout"}', "mode": "instant"}
        if at is not None:
            argument["at"] = at
        requests = []

        async def complete(_settings, messages, *, tools):
            requests.append(list(messages))
            if len(requests) == 1:
                return _tempo_reply(("metric", "prometheus_query", argument))
            return _report_reply()

        dispatcher = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
        turn = _claimed_search(delivery_db, complete, topology_refresh=dispatcher,
                               token_counter=topology_tokenizer, model_name="deepseek-flash", max_context=65536,
                               prometheus_url=upstream.url, prometheus_timeout=1, prometheus_max_response=2048,
                               prometheus_username=None, prometheus_bearer_token=None,
                               prometheus_password=None, prometheus_max_points=10)
        assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
        assert len(upstream.calls) == 1
        (_, result), = _observations((requests[1], None))
        evidence_id, = result["evidence_ids"]
        _await_topology_dispatch(dispatcher)
        assert _row(delivery_db, "SELECT service,source FROM service_mapping_versions WHERE evidence_id=%s",
                    (evidence_id,)) == (None if at is None else {"service": "checkout", "source": "prometheus"})
    finally:
        upstream.close()


def _await_topology_dispatch(dispatcher):
    # A completion barrier for best-effort work; there is no production drain.
    assert dispatcher._slot.acquire(timeout=5)
    dispatcher._slot.release()


@pytest.mark.parametrize("disposition", ["report", "handoff", "retired", "expired", "cancelled", "failed", "stale", "rebound"])
def test_deferred_topology_requires_live_evidence_and_the_original_formal_turn_link(
    delivery_db, tempo, topology_tokenizer, disposition,
):
    from faultlens.conversations import cancel_turn
    from faultlens.investigations import cleanup_evidence
    from faultlens.model import ModelFailure
    from faultlens.topology_refresh_background import BackgroundTopologyRefresh

    tempo.trace_payload = _trace_with_two_services()
    dispatcher = BackgroundTopologyRefresh(SimpleNamespace(dsn=delivery_db.conninfo))
    scheduled = []
    model_calls = 0

    def defer(selected):
        assert selected is None

        def capture(identity, batch):
            observer = dispatcher.turn_observer(
                selected, attempt_id=turn.context.attempt_id, worker_run_id=UUID(turn.worker_run_id),
                connections={"tempo": tempo.url},
            )
            scheduled.append((observer, identity, batch))
        return capture

    async def complete(_settings, messages, *, tools):
        nonlocal model_calls
        model_calls += 1
        if model_calls == 1:
            return _tempo_reply(("sample", "tempo_read_trace", {"trace_id": "trace-1"}))
        if disposition == "cancelled":
            cancel_turn(delivery_db, UUID(turn.conversation_id), UUID(turn.turn_id))
        if disposition == "failed":
            raise ModelFailure("fixture_error")
        if disposition == "handoff" and model_calls == 2:
            raise ModelFailure("invalid_model_response", diagnostics={"parse_reason": "empty_prose"})
        return _report_reply()

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url, after_batch=defer,
                           token_counter=topology_tokenizer, model_name="deepseek-flash", max_context=65536)
    if disposition == "cancelled":
        with pytest.raises(ModelFailure, match="context_cancelled"):
            asyncio.run(run_turn(turn))
    else:
        expected = {"failed": AgentRunStatus.FAILED, "handoff": AgentRunStatus.HANDOFF}.get(disposition, AgentRunStatus.REPORT)
        assert asyncio.run(run_turn(turn)).status is expected
    observer, identity, batch = scheduled[0]
    assert len(scheduled) == 1 and tempo.calls == [("/api/traces/trace-1", {})]
    if disposition == "retired":
        cleanup_evidence(delivery_db, retention_seconds=0, max_bytes=1)
    if disposition in {"expired", "stale", "rebound"}:
        with delivery_db.connection() as conn:
            if disposition == "expired":
                conn.execute("UPDATE turn_evidence SET executed_at=now()-interval '366 days' WHERE turn_id=%s", (turn.turn_id,))
            elif disposition == "stale":
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
            else:
                # Repoint the formal link at a different valid canonical origin.
                from faultlens.persistence.postgres.conversation_repository import deliver_turn
                from faultlens.react_loop import AgentRunResult

                conversation = UUID(turn.conversation_id)
                _, _, unrelated_origin = _seed_turn(delivery_db, conversation)
                unrelated = deliver_turn(delivery_db, conversation, unrelated_origin, [],
                                         AgentRunResult(AgentRunStatus.REPORT, report="Separate origin", model_turn=2))
                assert unrelated is not None
                conn.execute("UPDATE investigation_turns SET investigation_id=%s WHERE turn_id=%s", (unrelated, turn.turn_id))
    observer(identity, batch)
    _await_topology_dispatch(dispatcher)
    observer(identity, batch)
    _await_topology_dispatch(dispatcher)
    assert _row(delivery_db, "SELECT count(*) AS n FROM turn_topology_batches WHERE turn_id=%s", (turn.turn_id,)) == {
        "n": int(disposition in {"report", "handoff"}),
    }


def _trace_with_two_services():
    def resource(service, start, stop, **lineage):
        return {
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
            "scopeSpans": [{"spans": [{"traceId": "trace-1", "startTimeUnixNano": str(start),
                                       "endTimeUnixNano": str(stop), **lineage}]}],
        }

    return {"batches": [
        resource("checkout", 1700000000000000000, 1700000003000000000, spanId="root"),
        resource("payments", 1700000001000000000, 1700000002000000000, spanId="child", parentSpanId="root"),
    ]}


def _report_reply():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": REPORT}}]}


@pytest.fixture
def tempo():
    fixture = TempoFixture()
    try:
        yield fixture
    finally:
        fixture.close()


def _claimed_search(pool, complete, *, conversation_id=None, worker_id=None, after_batch=None, topology_refresh=None, **settings):
    conversation, _, turn = _seed_turn(pool, conversation_id)
    attempt, worker = uuid4(), worker_id or uuid4()
    with pool.connection() as conn:
        if worker_id is None:
            conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    values = dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(),
        sensitive_fields=(), sensitive_patterns=(), model_name="fixture-model", thinking="disabled",
        max_output_tokens=128, max_context=65_536, max_input_tokens=8192, token_reserve=0,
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
        **({"after_batch": after_batch} if after_batch is not None else {}),
        **({"topology_refresh": topology_refresh} if topology_refresh is not None else {}),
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
    assert requests[0][1] == {"ask_user", "read_context_message", "submit_service_mapping"} | TEMPO_TOOLS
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
    tempo.replies["/api/search"] = lambda: next(events)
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
    tempo.replies["/api/search"] = lambda: (200, {"traces": [{"traceID": "trace-1", "upstream_echo": simulated_secret}]})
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
@pytest.mark.parametrize(("name", "arguments", "expected_request"), [
    ("tempo_search", SEARCH, SEARCH_REQUEST),
    ("tempo_read_trace", {"trace_id": "trace-1"}, ("/api/traces/trace-1", {})),
])
def test_claimed_tempo_rechecks_ownership_and_cancellation_before_retry(delivery_db, tempo, loss, name, arguments,
                                                                        expected_request):
    async def complete(_settings, messages, *, tools):
        return _tempo_reply(("read", name, arguments))

    turn = _claimed_search(delivery_db, complete, tempo_url=tempo.url)

    def lose_fence_then_disconnect():
        with delivery_db.connection() as conn:
            if loss == "cancelling":
                conn.execute("UPDATE turns SET status='cancelling' WHERE id=%s", (turn.turn_id,))
            else:
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))
        return None

    tempo.replies[expected_request[0]] = lose_fence_then_disconnect
    # An interrupted attempt must not admit a second transport request, even
    # though the first failure qualifies for retry.
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.FAILED
    assert tempo.calls == [expected_request]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


@pytest.mark.parametrize(("name", "arguments", "path", "data"), [
    pytest.param("tempo_discover", {"operation": "tags"}, "/api/search/tags", {"tagNames": []}, id="tags"),
    pytest.param("tempo_discover", {"operation": "tag_values", "tag": "service.name"},
                 "/api/search/tag/service.name/values", {"tagValues": []}, id="tag-values"),
    pytest.param("tempo_read_trace", {"trace_id": "trace-1"}, "/api/traces/trace-1", {"batches": []}, id="trace"),
])
@pytest.mark.parametrize(("case", "status", "calls"), [
    ("transient", "success", 2), ("empty", "success", 1), ("auth", "failed", 1), ("oversized", "failed", 1),
])
def test_claimed_tempo_reads_retry_only_transient_errors_and_keep_bounds(delivery_db, tempo, name, arguments,
                                                                       path, data, case, status, calls):
    replies = {
        "transient": [None, (200, data)], "empty": [(200, data)], "auth": [(401, {})],
        "oversized": [(200, {**data, "padding": "x" * 3000})],
    }
    events = iter(replies[case])
    tempo.replies[path] = lambda: next(events)
    turn, result, requests = _run_search(delivery_db, [_tempo_reply(("read", name, arguments)), _report_reply()],
                                        tempo_url=tempo.url)
    assert result.status is AgentRunStatus.REPORT and tempo.calls == [(path, {})] * calls
    (_, observed), = _observations(requests[1])
    assert observed["status"] == status
    row = _row(delivery_db, "SELECT id::text,completeness FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,))
    if status == "success":
        assert observed["completeness"] == "empty"
        assert row == {"id": observed["evidence_ids"][0], "completeness": "empty"}
    else:
        assert observed["error_code"] == {"auth": "tempo_unauthorized", "oversized": "response_limit"}[case]
        assert row is None and not observed["evidence_ids"]


@pytest.mark.parametrize(("name", "arguments", "code"), [
    ("tempo_discover", {"operation": "tag_values"}, "invalid_observation_arguments"),
    ("tempo_discover", {"operation": "tag_values", "tag": "a" * 256}, "invalid_attribute"),
    ("tempo_read_trace", {"trace_id": "a" * 129}, "invalid_trace_id"),
])
def test_claimed_tempo_rejects_invalid_metadata_or_trace_arguments_without_io(delivery_db, tempo, name, arguments, code):
    turn, result, requests = _run_search(delivery_db, [_tempo_reply(("read", name, arguments)), _report_reply()],
                                        tempo_url=tempo.url)
    assert result.status is AgentRunStatus.REPORT and tempo.calls == []
    assert _observations(requests[1]) == [("read", {"status": "failed", "error_code": code,
                                                   "evidence_ids": [], "requeried": False})]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (turn.turn_id,)) is None


def _assert_public_timeline(detail: dict[str, Any], outcomes: list[tuple[str, str]]) -> None:
    assert len(detail["tool_calls"]) == len(outcomes)
    for index, (call, (name, status)) in enumerate(zip(detail["tool_calls"], outcomes, strict=True)):
        assert call == {"id": str(UUID(call["id"])), "tool_name": name, "model_turn": 1,
                        "call_index": index, "status": status, "result": {}}


def _assert_public_evidence(app: Harness, root: str, detail: dict[str, Any], expected: dict[str, tuple[str, Any]]) -> None:
    cards = detail["evidence"]
    assert len(cards) == len(expected)
    assert {card["id"]: card["target"] for card in cards} == {id_: target for id_, (target, _) in expected.items()}
    assert app.client.get(f"{root}/evidence").json()["evidence"] == cards
    for card in cards:
        assert card["source"] == "tempo" and card["available"] and card["query"] is None and "value" not in card
        snapshot = app.client.get(f"{root}/evidence/{card['id']}")
        assert snapshot.status_code == 200
        assert snapshot.json()["value"]["data"] == expected[card["id"]][1]
        assert "source" not in snapshot.json()["value"] and "connection_id" not in snapshot.json()


@pytest.mark.parametrize("wal_failure", [False, True], ids=["durable-wal", "wal-unavailable"])
def test_worker_delivers_ordered_tempo_search_and_reads_history_without_requery(app: Harness, tempo, wal_failure):
    app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                   FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                   FAULTLENS_MAX_RESPONSE_BYTES="32768")
    tempo.replies["/api/search"] = lambda: (200, {"traces": [{"traceID": "trace-1", "rootServiceName": "checkout",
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
    assert tools == {"ask_user", "read_context_message", "submit_service_mapping"} | TEMPO_TOOLS
    tool_messages = [message for message in app.calls[1]["body"]["messages"] if message["role"] == "tool"]
    assert [message["tool_call_id"] for message in tool_messages] == ["invalid", "search"]
    failed, observed = [json.loads(message["content"]) for message in tool_messages]
    assert failed == {"status": "failed", "error_code": "invalid_observation_arguments", "evidence_ids": [],
                      "requeried": False}
    assert observed["status"] == "success" and observed["data"]["data"]["traces"][0]["private_field"] == "[REDACTED]"
    evidence_id, = observed["evidence_ids"]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        # Ownership and WAL retain their storage contract separately from the public DTO.
        assert conn.execute("SELECT id::text,value,sensitive_processed FROM turn_evidence "
                            "WHERE turn_id=%s AND call_id='search'", (turn_id,)).fetchall() == [
            (evidence_id, observed["data"], True),
        ]
        receipts = conn.execute("SELECT call_id,status,result FROM investigation_tool_calls "
                                "WHERE turn_id=%s ORDER BY call_index", (turn_id,)).fetchall()
        assert receipts == ([] if wal_failure else [("invalid", "failed", failed), ("search", "completed", observed)])
        if wal_failure:
            assert "tool WAL event persistence failed (start)" in app.log_text()
    detail_url = f"/api/investigations/{turn['investigation_id']}"
    detail = app.client.get(detail_url)
    assert detail.status_code == 200 and detail.json()["report"] == REPORT
    _assert_public_timeline(detail.json(), [] if wal_failure else [("tempo_search", "failed"), ("tempo_search", "completed")])
    _assert_public_evidence(app, detail_url, detail.json(), {evidence_id: ("search", observed["data"]["data"])})
    assert app.history(conversation) == history
    assert app.client.get(f"/api/investigations/{turn['investigation_id']}").json() == detail.json()
    assert tempo.calls == [SEARCH_REQUEST] and len(app.calls) == 2


@pytest.mark.parametrize("write_fails", [False, True], ids=["delayed", "delayed-then-failed"])
def test_worker_publishes_committed_batch_while_topology_write_is_delayed(
    delivery_db, tempo, topology_tokenizer, monkeypatch, caplog, write_fails,
):
    import httpx
    from fastapi.testclient import TestClient
    from procrastinate import App

    from faultlens import api, worker
    from faultlens.config import Settings
    from test_conversation_http import stream_reply

    origin = "http://testserver"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="http://127.0.0.1:1/v1/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking="disabled", allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32, token_counter=topology_tokenizer,
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000, tempo_url=tempo.url, tempo_timeout=2,
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    # Both entrypoints configure process-wide logging; retain pytest's handler here.
    monkeypatch.setattr(api, "configure_logging", lambda: None)
    monkeypatch.setattr(worker, "configure_logging", lambda: None)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    run_worker = App.run_worker_async
    first_job_done, release_follow_up = asyncio.Event(), asyncio.Event()

    async def run_until_released(queue, **kwargs):
        options = kwargs | {"wait": False, "install_signal_handlers": False, "listen_notify": False}
        await run_worker(queue, **options)
        first_job_done.set()
        await release_follow_up.wait()
        # Same live Worker and dispatcher, but a fresh job submission.
        await run_worker(queue, **options)

    monkeypatch.setattr(App, "run_worker_async", run_until_released)
    tempo.trace_payload = _trace_with_two_services()
    private = "SYNTHETIC-TOPOLOGY-WRITE-DETAIL"
    follow_up = "Read the existing topology without collecting new observations."
    requests = []
    waiting_writer = None

    with psycopg.connect(settings.dsn, autocommit=True) as gate:
        if write_fails:
            gate.execute(f"""
                CREATE FUNCTION fixture_reject_topology() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION '{private}'; END $$;
                CREATE TRIGGER fixture_reject_topology BEFORE INSERT ON topology_observations
                FOR EACH ROW EXECUTE FUNCTION fixture_reject_topology();
            """)

        def blocked_writer():
            return gate.execute(
                "SELECT pid FROM pg_locks WHERE relation='turn_topology_batches'::regclass AND NOT granted "
                "AND %s=ANY(pg_blocking_pids(pid))", (gate.info.backend_pid,),
            ).fetchone()

        async def model_stub(request):
            nonlocal waiting_writer
            assert str(request.url) == settings.model_url, "Unexpected outbound request"
            requests.append(json.loads(request.content))
            if len(requests) == 1:
                reply = _tempo_reply(("trace", "tempo_read_trace", {"trace_id": "trace-1"}),
                                     ("sibling", "tempo_discover", {"operation": "tags"}))
            elif len(requests) == 2:
                deadline = monotonic() + 3
                while (waiting_writer := blocked_writer()) is None and monotonic() < deadline:
                    await asyncio.sleep(0.01)
                reply = _report_reply()
            else:
                assert len(requests) == 3, "Unexpected model request"
                reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": follow_up}}]}
            return httpx.Response(200, headers={"content-type": "text/event-stream"},
                                  stream=httpx.ByteStream(stream_reply(reply)))

        async_client = httpx.AsyncClient
        monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(
            transport=httpx.MockTransport(model_stub), **kwargs,
        ))

        with TestClient(api.create_app(), base_url=origin, headers={"Origin": origin}) as client, \
                asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            client.auth = (settings.auth_user, settings.auth_password)
            created = client.post("/api/conversations")
            assert created.status_code == 201, created.text
            url = f"/api/conversations/{created.json()['id']}"
            queued = client.post(f"{url}/messages", json={
                "content": "Inspect the checkout trace and available tags", "submission_id": str(uuid4()),
            })
            assert queued.status_code == 202, queued.text

            # Stall only writes to the derived batch relation, not evidence or History reads.
            with gate.transaction():
                gate.execute("LOCK TABLE turn_topology_batches IN SHARE MODE")
                live_worker = runner.get_loop().create_task(worker.run())
                runner.run(asyncio.wait_for(first_job_done.wait(), timeout=15))
                assert waiting_writer is not None and blocked_writer() == waiting_writer, (
                    "The next model and report must complete while the refresh still waits"
                )
                history = client.get(url)
                assert history.status_code == 200, history.text
                turn, = history.json()["turns"]
                assert (turn["id"], turn["result_type"]) == (queued.json()["id"], "report")
                root = f"/api/investigations/{turn['investigation_id']}"
                detail = client.get(root)
                assert detail.status_code == 200 and detail.json()["report"] == REPORT
                _assert_public_timeline(detail.json(), [("tempo_read_trace", "completed"), ("tempo_discover", "completed")])
                assert len(requests) == 2
                results = _observations((requests[1]["messages"], None))
                assert [(call, result["status"]) for call, result in results] == [("trace", "success"), ("sibling", "success")]
                for (_, observed), target in zip(results, ("trace", "tags"), strict=True):
                    evidence_id, = observed["evidence_ids"]
                    snapshot = client.get(f"{root}/evidence/{evidence_id}")
                    assert snapshot.status_code == 200 and snapshot.json()["target"] == target
                    assert snapshot.json()["value"]["data"] == observed["data"]["data"]
            # Give the unblocked background transaction time to finish before the later Turn.
            deadline = monotonic() + 5
            while gate.execute("SELECT 1 FROM pg_stat_activity WHERE pid=%s", waiting_writer).fetchone():
                assert monotonic() < deadline, "Background refresh did not finish after release"
                sleep(0.01)
            if write_fails:
                deadline = monotonic() + 2
                while not any(getattr(record, "event", None) == "background_topology_refresh_failed"
                              for record in caplog.records) and monotonic() < deadline:
                    sleep(0.01)
            failures = [record for record in caplog.records
                        if getattr(record, "event", None) == "background_topology_refresh_failed"]
            if write_fails:
                failure, = failures
                assert (failure.turn_id, failure.model_round, failure.error_code) == (turn["id"], 1, "refresh_failed")
                assert private not in caplog.text
            else:
                assert not failures
            assert client.get(root).json() == detail.json()
            assert client.get("/api/topology/refreshes", params={"investigation_id": turn["investigation_id"]}).json() == {"refreshes": []}
            assert client.post(f"{url}/messages", json={
                "content": follow_up, "submission_id": str(uuid4()),
            }).status_code == 202
            release_follow_up.set()
            runner.run(asyncio.wait_for(live_worker, timeout=15))
            assert len(requests) == 3
            topology = runtime_items(requests[2], "historical_topology")
            if write_fails:
                assert not topology
            else:
                item, = topology
                relationship, = item["data"]
                assert item["source"] == "derived_turn_topology" and relationship["scope"] == "unknown"
                assert relationship["edges"] == [{"caller": "checkout", "callee": "payments"}]
            assert sorted(tempo.calls) == [("/api/search/tags", {}), ("/api/traces/trace-1", {})]


def test_native_worker_topology_write_failure_does_not_interrupt_committed_observation(app: Harness, tempo):
    app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                   FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                   FAULTLENS_MAX_RESPONSE_BYTES="32768")
    tempo.trace_payload = _trace_with_two_services()
    private = "SYNTHETIC-TOPOLOGY-DB-DETAIL"
    app.replies = [_tempo_reply(
        ("invalid", "tempo_read_trace", {"trace_id": "../not-a-trace"}),
        ("sample", "tempo_read_trace", {"trace_id": "trace-1"}),
    ), _report_reply()]
    app.start()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(f"""
            CREATE FUNCTION fail_turn_topology() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION '{private}'; END $$;
            CREATE TRIGGER fail_turn_topology BEFORE INSERT ON turn_topology_batches
            FOR EACH ROW EXECUTE FUNCTION fail_turn_topology();
        """)
    app.worker()
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    accepted = app.send(conversation, "Inspect the known checkout trace")
    assert accepted.status_code == 202
    turn_id = accepted.json()["id"]
    turn, = app.history(conversation, "handed_off")["turns"]
    assert turn["id"] == turn_id and turn["result_type"] == "report"
    assert len(app.calls) == 2 and not app.reply_overflow
    invalid, sample = _observations((app.calls[1]["body"]["messages"], None))
    assert invalid[0] == "invalid" and invalid[1]["error_code"] == "invalid_trace_id"
    assert sample[0] == "sample" and sample[1]["status"] == "success"
    evidence_id, = sample[1]["evidence_ids"]
    assert tempo.calls == [("/api/traces/trace-1", {})]

    deadline = monotonic() + 5
    failures = []
    while monotonic() < deadline and not failures:
        failures = [json.loads(line) for line in app.log_text().splitlines()
                    if '"background_topology_refresh_failed"' in line]
        if not failures:
            sleep(0.025)
    failure, = failures
    assert (failure["turn_id"], failure["model_round"], failure["error_code"]) == (turn_id, 1, "refresh_failed")
    assert private not in app.log_text()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn_id,)).fetchall() == [(evidence_id,)]
        assert conn.execute("SELECT count(*) FROM turn_topology_batches").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM topology_refresh_evidence").fetchone() == (0,)
    detail_url = f"/api/investigations/{turn['investigation_id']}"
    detail = app.client.get(detail_url).json()
    assert detail["report"] == REPORT
    _assert_public_timeline(detail, [("tempo_read_trace", "failed"), ("tempo_read_trace", "completed")])
    _assert_public_evidence(app, detail_url, detail, {evidence_id: ("trace", sample[1]["data"]["data"])})
    assert tempo.calls == [("/api/traces/trace-1", {})] and len(app.calls) == 2


def test_worker_delivers_tempo_discovery_and_trace_detail_without_exposing_raw_execution(app: Harness, tempo):
    app.env.update(FAULTLENS_TEMPO_URL=tempo.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                   FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                   FAULTLENS_MAX_RESPONSE_BYTES="32768")
    discover_path = "/api/search/tag/service.name/values"
    discover_replies = iter([None, (200, {"values": ["checkout"]})])
    tempo.replies[discover_path] = lambda: next(discover_replies)
    app.replies = [_tempo_reply(
        ("invalid", "tempo_read_trace", {"trace_id": "../not-a-trace"}),
        ("discovery", "tempo_discover", {"operation": "tag_values", "tag": "service.name"}),
        ("trace", "tempo_read_trace", {"trace_id": "trace-1"}),
    ), _report_reply()]
    app.start(worker=True)
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    accepted = app.send(conversation, "Read Tempo service names and the known checkout trace")
    assert accepted.status_code == 202
    history = app.history(conversation, "handed_off")
    turn, = history["turns"]
    assert turn["id"] == accepted.json()["id"] and turn["result_type"] == "report"
    assert {schema["function"]["name"] for schema in app.calls[0]["body"]["tools"]} == {
        "ask_user", "read_context_message", "submit_service_mapping",
    } | TEMPO_TOOLS
    results = _observations((app.calls[1]["body"]["messages"], None))
    assert [call_id for call_id, _ in results] == ["invalid", "discovery", "trace"]
    failed, discovery, trace = (result for _, result in results)
    assert failed["error_code"] == "invalid_trace_id" and failed["evidence_ids"] == []
    assert discovery["data"]["data"]["values"] == ["checkout"]
    spans = trace["data"]["data"]["batches"][0]["scopeSpans"][0]["spans"]
    assert spans[1]["parentSpanId"] == spans[0]["spanId"] == "span-root"
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("SELECT target,id::text,value FROM turn_evidence WHERE turn_id=%s ORDER BY target",
                            (turn["id"],)).fetchall() == [
            ("tag_values:service.name", discovery["evidence_ids"][0], discovery["data"]),
            ("trace:trace-1", trace["evidence_ids"][0], trace["data"]),
        ]
        assert conn.execute("SELECT call_id,status,result FROM investigation_tool_calls WHERE turn_id=%s ORDER BY call_index",
                            (turn["id"],)).fetchall() == [
            (call_id, "failed" if call_id == "invalid" else "completed", result) for call_id, result in results
        ]
    detail_url = f"/api/investigations/{turn['investigation_id']}"
    detail = app.client.get(detail_url)
    assert detail.status_code == 200 and detail.json()["report"] == REPORT
    _assert_public_timeline(detail.json(), [
        ("tempo_read_trace", "failed"), ("tempo_discover", "completed"), ("tempo_read_trace", "completed"),
    ])
    _assert_public_evidence(app, detail_url, detail.json(), {
        discovery["evidence_ids"][0]: ("tag_values", discovery["data"]["data"]),
        trace["evidence_ids"][0]: ("trace", trace["data"]["data"]),
    })
    assert app.history(conversation) == history
    assert app.client.get(detail_url).json() == detail.json()
    assert len(app.calls) == 2 and not app.reply_overflow
    assert tempo.calls.count((discover_path, {})) == 2
    assert tempo.calls.count(("/api/traces/trace-1", {})) == 1
    assert len(tempo.calls) == 3
