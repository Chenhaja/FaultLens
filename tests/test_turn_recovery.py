from __future__ import annotations

import asyncio
import json
import os
from contextlib import contextmanager
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from procrastinate import App
from procrastinate.jobs import Status
from psycopg.types.json import Jsonb

from faultlens import bootstrap, supervisor, worker
from faultlens.api import create_app
from faultlens.bootstrap import assemble_claimed_turn
from faultlens.config import Settings
from faultlens.conversations import cancel_turn, create_conversation, history, submit
from faultlens.harness import TurnInput, recover_turn, run_turn
from faultlens.investigation_view import investigation_view
from faultlens.investigations import cancel, cleanup_evidence, cleanup_reports
from faultlens.persistence.postgres.conversation_repository import (
    PostgresConversationRepository, deliver_turn, running_investigation_context,
)
from faultlens.persistence.postgres.tool_wal import record_tool_wal
from faultlens.persistence.postgres.turn_recovery import PostgresTurnRecovery
from faultlens.prometheus import PrometheusAdapter
from faultlens.queue import create_queue
from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_registry import ExecutionMode, build_default_registry
from faultlens.recovery import RecoveryCall, RecoveryFrontier, ToolReceipt
from faultlens.tempo import TempoAdapter
from faultlens.tool_pipeline import (
    CallState, ToolCall, ToolWalCallSpec, ToolWalEvent, ToolWalEventKind, ToolWalIdentity, execute_batch,
)
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings
from test_loki_http import LokiFixture
from test_prometheus_http import PrometheusFixture


def _request(call_id, name="prometheus_query", args=None):
    return {"id": call_id, "type": "function", "function": {
        "name": name, "arguments": json.dumps({"query": "up"} if args is None else args),
    }}


def _assistant(*calls):
    return {"role": "assistant", "content": None, "tool_calls": list(calls)}


def _response():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Continued"}}]}


def _claimed_turn(pool, messages, model_turn=1, *, conversation_id=None):
    conversation, _, turn = _seed_turn(pool, conversation_id)
    attempt, worker = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute(
            "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s,turn_checkpoint=%s,model_turn=%s WHERE id=%s",
            (attempt, worker, Jsonb(messages) if messages is not None else None, model_turn, turn),
        )
    return conversation, turn, attempt, worker


def _replace_owner(pool, claim):
    conversation, turn, _, old_worker = claim
    attempt, worker = uuid4(), uuid4()
    # The runtime handoff is a fixture; no Worker process runs in this suite.
    with pool.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=1,reconciled_at=now() WHERE id=%s", (old_worker,))
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute(
            "UPDATE turns SET attempt_id=%s,worker_run_id=%s,recovery_count=1,recovered_run_id=%s WHERE id=%s",
            (attempt, worker, old_worker, turn),
        )
    return conversation, turn, attempt, worker


def _start(pool, claim, model_turn, *calls):
    conversation, turn, _, worker = claim
    record_tool_wal(pool, ToolWalEvent(
        ToolWalEventKind.START, ToolWalIdentity(str(conversation), str(turn), model_turn, "", str(worker)), "batch",
        calls=tuple(ToolWalCallSpec(call["id"], call["function"]["name"], json.loads(call["function"]["arguments"]))
                    for call in calls),
    ))


def _event(pool, claim, model_turn, call, kind, result=None):
    conversation, turn, _, worker = claim
    record_tool_wal(pool, ToolWalEvent(
        kind, ToolWalIdentity(str(conversation), str(turn), model_turn, call["id"], str(worker)),
        call["function"]["name"], CallState.COMPLETED if kind is ToolWalEventKind.END else None, result,
    ))


class _FixtureDomainReceiptStore:
    """Independent tool-domain commit/read adapter, not production evidence or WAL."""

    def __init__(self, pool):
        self.pool = pool
        with pool.connection() as conn:
            conn.execute("CREATE TABLE fixture_tool_receipts (receipt jsonb NOT NULL)")

    def commit(self, receipt):
        with self.pool.connection() as conn:
            conn.execute("INSERT INTO fixture_tool_receipts VALUES (%s)", (Jsonb(asdict(receipt)),))

    def load(self):
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT receipt FROM fixture_tool_receipts").fetchall()
        receipts = []
        for row in rows:
            receipt = row["receipt"]
            receipts.append(ToolReceipt(RecoveryCall(**receipt["call"]), receipt["state"], receipt["result"]))
        return tuple(receipts)


class _FixtureRecoverySource:
    """Synthetic proof for cases outside the bounded production Prometheus slice."""

    def __init__(self, postgres, model_turn, messages, turn_start=0, *, domain=None):
        self.postgres = postgres
        self.model_turn = model_turn
        self.messages = messages
        self.turn_start = turn_start
        self.domain = domain
        self.loads = 0

    async def load(self):
        self.loads += 1
        snapshot = await self.postgres.load()
        receipts = await asyncio.to_thread(self.domain.load) if self.domain is not None else snapshot.domain_receipts
        return replace(
            snapshot,
            frontier=RecoveryFrontier(snapshot.claim, self.model_turn, self.messages, self.turn_start),
            domain_receipts=receipts,
        )

    def admit(self, claim):
        return self.postgres.admit(claim)


def _recover(pool, claim, model, *, fixture_proof=None, domain=None, selected_investigation_id=None,
             prometheus_connection_id="https://prometheus.test", **kwargs):
    conversation, turn, _, worker = map(str, claim)
    repository = PostgresConversationRepository(pool, *claim)
    recovery = PostgresTurnRecovery(pool, *claim, prometheus_connection_id=prometheus_connection_id)
    if fixture_proof is not None:
        recovery = _FixtureRecoverySource(recovery, *fixture_proof, domain=domain)

    async def deliver(messages, result):
        await repository.deliver(
            messages, result, summary=None, sensitive_processed=False,
            selected_investigation_id=selected_investigation_id,
        )

    input_ = TurnInput(AgentRunInput([], model, conversation_id=conversation), deliver, turn_id=turn,
                       worker_run_id=worker, selected_investigation_id=selected_investigation_id)
    result = asyncio.run(recover_turn(input_, recovery, **kwargs))
    if isinstance(recovery, _FixtureRecoverySource):
        assert recovery.loads == 1
    return result, input_


class _Interrupted(BaseException):
    """Stop at a real write boundary without running terminal delivery."""


_METRIC_ARGS = {"query": "up", "mode": "instant"}
_METRIC_URL = "https://prometheus.test"


@pytest.fixture(scope="module")
def _local_tokenizer():
    return load_tokenizer(os.environ.get(
        "FAULTLENS_TEST_TOKENIZER_PATH", str(Path(__file__).resolve().parents[1] / ".local" / "deepseek-v41"),
    ))


def _assembled(pool, claim, tokenizer, complete, *, recovering=False, **overrides):
    conversation, turn, attempt, worker = claim
    settings = SimpleNamespace(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(), sensitive_patterns=(),
        model_name="deepseek-flash", thinking="disabled", max_output_tokens=512, max_input_tokens=8192,
        max_context=32768, token_reserve=32, token_counter=tokenizer,
        prometheus_url=_METRIC_URL, prometheus_username=None, prometheus_password=None,
        prometheus_bearer_token="fixture-observation-token", prometheus_timeout=1,
        prometheus_max_response=2048, prometheus_max_points=20, allow_egress=True,
        allow_insecure_monitoring_http=False, tempo_url=None, loki_url=None,
        loki_username=None, loki_password=None, loki_bearer_token="fixture-loki-token",
        loki_timeout=1, loki_max_response=2048, loki_max_entries=20, loki_max_points=20,
    )

    def owned(conn, turn_id, attempt_id):
        return conn.execute(
            "SELECT status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s FOR UPDATE",
            (turn_id, attempt_id, worker),
        ).fetchone()

    for name, value in overrides.items():
        setattr(settings, name, value)
    recovery = {"recovering": True} if recovering else {}
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=complete, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
        **recovery,
    )


def _tool_response(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": _assistant(*calls)}]}


def _metric_transport(monkeypatch, handler):
    monkeypatch.setattr("faultlens.tools.prometheus.PrometheusAdapter", partial(
        PrometheusAdapter, transport=httpx.MockTransport(handler),
    ))


@pytest.mark.parametrize("lose_start", [False, True], ids=["missing-end", "missing-all-wal"])
def test_claimed_turn_recovers_retained_prometheus_result_without_wal_end(delivery_db, monkeypatch, _local_tokenizer, lose_start):
    queries, original_results = [], []
    sample = {"resultType": "vector", "result": [
        {"metric": {"echo": "fixture-observation-token"}, "value": [1700000000, "42"]},
    ]}

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, json={"status": "success", "data": sample})

    _metric_transport(monkeypatch, upstream)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def before_interruption(_settings, messages, *, tools):
        return _tool_response(_request("retained", args=_METRIC_ARGS))

    turn = _assembled(delivery_db, original, _local_tokenizer, before_interruption)
    wal = turn.tool_wal

    async def interrupted_end(event):
        if event.kind is ToolWalEventKind.END:
            original_results.append(event.result)
            raise _Interrupted
        if lose_start:
            raise RuntimeError("stub WAL outage")
        await wal(event)

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    assert queries == ["up"]
    expected, = original_results
    assert expected["status"] == "success"
    assert expected["data"]["data"]["result"][0]["metric"]["echo"] == "[REDACTED]"
    evidence_id, = expected["evidence_ids"]
    assert _row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (original[1],)) == {
        "id": UUID(evidence_id),
    }
    assert _row(delivery_db, "SELECT status FROM investigation_tool_calls WHERE turn_id=%s", (original[1],)) == (
        None if lose_start else {"status": "running"}
    )

    replacement = _replace_owner(delivery_db, original)
    delivered = []

    async def model(messages, tools):
        observed, = [message for message in messages if message["role"] == "tool"]
        assert observed["tool_call_id"] == "retained"
        delivered.append(json.loads(observed["content"]))
        return _response()

    async def forbidden_requery(*args):
        pytest.fail("committed observation must not be queried again")

    result, input_ = _recover(delivery_db, replacement, model, replay_read_only={"prometheus_query": forbidden_requery})
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    assert delivered == [expected] and queries == ["up"]
    assert input_.run.execution_generation == (str(original[1]), 1)
    delivered_history = history(delivery_db, original[0])
    assert [record["id"] for record in delivered_history["turns"]] == [original[1]]
    assert delivered_history["messages"][-1]["content"] == "Continued"


def test_assembled_replacement_refuses_prometheus_result_changed_by_jsonb(delivery_db, monkeypatch, _local_tokenizer):
    queries, original_results, replacement_requests = [], [], []

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, content=(
            b'{"status":"success","data":{"resultType":"vector",'
            b'"result":[{"metric":{},"value":[1e+20,"42"]}]}}'
        ))

    _metric_transport(monkeypatch, upstream)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("observed", args=_METRIC_ARGS),
                              _request("unfinished", args={"mode": "instant", "query": "never-send"}))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    wal = turn.tool_wal

    async def interrupted_end(event):
        if event.kind is ToolWalEventKind.END:
            original_results.append(event.result)
            raise _Interrupted
        await wal(event)

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    observed, = original_results
    assert observed["status"] == "success" and observed["completeness"] == "complete"
    assert json.dumps(observed["data"]["data"]["result"][0]["value"]) == '[1e+20, "42"]'
    evidence_id, = observed["evidence_ids"]
    assert queries == ["up"]

    async def model(_settings, messages, *, tools):
        replacement_requests.append(messages)
        return _response()

    replacement = _replace_owner(delivery_db, original)
    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, model, recovering=True)))
    assert (result.status, result.error_code) == (AgentRunStatus.FAILED, "turn_recovery_unproven")
    assert replacement_requests == [] and queries == ["up"]
    saved = _row(delivery_db, "SELECT id, value FROM turn_evidence WHERE turn_id=%s", (original[1],))
    assert saved["id"] == UUID(evidence_id)
    # Numeric equality would hide the model-visible change from exponent to integer.
    assert json.dumps(saved["value"]["data"]["result"][0]["value"]) == '[100000000000000000000, "42"]'
    delivered, = history(delivery_db, original[0])["turns"]
    assert (delivered["id"], delivered["status"], delivered["assistant_message_id"]) == (original[1], "failed", None)


def test_assembled_replacement_reuses_one_and_rereads_only_one_unfinished_prometheus_call(
    delivery_db, monkeypatch, _local_tokenizer,
):
    queries = []
    sample = {"resultType": "vector", "result": [{"metric": {}, "value": [1700000000, "42"]}]}

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, json={"status": "success", "data": sample})

    _metric_transport(monkeypatch, upstream)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _tool_response(*(_request(call, args={"mode": "instant", "query": call})
                                for call in ("saved", "refresh", "unknown")))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    # Keep the test crash ahead of all sibling dispatch, not merely behind a semaphore.
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    wal = turn.tool_wal

    async def interrupted_end(event):
        if event.kind is ToolWalEventKind.END:
            raise _Interrupted
        await wal(event)

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    saved_id = str(_row(delivery_db, "SELECT id FROM turn_evidence WHERE turn_id=%s", (original[1],))["id"])
    assert queries == ["saved"]

    replacement = _replace_owner(delivery_db, original)
    requests = []

    async def model(_settings, messages, *, tools):
        requests.append(messages)
        assert tools and all(tool["function"]["name"] not in {"tcp_tls_check", "http_health_check"} for tool in tools)
        return _response()

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, model, recovering=True)))
    assert (result.status, result.model_turn) == (AgentRunStatus.REPORT, 2)
    assert queries == ["saved", "refresh"]
    messages, = requests
    results = [(message["tool_call_id"], json.loads(message["content"]))
               for message in messages if message["role"] == "tool"]
    assert [call_id for call_id, _ in results] == ["saved", "refresh", "unknown"]
    saved, refreshed, unknown = [result for _, result in results]
    assert saved["evidence_ids"] == [saved_id] and "recovery_observation" not in saved
    assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
    assert len(refreshed["evidence_ids"]) == 1 and refreshed["evidence_ids"] != [saved_id]
    assert unknown == {"status": "unknown", "error_code": "tool_outcome_unknown"}
    delivered = history(delivery_db, original[0])
    assert [record["id"] for record in delivered["turns"]] == [original[1]]
    assert delivered["messages"][-1]["content"] == "Continued"
    assert _row(delivery_db, "SELECT attempt_id,worker_run_id,recovery_count,recovery_frontier FROM turns WHERE id=%s",
                (original[1],)) == {"attempt_id": replacement[2], "worker_run_id": replacement[3],
                                    "recovery_count": 1, "recovery_frontier": None}


@pytest.fixture
def loopback_loki():
    upstream = LokiFixture()
    try:
        yield upstream
    finally:
        upstream.close()


@pytest.mark.parametrize("replacement_case", [
    "match", "disconnect", "changed-origin", "egress-denied", "mixed-source-changed-origin",
    "retired", "retired-during-reread", "changed-sensitive-policy",
])
def test_assembled_replacement_reuses_one_and_rereads_only_one_unfinished_loki_stats_call(
    delivery_db, _local_tokenizer, loopback_loki, replacement_case,
):
    upstream = loopback_loki
    upstream.payload = {"status": "success", "data": {"entries": 1, "echo": "fixture-loki-token"}}
    calls = [_request(call, "loki_query_stats", {
        "query": f'{{app="{call}"}}', "start": "2023-11-14T22:13:20Z",
        "end": "2023-11-14T22:12:20Z" if call == "rejected" else "2023-11-14T22:14:20Z",
    }) for call in ("saved", "rejected", "refresh", "bounded")]
    settings = {"loki_url": upstream.url, "prometheus_url": None}
    if replacement_case == "mixed-source-changed-origin":
        # Both tools are configured initially; even the pending sibling must
        # still have its original connection on the replacement Worker.
        settings["prometheus_url"] = upstream.url
        calls[-1] = _request("bounded", args=_METRIC_ARGS)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _tool_response(*calls)

    turn = _assembled(delivery_db, original, _local_tokenizer, initial, **settings)
    turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
    recorded = []

    async def interrupted_end(event):
        # Lose every WAL event and stop after the first real evidence commit.
        if event.kind is ToolWalEventKind.END:
            assert event.identity.call_id == "saved"
            recorded.append(event.result)
            raise _Interrupted

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    saved, = recorded
    assert saved["status"] == "success" and saved["data"]["data"]["echo"] == "[REDACTED]"
    assert _row(delivery_db, "SELECT id::text,source,target,connection_id FROM turn_evidence WHERE turn_id=%s",
                (original[1],)) == {"id": saved["evidence_ids"][0], "source": "loki", "target": "stats",
                                    "connection_id": upstream.url}
    assert len(upstream.calls) == 1
    upstream.payload = None  # The up-to-date fixture response is different from the retained one.
    if replacement_case == "disconnect":
        upstream.reply = lambda *_: None
    elif replacement_case == "changed-origin":
        # Same loopback endpoint, different configured connection identity.
        settings["loki_url"] += "/"
    elif replacement_case == "mixed-source-changed-origin":
        settings["prometheus_url"] += "/"
    elif replacement_case == "egress-denied":
        settings["allow_egress"] = False
    elif replacement_case == "retired":
        cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
    elif replacement_case == "retired-during-reread":
        def retire_saved_evidence(_path, payload):
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
            return 200, payload

        upstream.reply = retire_saved_evidence
    elif replacement_case == "changed-sensitive-policy":
        settings["sensitive_fields"] = ("entries",)
    replacement = _replace_owner(delivery_db, original)
    requests = []

    async def model(_settings, messages, *, tools):
        requests.append(messages)
        assert {tool["function"]["name"] for tool in tools} == {
            "ask_user", "read_context_message", "submit_service_mapping", "loki_discover", "loki_query_logs",
            "loki_query_stats", "loki_read_evidence",
        }
        return _response()

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, model,
                                             recovering=True, **settings)))
    if replacement_case not in {"match", "disconnect"}:
        assert result.error_code == "turn_recovery_unproven"
        assert len(upstream.calls) == (2 if replacement_case == "retired-during-reread" else 1)
        assert requests == []
        failed, = history(delivery_db, original[0])["turns"]
        assert (failed["id"], failed["status"], failed["assistant_message_id"]) == (original[1], "failed", None)
        return
    assert (result.status, result.model_turn) == (AgentRunStatus.REPORT, 2)
    assert [(url.path, parse_qs(url.query)) for url in map(urlsplit, upstream.calls)] == [
        ("/loki/api/v1/index/stats", {"query": [f'{{app="{call}"}}'],
                                     "start": ["1700000000000000000"], "end": ["1700000060000000000"]})
        for call in ("saved", "refresh")
    ]
    messages, = requests
    batch, = [message["tool_calls"] for message in messages if "tool_calls" in message]
    assert batch == calls
    results = [(message["tool_call_id"], json.loads(message["content"]))
               for message in messages if message["role"] == "tool"]
    assert [call_id for call_id, _ in results] == ["saved", "rejected", "refresh", "bounded"]
    assert results[0][1] == saved
    assert results[1][1] == {"status": "failed", "error_code": "invalid_range", "evidence_ids": [], "requeried": False}
    refreshed = results[2][1]
    if replacement_case == "disconnect":
        assert refreshed == {"status": "failed", "error_code": "loki_http_error", "evidence_ids": [],
                             "requeried": False, "recovery_observation": "new"}
    else:
        assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
        assert refreshed["data"]["data"] == {"entries": 1, "streams": 1, "bytes": 7}
        refreshed_id, = refreshed["evidence_ids"]
        assert refreshed_id not in saved["evidence_ids"]
        assert _row(delivery_db, "SELECT conversation_id,turn_id,model_turn,call_id FROM turn_evidence WHERE id=%s",
                    (UUID(refreshed_id),)) == {"conversation_id": original[0], "turn_id": original[1],
                                                 "model_turn": 1, "call_id": "refresh"}
    assert results[3][1] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
    delivered = history(delivery_db, original[0])
    assert [record["id"] for record in delivered["turns"]] == [original[1]]
    assert delivered["messages"][-1]["content"] == "Continued"
    assert _row(delivery_db, "SELECT attempt_id,worker_run_id,recovery_count,recovery_frontier FROM turns WHERE id=%s",
                (original[1],)) == {"attempt_id": replacement[2], "worker_run_id": replacement[3],
                                    "recovery_count": 1, "recovery_frontier": None}


@pytest.mark.parametrize("outcome", [
    "new", "disconnect", "retired", "retired-during-reread", "changed-origin", "changed-policy", "default-limit", "mixed-tools",
])
def test_worker_recovers_only_the_proven_first_tempo_search_batch(delivery_db, monkeypatch, _local_tokenizer, outcome):
    origin = "https://tempo.test"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="fixture", auth_password="fixture-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="fixture-model-key",
        thinking="disabled", allow_egress=True, origins=(), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32, token_counter=_local_tokenizer,
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
        tempo_url=origin, tempo_timeout=1, tempo_max_response=2048, tempo_max_traces=2,
        tempo_bearer_token="fixture-tempo-token",
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    start, end = "2023-11-14T22:13:20Z", "2023-11-14T22:14:20Z"
    calls = []
    for name in ("saved", "rejected", "refresh", "bounded"):
        args = {"query": f'{{ resource.service.name = "{name}" }}', "start": start, "end": end, "limit": 1}
        if name == "saved":
            args["start"] = "2023-11-14T22:13:20.25Z"
            if outcome == "default-limit":
                del args["limit"]
        elif name == "rejected":
            args["limit"] = 3  # Valid JSON schema, invalid under the configured Tempo limit.
        calls.append(_request(name, "tempo_search", args))
    if outcome == "mixed-tools":
        calls[-1] = _request("bounded", "tempo_discover", {"operation": "tags"})

    searches, model_requests, interrupted = [], [], []

    def upstream(request):
        assert request.url.host == "tempo.test" and request.url.path == "/api/search"
        searches.append(dict(request.url.params))
        if len(searches) == 1:
            return httpx.Response(206, json={"traces": [{"traceID": "retained", "note": "fixture-tempo-token"},
                                                        {"traceID": "discarded"}]})
        assert len(searches) == 2, "recovery retried transport or dispatched a second sibling"
        if outcome == "disconnect":
            raise httpx.ReadError("fixture disconnect", request=request)
        if outcome == "retired-during-reread":
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        return httpx.Response(200, json={"traces": [{"traceID": "fresh"}]})

    monkeypatch.setattr("faultlens.tools.tempo.TempoAdapter", partial(TempoAdapter, transport=httpx.MockTransport(upstream)))

    async def model(_settings, messages, *, tools):
        model_requests.append(messages)
        assert {schema["function"]["name"] for schema in tools} == {
            "ask_user", "read_context_message", "submit_service_mapping", "tempo_discover", "tempo_search",
            "tempo_read_trace", "tempo_read_evidence",
        }
        if len(model_requests) == 1:
            return _tool_response(*calls)
        assert len(model_requests) == 2
        return _response()

    monkeypatch.setattr(worker, "complete_conversation", model)
    assemble = worker.assemble_claimed_turn

    def serial_batch(**kwargs):
        turn = assemble(**kwargs)
        # The simulated exit must precede all sibling dispatch.
        turn.tool_execution_mode = lambda _: ExecutionMode.SERIAL
        return turn

    monkeypatch.setattr(worker, "assemble_claimed_turn", serial_batch)
    wal = bootstrap.record_tool_wal

    def interrupt_before_end(pool, event, *, attempt_id):
        # Lose the entire best-effort WAL for the original batch, not its real evidence commit.
        if event.kind is ToolWalEventKind.END:
            assert event.identity.call_id == "saved"
            interrupted.append((UUID(event.identity.worker_run_id), event.result))
            raise _Interrupted

    monkeypatch.setattr(bootstrap, "record_tool_wal", interrupt_before_end)

    async def one_queue_job(queue, **_):
        # Run the production queue task/Worker handler in process. Only native
        # worker scheduling and process exit are fixtures; real reconciliation follows.
        queue_worker = await queue.job_manager.register_worker()
        job = await queue.job_manager.fetch_job(["conversations"], queue_worker)
        assert job is not None and job.id == job_id
        await queue.tasks[job.task_name](SimpleNamespace(job=job), **job.task_kwargs)
        await queue.job_manager.finish_job(job, Status.SUCCEEDED, delete_job=False)

    monkeypatch.setattr(App, "run_worker_async", one_queue_job)
    queue, task, _ = create_queue(settings)
    conversation = create_conversation(delivery_db)["id"]
    accepted = submit(delivery_db, task, conversation, "Inspect the service traces", uuid4(), "fixture")
    turn_id = accepted["id"]
    job_id = _row(delivery_db, "SELECT job_id FROM turns WHERE id=%s", (turn_id,))["job_id"]

    async def recover():
        nonlocal settings
        with pytest.raises(_Interrupted):
            await worker.run()
        (exited, saved), = interrupted
        assert saved["data"]["data"]["traces"][0] == {"traceID": "retained", "note": "[REDACTED]"}
        assert saved["warnings"] == [
            "tempo_partial_response", "tempo_search_range_rounded_outward_to_seconds",
            "tempo_search_limit_reached_completeness_not_guaranteed",
        ]
        assert saved["completeness"] == "partial"
        assert _row(delivery_db, "SELECT id::text FROM turn_evidence WHERE turn_id=%s", (turn_id,)) == {
            "id": saved["evidence_ids"][0],
        }
        assert _row(delivery_db, "SELECT 1 FROM investigation_tool_calls WHERE turn_id=%s", (turn_id,)) is None
        with delivery_db.connection() as conn:
            conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=74 WHERE id=%s", (exited,))
        await supervisor.reconcile(settings, delivery_db, exited)
        staged, = history(delivery_db, conversation)["turns"]
        expect_recovery = outcome in {"new", "disconnect"}
        untracked = outcome in {"default-limit", "mixed-tools"}
        assert (staged["id"], staged["status"]) == (turn_id, "failed" if untracked else "queued")
        if outcome == "retired":
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        elif outcome == "changed-origin":
            settings = replace(settings, tempo_url=origin + "/")
        elif outcome == "changed-policy":
            settings = replace(settings, sensitive_patterns=("^retained$",))
        monkeypatch.setattr(bootstrap, "record_tool_wal", wal)
        if staged["status"] == "queued":
            await worker.run()
        delivered = history(delivery_db, conversation)
        final, = delivered["turns"]
        assert final["id"] == turn_id
        assert searches[0] == {"query": '{ resource.service.name = "saved" }', "start": "1700000000",
                               "end": "1700000060", "limit": "2" if outcome == "default-limit" else "1"}
        if not expect_recovery:
            assert final["status"] == "failed" and final["assistant_message_id"] is None
            assert final["error_code"] == ("execution_interrupted" if untracked else "turn_recovery_unproven")
            assert len(model_requests) == 1
            assert len(searches) == (2 if outcome == "retired-during-reread" else 1)
            return
        assert final["status"] == "handed_off" and final["result_type"] == "report"
        assert delivered["messages"][-1]["content"] == "Continued"
        assert searches[1:] == [{"query": '{ resource.service.name = "refresh" }', "start": "1700000000",
                                 "end": "1700000060", "limit": "1"}]
        _, messages = model_requests
        batch, = [message["tool_calls"] for message in messages if "tool_calls" in message]
        assert batch == calls
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in messages if message["role"] == "tool"]
        assert [call_id for call_id, _ in results] == ["saved", "rejected", "refresh", "bounded"]
        assert results[0][1] == saved
        assert results[1][1] == {"status": "failed", "error_code": "trace_limit", "evidence_ids": [], "requeried": False}
        assert results[3][1] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        new = results[2][1]
        assert new["recovery_observation"] == "new"
        if outcome == "disconnect":
            assert new == {"status": "failed", "error_code": "tempo_http_error", "evidence_ids": [],
                           "requeried": False, "recovery_observation": "new"}
        else:
            assert new["status"] == "success" and new["data"]["data"]["traces"] == [{"traceID": "fresh"}]
            assert new["evidence_ids"] != saved["evidence_ids"]
        owner = _row(delivery_db, "SELECT worker_run_id,recovered_run_id,recovery_count,model_turn,recovery_frontier "
                                  "FROM turns WHERE id=%s AND job_id=%s", (turn_id, job_id))
        assert owner.pop("worker_run_id") not in (None, exited)
        assert owner == {"recovered_run_id": exited, "recovery_count": 1, "model_turn": 2, "recovery_frontier": None}
        with delivery_db.connection() as conn:
            rows = conn.execute("SELECT call_id,id::text,source,target FROM turn_evidence "
                                "WHERE turn_id=%s AND model_turn=1 ORDER BY call_id", (turn_id,)).fetchall()
        expected = [("saved", saved["evidence_ids"][0])]
        if outcome == "new":
            expected.insert(0, ("refresh", new["evidence_ids"][0]))
        assert rows == [{"call_id": call_id, "id": evidence_id, "source": "tempo", "target": "search"}
                        for call_id, evidence_id in expected]

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(recover())


@pytest.mark.parametrize("outcome", [
    "fresh", "disconnect", "retired", "retired-during-read", "selection-during-read",
    "changed-origin", "egress-denied", "changed-policy", "masked-trace-shape", "lossy-jsonb",
    "changed-target-during-read", "mixed-tools", "later-round",
])
def test_worker_recovers_first_tempo_trace_batch_without_wal(delivery_db, monkeypatch, _local_tokenizer, outcome):
    api_origin, tempo_origin = "http://testserver", "https://tempo.test"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="fixture", auth_password="fixture-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="fixture-model-key",
        thinking="disabled", allow_egress=True, origins=(api_origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32, token_counter=_local_tokenizer,
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000,
        report_retention_seconds=3600, report_retention_max_bytes=1_000_000,
        tempo_url=tempo_origin, tempo_timeout=1, tempo_max_response=2048, tempo_bearer_token="fixture-tempo-token",
    )
    if outcome == "masked-trace-shape":
        settings = replace(settings, sensitive_fields=("batches",))
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    calls = [_request(call_id, "tempo_read_trace", {"trace_id": trace_id}) for call_id, trace_id in (
        ("saved", "Trace_Original"), ("rejected", "invalid/id"),
        ("refresh", "Trace_New"), ("bounded", "Trace_New"),
    )]
    if outcome == "mixed-tools":
        calls[-1] = _request("bounded", "tempo_discover", {"operation": "tags"})
    reads, requests, interrupted = [], [], []

    def change_selection(conn):
        investigation_id = uuid4()
        conn.execute(
            "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,"
            "request_id,status,model_context) SELECT %s,conversation_id,user_message_id,id,id,"
            "%s,'running','[]'::jsonb FROM turns WHERE id=%s",
            (investigation_id, uuid4(), turn_id),
        )
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (investigation_id, conversation_id))

    def upstream(request):
        assert request.method == "GET" and request.url.host == "tempo.test" and not request.url.query
        assert request.headers["Authorization"] == "Bearer fixture-tempo-token"
        reads.append(request.url.path)
        if len(reads) == 1:
            batch = {"note": "fixture-tempo-token"}
            if outcome == "lossy-jsonb":
                # jsonb converts this exponent into a decimal integer; loading
                # it and re-encoding would silently change model-visible JSON.
                batch["numeric_attribute"] = 1e20
            return httpx.Response(206, json={"batches": [batch]})
        assert len(reads) == 2, "recovery retried or dispatched another logical call"
        if outcome == "disconnect":
            raise httpx.ReadError("fixture disconnect", request=request)
        if outcome == "retired-during-read":
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        elif outcome in {"selection-during-read", "changed-target-during-read"}:
            with delivery_db.connection() as conn:
                if outcome == "selection-during-read":
                    change_selection(conn)
                else:
                    conn.execute("UPDATE turn_evidence SET target='trace:Other' WHERE turn_id=%s", (turn_id,))
        return httpx.Response(200, json={"batches": []})

    monkeypatch.setattr("faultlens.tools.tempo.TempoAdapter", partial(TempoAdapter, transport=httpx.MockTransport(upstream)))

    async def model(_settings, messages, *, tools):
        requests.append(messages)
        assert "tempo_read_trace" in {schema["function"]["name"] for schema in tools}
        if outcome == "later-round" and len(requests) == 1:
            # A deterministic rejection advances the model with no Tempo I/O.
            return _tool_response(_request("first-round", "tempo_read_trace", {"trace_id": "invalid/id"}))
        if len(requests) == (2 if outcome == "later-round" else 1):
            return _tool_response(*calls)
        assert outcome in {"fresh", "disconnect"} and len(requests) == 2, "unproven recovery reached the model"
        return _response()

    monkeypatch.setattr(worker, "complete_conversation", model)
    assemble = worker.assemble_claimed_turn

    def serial_batch(**kwargs):
        turn = assemble(**kwargs)
        turn.tool_execution_mode = lambda _: ExecutionMode.SERIAL
        return turn

    monkeypatch.setattr(worker, "assemble_claimed_turn", serial_batch)

    def interrupt_before_end(_pool, event, *, attempt_id):
        # Drop all WAL from the exited Worker; its evidence transaction is real.
        if event.kind is ToolWalEventKind.END and event.identity.call_id != "first-round":
            assert event.identity.call_id == "saved"
            interrupted.append((UUID(event.identity.worker_run_id), event.result))
            raise _Interrupted

    async def one_queue_job(queue, **_):
        queue_worker = await queue.job_manager.register_worker()
        job = await queue.job_manager.fetch_job(["conversations"], queue_worker)
        assert job is not None and job.id == job_id
        await queue.tasks[job.task_name](SimpleNamespace(job=job), **job.task_kwargs)
        await queue.job_manager.finish_job(job, Status.SUCCEEDED, delete_job=False)

    monkeypatch.setattr(App, "run_worker_async", one_queue_job)

    with TestClient(create_app(), base_url=api_origin, headers={"Origin": api_origin}) as client:
        assert client.get("/api/conversations").status_code == 401
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201
        conversation_id = created.json()["id"]
        url = f"/api/conversations/{conversation_id}"
        accepted = client.post(f"{url}/messages", json={"content": "Inspect the service traces", "submission_id": str(uuid4())})
        assert accepted.status_code == 202
        turn_id = accepted.json()["id"]
        job_id = _row(delivery_db, "SELECT job_id FROM turns WHERE id=%s", (turn_id,))["job_id"]

        untracked = outcome in {"mixed-tools", "later-round", "lossy-jsonb"}

        async def recover():
            nonlocal settings
            with monkeypatch.context() as outage:
                outage.setattr(bootstrap, "record_tool_wal", interrupt_before_end)
                with pytest.raises(_Interrupted):
                    await worker.run()
            (exited, saved), = interrupted
            assert reads == ["/api/traces/Trace_Original"]
            assert _row(delivery_db, "SELECT 1 FROM investigation_tool_calls WHERE turn_id=%s", (turn_id,)) is None
            with delivery_db.connection() as conn:
                conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=74 WHERE id=%s", (exited,))
            await supervisor.reconcile(settings, delivery_db, exited)
            staged, = client.get(url).json()["turns"]
            assert (staged["id"], staged["status"]) == (turn_id, "failed" if untracked else "queued")
            if outcome == "retired":
                cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
            elif outcome == "changed-origin":
                settings = replace(settings, tempo_url=tempo_origin + "/")
            elif outcome == "egress-denied":
                settings = replace(settings, allow_egress=False)
            elif outcome == "changed-policy":
                settings = replace(settings, sensitive_fields=("batches",))
            if not untracked:
                await worker.run()
            return saved

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            saved = runner.run(recover())

        response = client.get(url)
        assert response.status_code == 200
        delivered = response.json()
        final, = delivered["turns"]
        assert final["id"] == turn_id
        second_read = outcome in {"fresh", "disconnect", "retired-during-read", "selection-during-read", "changed-target-during-read"}
        assert reads == ["/api/traces/Trace_Original"] + (["/api/traces/Trace_New"] if second_read else [])
        if outcome not in {"fresh", "disconnect"}:
            assert final["status"] == "failed" and final["assistant_message_id"] is None
            assert final["error_code"] == ("execution_interrupted" if untracked else "turn_recovery_unproven")
            assert len(requests) == (2 if outcome == "later-round" else 1)
            return
        assert (final["status"], final["result_type"]) == ("handed_off", "report")
        assert delivered["messages"][-1]["content"] == "Continued"
        _, messages = requests
        batch, = [message["tool_calls"] for message in messages if "tool_calls" in message]
        assert batch == calls
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in messages if message["role"] == "tool"]
        assert [call_id for call_id, _ in results] == ["saved", "rejected", "refresh", "bounded"]
        assert results[0][1] == saved
        assert saved["data"]["data"] == {"batches": [{"note": "[REDACTED]"}]}
        assert saved["completeness"] == "partial" and saved["warnings"] == ["tempo_partial_response"]
        assert results[1][1] == {"status": "failed", "error_code": "invalid_trace_id", "evidence_ids": [], "requeried": False}
        fresh = results[2][1]
        if outcome == "disconnect":
            assert fresh == {"status": "failed", "error_code": "tempo_http_error", "evidence_ids": [],
                             "requeried": False, "recovery_observation": "new"}
        else:
            assert fresh["status"] == "success" and fresh["recovery_observation"] == "new"
            assert fresh["data"]["data"] == {"batches": []} and fresh["completeness"] == "empty"
            assert fresh["evidence_ids"] != saved["evidence_ids"]
        assert results[3][1] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        # The authoritative observation still belongs to the original logical
        # key, and a fresh observation uses its sibling's key in that same batch.
        with delivery_db.connection() as conn:
            rows = conn.execute(
                "SELECT call_id,id::text,model_turn FROM turn_evidence WHERE conversation_id=%s AND turn_id=%s ORDER BY call_id",
                (conversation_id, turn_id),
            ).fetchall()
        expected = [{"call_id": "saved", "id": saved["evidence_ids"][0], "model_turn": 1}]
        if outcome == "fresh":
            expected.insert(0, {"call_id": "refresh", "id": fresh["evidence_ids"][0], "model_turn": 1})
        assert rows == expected


@contextmanager
def _loopback_prometheus():
    upstream = PrometheusFixture()
    try:
        yield upstream
    finally:
        upstream.close()


@pytest.mark.parametrize("rejected_args, replacement_settings", [
    ({"query": "never-send", "mode": "instant", "unexpected": True}, {}),
    ({"query": "never-send", "mode": "instant", "at": "not-a-time"}, {}),
    ({"query": "never-send", "mode": "instant", "unexpected": True},
     {"sensitive_patterns": ("^invalid_observation_arguments$",)}),
], ids=["schema", "domain-parse", "rejection-not-safe-under-current-policy"])
def test_assembled_replacement_does_not_spend_reread_on_a_rejected_prometheus_call(
    delivery_db, _local_tokenizer, rejected_args, replacement_settings,
):
    with _loopback_prometheus() as upstream:
        calls = (
            _request("rejected", args=rejected_args),
            _request("refresh", args={"query": "up", "mode": "instant"}),
            _request("bounded", args={"query": "process_start_time_seconds", "mode": "instant"}),
        )
        rejection = {"status": "failed", "error_code": "invalid_observation_arguments",
                     "evidence_ids": [], "requeried": False}
        original = _claimed_turn(delivery_db, None, model_turn=0)

        async def initial(_settings, messages, *, tools):
            return _tool_response(*calls)

        turn = _assembled(delivery_db, original, _local_tokenizer, initial, prometheus_url=upstream.url)
        turn.tool_execution_mode = lambda _name: ExecutionMode.SERIAL
        wal = turn.tool_wal

        async def interrupted_end(event):
            if event.kind is ToolWalEventKind.END:
                assert event.identity.call_id == "rejected" and event.result == rejection
                raise _Interrupted
            await wal(event)

        turn.tool_wal = interrupted_end
        with pytest.raises(_Interrupted):
            asyncio.run(run_turn(turn))
        assert upstream.calls == []

        replacement = _replace_owner(delivery_db, original)
        requests = []

        async def model(_settings, messages, *, tools):
            requests.append(messages)
            assert tools and {tool["function"]["name"] for tool in tools}.isdisjoint({"tcp_tls_check", "http_health_check"})
            return _response()

        result = asyncio.run(run_turn(_assembled(
            delivery_db, replacement, _local_tokenizer, model, recovering=True, prometheus_url=upstream.url,
            **replacement_settings,
        )))
        if replacement_settings:
            assert result.error_code == "turn_recovery_unproven"
            assert upstream.calls == requests == []
            return
        assert (result.status, result.model_turn) == (AgentRunStatus.REPORT, 2)
        assert upstream.calls == ["/api/v1/query?query=up"]

        messages, = requests
        batch, = [message["tool_calls"] for message in messages if "tool_calls" in message]
        assert batch == list(calls)
        results = [(message["tool_call_id"], json.loads(message["content"]))
                   for message in messages if message["role"] == "tool"]
        assert [call_id for call_id, _ in results] == ["rejected", "refresh", "bounded"]
        assert results[0][1] == rejection
        refreshed = results[1][1]
        assert refreshed["status"] == "success" and refreshed["recovery_observation"] == "new"
        evidence_id, = refreshed["evidence_ids"]
        assert _row(delivery_db, "SELECT conversation_id,turn_id,model_turn,call_id FROM turn_evidence WHERE id=%s",
                    (UUID(evidence_id),)) == {"conversation_id": original[0], "turn_id": original[1],
                                               "model_turn": 1, "call_id": "refresh"}
        assert results[2][1] == {"status": "unknown", "error_code": "tool_outcome_unknown"}
        delivered = history(delivery_db, original[0])
        saved_turn, = delivered["turns"]
        assert (saved_turn["id"], saved_turn["status"]) == (original[1], "handed_off")
        assert delivered["messages"][-1]["content"] == "Continued"


@pytest.mark.parametrize("replacement_settings", [
    {"allow_egress": False}, {"prometheus_url": "https://different.test"},
    {"prometheus_url": None}, {"sensitive_patterns": ("process_start_time_seconds",)},
], ids=["egress-disabled", "changed-source", "missing-source", "changed-sensitive-policy"])
def test_assembled_replacement_refuses_unusable_proof_without_model_or_source(
    delivery_db, monkeypatch, _local_tokenizer, replacement_settings,
):
    def forbidden_source(request):
        pytest.fail(f"unusable proof made an external observation: {request.url.path}")

    _metric_transport(monkeypatch, forbidden_source)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("query", args={"mode": "instant", "query": "process_start_time_seconds"}))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)

    async def before_dispatch(event):
        if event.kind is ToolWalEventKind.START:
            raise _Interrupted

    turn.tool_wal = before_dispatch
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    replacement = _replace_owner(delivery_db, original)

    async def forbidden_model(*args, **kwargs):
        pytest.fail("unusable proof made a model call")

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, forbidden_model,
                                            recovering=True, **replacement_settings)))
    assert result.error_code == "turn_recovery_unproven"
    after, = history(delivery_db, original[0])["turns"]
    assert after["status"] == "failed" and after["assistant_message_id"] is None


@pytest.mark.parametrize("countdown", ["selection", "retirement", "target"])
def test_assembled_replacement_rechecks_proof_at_actual_model_admission(
    delivery_db, monkeypatch, _local_tokenizer, countdown,
):
    """A change after consuming the proof but before HTTP admission is still a refusal."""
    queries = []

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, json={"status": "success", "data": []})

    _metric_transport(monkeypatch, upstream)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("saved", args=_METRIC_ARGS))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)

    async def interrupted_end(event):
        if event.kind is ToolWalEventKind.END:
            raise _Interrupted

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    replacement = _replace_owner(delivery_db, original)
    consume = PostgresTurnRecovery.begin_continuation

    @contextmanager
    def changed_between_admissions(self, snapshot):
        with consume(self, snapshot):
            yield
        if countdown == "retirement":
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        elif countdown == "target":
            with delivery_db.connection() as conn:
                changed = conn.execute(
                    "UPDATE turn_evidence SET target='changed-after-proof' WHERE turn_id=%s AND target='query'",
                    (original[1],),
                )
                assert changed.rowcount == 1
        else:
            with delivery_db.connection() as conn:
                conn.execute(
                    "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,request_id,job_id,status,model_context) "
                    "SELECT %s,t.conversation_id,t.user_message_id,t.id,t.id,%s,t.job_id,'queued','[]'::jsonb FROM turns t WHERE t.id=%s",
                    (uuid4(), uuid4(), original[1]),
                )

    monkeypatch.setattr(PostgresTurnRecovery, "begin_continuation", changed_between_admissions)

    async def forbidden_model(*args, **kwargs):
        pytest.fail("stale recovery proof reached the model")

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, forbidden_model, recovering=True)))
    assert result.error_code == "turn_recovery_unproven" and queries == ["up"]
    after, = history(delivery_db, original[0])["turns"]
    assert after["status"] == "failed" and after["assistant_message_id"] is None


@pytest.mark.parametrize("cancel_before_replacement", [False, True])
def test_supervisor_stages_proven_doing_job_for_same_turn_or_queued_cancellation(
    delivery_db, isolated_delivery_settings, monkeypatch, _local_tokenizer, cancel_before_replacement,
):
    """Use the native queue API in-process; fixture only simulates the exit proof and crash."""
    _metric_transport(monkeypatch, lambda _: httpx.Response(200, json={"status": "success", "data": []}))
    conversation = create_conversation(delivery_db)["id"]
    queue, task, _ = create_queue(isolated_delivery_settings)
    accepted = submit(delivery_db, task, conversation, "why is the service down?", uuid4(), "fixture")
    turn_id, worker_id = accepted["id"], uuid4()
    attempt = uuid4()

    async def scenario():
        async with queue.open_async():
            queue_worker = await queue.job_manager.register_worker()
            job = await queue.job_manager.fetch_job(["conversations"], queue_worker)
            assert job is not None
            with delivery_db.connection() as conn:
                conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker_id,))
                conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                             (attempt, worker_id, turn_id))

            async def initial(_settings, messages, *, tools):
                return _tool_response(_request("saved", args=_METRIC_ARGS))

            turn = _assembled(delivery_db, (conversation, turn_id, attempt, worker_id), _local_tokenizer, initial)
            wal = turn.tool_wal

            async def interrupted_end(event):
                if event.kind is ToolWalEventKind.END:
                    raise _Interrupted
                await wal(event)

            turn.tool_wal = interrupted_end
            with pytest.raises(_Interrupted):
                await run_turn(turn)
            with pytest.raises(ValueError):
                await supervisor.reconcile(isolated_delivery_settings, delivery_db, worker_id)
            assert history(delivery_db, conversation)["turns"][0]["status"] == "running"
            with delivery_db.connection() as conn:
                conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=74 WHERE id=%s", (worker_id,))
            await supervisor.reconcile(isolated_delivery_settings, delivery_db, worker_id)
            await supervisor.reconcile(isolated_delivery_settings, delivery_db, worker_id)
            staged, = history(delivery_db, conversation)["turns"]
            assert (staged["id"], staged["status"]) == (turn_id, "queued")
            jobs = await queue.job_manager.list_jobs_async(queue="conversations", status="todo")
            assert [item.id for item in jobs] == [job.id]
            if cancel_before_replacement:
                assert cancel_turn(delivery_db, conversation, turn_id)["status"] == "cancelled"
            else:
                state = _row(delivery_db, "SELECT attempt_id,worker_run_id,recovery_count,recovered_run_id,"
                             "recovery_frontier IS NOT NULL AS has_frontier FROM turns WHERE id=%s", (turn_id,))
                assert state == {"attempt_id": None, "worker_run_id": None, "recovery_count": 1,
                                 "recovered_run_id": worker_id, "has_frontier": True}

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())


def test_later_unrecorded_model_invocation_clears_an_older_proven_batch(delivery_db, monkeypatch, _local_tokenizer):
    queries = []

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, json={"status": "success", "data": []})

    _metric_transport(monkeypatch, upstream)
    original = _claimed_turn(delivery_db, None, model_turn=0)

    async def interrupted_model(_settings, messages, *, tools):
        if messages[-1]["role"] == "tool":
            assert json.loads(messages[-1]["content"])["status"] == "success"
            # The next model request started but no response/WAL is durable.
            raise _Interrupted
        return _tool_response(_request("first", args=_METRIC_ARGS))

    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(_assembled(delivery_db, original, _local_tokenizer, interrupted_model)))
    assert queries == ["up"]
    assert _row(delivery_db, "SELECT status FROM investigation_tool_calls WHERE turn_id=%s", (original[1],)) == {
        "status": "completed",
    }
    replacement = _replace_owner(delivery_db, original)

    async def forbidden(*args):
        pytest.fail("recovery from the old completed batch would skip an unrepresented model invocation")

    result, _ = _recover(delivery_db, replacement, forbidden, replay_read_only={"prometheus_query": forbidden})
    assert result.error_code == "turn_recovery_unproven"
    assert queries == ["up"]


@pytest.mark.parametrize("conflict", [
    "arguments", "order", "selection", "recovery-selection", "deleted-with-end", "deleted-without-end", "expired", "owner",
    "recovery-connection", "egress-denied", "evidence-connection", "evidence-duration", "expired-after-load",
    "retired-before-load", "retired-during-requery",
])
def test_postgres_recovery_rejects_mismatched_prometheus_proof(delivery_db, monkeypatch, _local_tokenizer, conflict):
    queries = []

    def upstream(request):
        queries.append(request.url.params["query"])
        return httpx.Response(200, json={"status": "success", "data": []})

    _metric_transport(monkeypatch, upstream)
    selected = None
    if conflict == "selection":
        conversation, _, seed = _seed_turn(delivery_db)
        selected = deliver_turn(delivery_db, conversation, seed, [],
                                AgentRunResult(AgentRunStatus.HANDOFF, report="Need more metrics"))
        assert running_investigation_context(delivery_db, conversation) == selected
    else:
        conversation = None
    original = _claimed_turn(delivery_db, None, model_turn=0, conversation_id=conversation)

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("retained", args=_METRIC_ARGS), _request("sibling", args=_METRIC_ARGS))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    # Make the injected process stop deterministic. A semaphore slot is
    # released before WAL End, so concurrency=1 alone still lets a sibling
    # start while this fixture is waiting to commit that End.
    turn.tool_execution_mode = lambda _: ExecutionMode.SERIAL
    execute = turn.execute_tool

    async def dispatch(call):
        if conflict == "arguments":
            call = {**call, "arguments": {**call["arguments"], "query": "down"}}
        elif conflict == "order":
            call = {**call, "identity": replace(call["identity"], call_index=1)}
        return await execute(call)

    async def interrupt(event):
        if event.kind is ToolWalEventKind.END:
            if conflict == "deleted-with-end":
                try:
                    record_tool_wal(delivery_db, event, attempt_id=original[2])
                except Exception as exc:
                    pytest.fail(f"fixture could not commit WAL End: {type(exc).__name__}")
            raise _Interrupted
        record_tool_wal(delivery_db, event, attempt_id=original[2])

    turn.execute_tool, turn.tool_wal = dispatch, interrupt
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    assert queries == ["down" if conflict == "arguments" else "up"]
    saved_wal = _row(delivery_db, "SELECT status,result FROM investigation_tool_calls WHERE turn_id=%s AND call_id='retained'", (original[1],))
    if conflict == "deleted-with-end":
        assert saved_wal["status"] == "completed" and saved_wal["result"]["status"] == "success"
    else:
        assert saved_wal == {"status": "running", "result": None}
    replacement = _replace_owner(delivery_db, original)
    if conflict == "selection":
        # Terminalize the originally selected Investigation without cancelling
        # this Turn; cancellation fencing would otherwise mask the selection fence.
        with delivery_db.connection() as conn:
            conn.execute("UPDATE investigations SET status='completed' WHERE id=%s", (selected,))
    if conflict.startswith("deleted"):
        with delivery_db.connection() as conn:
            conn.execute("DELETE FROM turn_evidence WHERE turn_id=%s", (original[1],))
    elif conflict == "expired":
        with delivery_db.connection() as conn:
            conn.execute("UPDATE turn_evidence SET executed_at=now()-interval '31 days' WHERE turn_id=%s", (original[1],))
    elif conflict == "evidence-connection":
        with delivery_db.connection() as conn:
            conn.execute("UPDATE turn_evidence SET connection_id='https://different.test' WHERE turn_id=%s", (original[1],))
    elif conflict == "evidence-duration":
        with delivery_db.connection() as conn:
            conn.execute("UPDATE turn_evidence SET query_duration_ms=query_duration_ms+1 WHERE turn_id=%s", (original[1],))
    elif conflict == "retired-before-load":
        cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
    elif conflict == "expired-after-load":
        load = PostgresTurnRecovery.load

        async def expire_after_load(self):
            snapshot = await load(self)
            assert snapshot.frontier is not None
            with delivery_db.connection() as conn:
                conn.execute("UPDATE turn_evidence SET executed_at=now()-interval '31 days' WHERE turn_id=%s", (original[1],))
            return snapshot

        monkeypatch.setattr(PostgresTurnRecovery, "load", expire_after_load)

    rereads = []

    async def reread(call):
        rereads.append(call.call_id)
        cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        return {"status": "success", "data": {"synthetic": "new observation"}}

    async def forbidden(*args):
        pytest.fail("a mismatched receipt or claim reached model/requery")

    result, _ = _recover(
        delivery_db, original if conflict == "owner" else replacement, forbidden,
        selected_investigation_id=uuid4() if conflict == "recovery-selection" else selected,
        prometheus_connection_id={"recovery-connection": "https://different.test", "egress-denied": None}.get(conflict, _METRIC_URL),
        replay_read_only={"prometheus_query": reread if conflict == "retired-during-requery" else forbidden},
    )
    assert rereads == (["sibling"] if conflict == "retired-during-requery" else [])
    assert result.error_code == ("turn_recovery_owner_lost" if conflict == "owner" else "turn_recovery_unproven")
    after = history(delivery_db, original[0])["turns"][-1]
    assert after["id"] == original[1] and after["assistant_message_id"] is None
    assert after["status"] == ("running" if conflict == "owner" else "failed")


@pytest.mark.parametrize("imported", ["formal", "reference", "summary"])
def test_recovery_refuses_a_batch_that_saw_independently_retained_context(delivery_db, monkeypatch, _local_tokenizer, imported):
    report = "A retained report not safe to reuse without checking availability."
    conversation, _, seed = _seed_turn(delivery_db)
    source = deliver_turn(delivery_db, conversation, seed, [], AgentRunResult(AgentRunStatus.REPORT, report=report))
    original = _claimed_turn(delivery_db, None, model_turn=0, conversation_id=conversation if imported == "formal" else None)
    with delivery_db.connection() as conn:
        if imported == "reference":
            conn.execute(
                "INSERT INTO message_investigation_references(message_id,conversation_id,investigation_id) "
                "SELECT user_message_id,conversation_id,%s FROM turns WHERE id=%s", (source, original[1]),
            )
        elif imported == "summary":
            conn.execute("UPDATE conversations SET context_summary=%s WHERE id=%s", (Jsonb({"content": report}), original[0]))
    _metric_transport(monkeypatch, lambda request: httpx.Response(200, json={"status": "success", "data": []}))

    async def initial(_settings, messages, *, tools):
        assert report in json.dumps(messages)
        return _tool_response(_request("retained", args=_METRIC_ARGS))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    wal = turn.tool_wal

    async def interrupted_end(event):
        if event.kind is ToolWalEventKind.END:
            assert event.result["status"] == "success"
            raise _Interrupted
        await wal(event)

    turn.tool_wal = interrupted_end
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    cleanup_reports(delivery_db, 31_536_000, 0)
    replacement = _replace_owner(delivery_db, original)

    async def forbidden(*args):
        pytest.fail("recovery from this batch could replay retired report material")

    result, _ = _recover(delivery_db, replacement, forbidden, replay_read_only={"prometheus_query": forbidden})
    assert result.error_code == "turn_recovery_unproven"


@pytest.mark.parametrize("terminal", ["cancelled", "failed"])
def test_turn_settlement_discards_partial_frontier_not_the_committed_observation(
    delivery_db, monkeypatch, _local_tokenizer, terminal,
):
    _metric_transport(monkeypatch, lambda request: httpx.Response(200, json={"status": "success", "data": []}))
    original = _claimed_turn(delivery_db, None, model_turn=0)
    conversation, turn_id, _, worker = original

    # The fresh claim must not depend on a timed frontier write/read before the
    # first model invocation; after proof exists, that write can no longer run.
    async def unexpected_initial_invalidate(self):
        pytest.fail("a claim with no stored frontier should not invalidate before its first request")

    monkeypatch.setattr(PostgresTurnRecovery, "invalidate", unexpected_initial_invalidate)

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("committed", args=_METRIC_ARGS))

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    wal = turn.tool_wal

    async def settle(event):
        if event.kind is ToolWalEventKind.END:
            assert event.result["status"] == "success"
            if terminal == "cancelled":
                assert cancel_turn(delivery_db, conversation, turn_id)["status"] == "cancelling"
            # Simulate final Worker/supervisor settlement via the SQL both use,
            # without starting a Worker, supervisor, or native API.
            with delivery_db.connection() as conn:
                if terminal == "failed":
                    conn.execute("UPDATE turns SET status='failed',error_code='execution_interrupted',"
                                 "error_message='stub interrupted' WHERE id=%s AND worker_run_id=%s", (turn_id, worker))
                else:
                    conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s AND worker_run_id=%s", (turn_id, worker))
            raise _Interrupted
        await wal(event)

    turn.tool_wal = settle
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    assert _row(delivery_db, "SELECT status,recovery_frontier,turn_checkpoint FROM turns WHERE id=%s", (turn_id,)) == {
        "status": terminal, "recovery_frontier": None, "turn_checkpoint": None,
    }
    assert _row(delivery_db, "SELECT count(*) AS n FROM turn_evidence WHERE turn_id=%s", (turn_id,))["n"] == 1


@pytest.mark.parametrize("probe_name", ["tcp_tls_check", "http_health_check"])
@pytest.mark.parametrize("wal_state", ["absent", "pending", "running"])
def test_recovery_reuses_only_the_same_logical_call_and_never_resends_an_uncertain_probe(
    delivery_db, probe_name, wal_state,
):
    reuse, same_args, probe = _request("reuse"), _request("fresh"), _request("probe", probe_name, {})
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(reuse, same_args, probe)]
    original = _claimed_turn(delivery_db, messages)
    recorded = (reuse, same_args) if wal_state == "absent" else (reuse, same_args, probe)
    _start(delivery_db, original, 1, *recorded)
    # A missing WAL row does not establish that the unfinished call never ran.
    _event(delivery_db, original, 1, reuse, ToolWalEventKind.END, {"status": "success", "sample": 41})
    if wal_state == "running":
        _event(delivery_db, original, 1, probe, ToolWalEventKind.RUNNING)
    replacement = _replace_owner(delivery_db, original)
    reread_ids = []

    async def replay(call):
        assert call.tool_name == "prometheus_query", "recovery must not replay a probe"
        reread_ids.append(call.call_id)
        return {"status": "success", "sample": 42}

    async def model(messages, tools):
        assert messages[1] == _assistant(reuse, same_args, probe)
        assert [message["tool_call_id"] for message in messages[2:]] == ["reuse", "fresh", "probe"]
        saved, fresh, uncertain = [json.loads(message["content"]) for message in messages[2:]]
        assert saved == {"status": "success", "sample": 41}
        assert fresh == {"status": "success", "sample": 42, "recovery_observation": "new"}
        assert uncertain == {
            "status": "unknown",
            "message": "探测结果未知。无法确认此前的探测是否已执行，因此为避免重复副作用，本次未重新发出探测。",
        }
        return _response()

    result, input_ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages),
        replay_read_only={"prometheus_query": replay, probe_name: replay},
    )
    assert reread_ids == ["fresh"]
    assert input_.run.execution_generation == (str(original[1]), 1)
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    history = asyncio.run(PostgresConversationRepository(delivery_db, *replacement).load())
    assert history.messages[-1]["content"] == "Continued"


def test_recovery_reuses_domain_result_committed_before_missing_wal_end(delivery_db):
    saved, fresh = _request("saved"), _request("fresh")  # Equal arguments, different logical calls.
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(saved, fresh)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, saved, fresh)
    _event(delivery_db, original, 1, saved, ToolWalEventKind.RUNNING)
    sample = {
        "status": "success", "samples": [[10, 0], [20, 1]],
        "evidence": {"ref": "synthetic-snapshot", "limits": ["bounded window"]},
    }
    domain = _FixtureDomainReceiptStore(delivery_db)
    domain.commit(ToolReceipt(
        RecoveryCall(str(original[0]), str(original[1]), 1, "saved", "prometheus_query", {"query": "up"}),
        "completed", sample,
    ))
    # The receipt survives independently of WAL End and of the old Worker claim.
    replacement = _replace_owner(delivery_db, original)
    rereads = []
    model_inputs = []

    async def reread(call):
        rereads.append(call.call_id)
        return {"status": "success", "samples": [[30, 0]]}

    async def model(messages, tools):
        model_inputs.append([
            (message["tool_call_id"], json.loads(message["content"]))
            for message in messages if message["role"] == "tool"
        ])
        return _response()

    result, input_ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages), domain=domain,
        replay_read_only={"prometheus_query": reread},
    )

    assert rereads == ["fresh"]
    assert model_inputs == [[
        ("saved", sample), ("fresh", {"status": "success", "samples": [[30, 0]], "recovery_observation": "new"}),
    ]]
    assert input_.run.execution_generation == (str(original[1]), 1)
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    delivered = history(delivery_db, original[0])
    assert [turn["id"] for turn in delivered["turns"]] == [original[1]]
    assert delivered["messages"][-1]["content"] == "Continued"


@pytest.mark.parametrize("conflict", [
    "wal-result", "checkpoint-result", "duplicate-receipt", "arguments", "tool-name",
    "call-id", "conversation", "turn", "later-model-turn",
])
def test_recovery_refuses_conflicting_domain_receipts_without_a_reread_or_model_call(delivery_db, conflict):
    pending, call = _request("pending"), _request("subject")
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(call, pending)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, call, pending)
    _event(delivery_db, original, 1, call, ToolWalEventKind.RUNNING)
    logical_call = RecoveryCall(str(original[0]), str(original[1]), 1, "subject", "prometheus_query", {"query": "up"})
    other_result = {"status": "success", "samples": [[10, 0]]}
    frontier_messages = messages
    domain = _FixtureDomainReceiptStore(delivery_db)
    if conflict == "wal-result":
        _event(delivery_db, original, 1, call, ToolWalEventKind.END, other_result)
    elif conflict == "checkpoint-result":
        frontier_messages = [*messages, {
            "role": "tool", "tool_call_id": "subject", "content": json.dumps(other_result),
        }]
    elif conflict == "duplicate-receipt":
        domain.commit(ToolReceipt(logical_call, "completed", other_result))
    else:
        mismatch = {
            "arguments": {"arguments": {"query": "down"}}, "tool-name": {"tool_name": "loki_query_logs"},
            "call-id": {"call_id": "different"}, "conversation": {"conversation_id": str(uuid4())},
            "turn": {"turn_id": str(uuid4())}, "later-model-turn": {"model_turn": 2},
        }[conflict]
        logical_call = replace(logical_call, **mismatch)
    domain.commit(ToolReceipt(logical_call, "completed", {"status": "success", "samples": [[10, 1]]}))
    replacement = _replace_owner(delivery_db, original)
    before = history(delivery_db, original[0])

    async def forbidden(*args):
        pytest.fail("a conflicting receipt allowed a reread or a model call")

    result, _ = _recover(
        delivery_db, replacement, forbidden, fixture_proof=(1, frontier_messages), domain=domain,
        replay_read_only={"prometheus_query": forbidden},
    )

    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_unproven"
    after = history(delivery_db, original[0])
    assert after["messages"] == before["messages"]
    assert [turn["id"] for turn in after["turns"]] == [original[1]]
    failed = after["turns"][0]
    assert failed["status"] == "failed" and failed["error_code"] == "turn_recovery_unproven"
    assert failed["assistant_message_id"] is None and failed["investigation_id"] is None


@pytest.mark.parametrize("terminal_status", ["completed", "cancelled"])
def test_recovered_report_cannot_change_a_terminal_selected_investigation(delivery_db, terminal_status):
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need more evidence"),
    )
    selected = running_investigation_context(delivery_db, conversation)
    assert selected is not None and selected == investigation

    # The recovery caller carries the earlier selection, not a fresh selection
    # at delivery time. Terminalize it without creating two active Turns.
    if terminal_status == "completed":
        _, _, final_turn = _seed_turn(delivery_db, conversation)
        assert deliver_turn(
            delivery_db, conversation, final_turn, [],
            AgentRunResult(AgentRunStatus.REPORT, report="Original report"),
            selected_investigation_id=selected,
        ) == selected
    else:
        assert cancel(delivery_db, selected)["status"] == "cancelled"
    terminal_view = investigation_view(delivery_db, selected)
    assert terminal_view["status"] == terminal_status
    assert terminal_view["report"] == ("Original report" if terminal_status == "completed" else None)

    call = _request("query")
    messages = [{"role": "user", "content": "why is the service down?"}, _assistant(call)]
    original = _claimed_turn(delivery_db, messages, conversation_id=conversation)
    saved = {"status": "success", "sample": 41}
    _start(delivery_db, original, 1, call)
    _event(delivery_db, original, 1, call, ToolWalEventKind.END, saved)
    replacement = _replace_owner(delivery_db, original)
    before = history(delivery_db, conversation)

    async def model(messages, tools):
        assert messages[-1]["tool_call_id"] == "query"
        assert json.loads(messages[-1]["content"]) == saved
        return _response()

    result, _ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages), selected_investigation_id=selected,
    )
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2

    # A report was produced, but ordinary Turn delivery must reject it.
    after = history(delivery_db, conversation)
    assert after["messages"] == before["messages"]
    assert after["active_investigation"] == before["active_investigation"]
    assert len(after["turns"]) == len(before["turns"])
    recovered = after["turns"][-1]
    assert recovered["id"] == original[1]
    assert recovered["status"] == "failed" and recovered["error_code"] == "investigation_context_stale"
    assert recovered["investigation_id"] is None and recovered["assistant_message_id"] is None
    assert investigation_view(delivery_db, selected) == terminal_view


@pytest.mark.parametrize("missing_start", ["all", "interior", "trailing"])
def test_postgres_does_not_resume_a_wal_prefix_or_checkpoint_without_frontier_proof(delivery_db, missing_start):
    first, missed, later = _request("first"), _request("missed"), _request("later")
    conversation, _, older_turn = _seed_turn(delivery_db)
    prior = [{"role": "user", "content": "Earlier question"}, {"role": "assistant", "content": "Earlier answer"}]
    deliver_turn(delivery_db, conversation, older_turn, prior, AgentRunResult(AgentRunStatus.NONE, report="Earlier answer"))
    plausible = [{"role": "user", "content": "Inspect the service"}, _assistant(first)]
    original = _claimed_turn(delivery_db, plausible, conversation_id=conversation)
    if missing_start != "all":
        _start(delivery_db, original, 1, first)
        _event(delivery_db, original, 1, first, ToolWalEventKind.END, {"status": "success", "sample": 41})
    if missing_start == "interior":
        _start(delivery_db, original, 3, later)
    if missing_start == "trailing":
        # Precisely reproduce the best-effort missing Start window: existing
        # batch 1 remains intact even though batch 2 ran without a durable row.
        with delivery_db.connection() as conn:
            conn.execute("CREATE FUNCTION reject_start() RETURNS trigger LANGUAGE plpgsql AS $$ "
                         "BEGIN RAISE EXCEPTION 'fixture Start loss'; END $$")
            conn.execute("CREATE TRIGGER reject_start BEFORE INSERT ON investigation_tool_calls "
                         "FOR EACH ROW WHEN (NEW.model_turn = 2) EXECUTE FUNCTION reject_start()")
        observations = []

        async def original_observation(call):
            observations.append(call.call_id)
            return {"status": "success"}

        asyncio.run(execute_batch(
            [ToolCall(missed["id"], missed["function"]["name"], {"query": "up"})], original_observation,
            wal=lambda event: record_tool_wal(delivery_db, event),
            wal_identity=ToolWalIdentity(str(original[0]), str(original[1]), 2, "", str(original[3])),
        ))
        assert observations == ["missed"]

    replacement = _replace_owner(delivery_db, original)
    snapshot = asyncio.run(PostgresTurnRecovery(delivery_db, *replacement).load())
    assert snapshot.session_checkpoint == prior
    assert snapshot.turn_checkpoint == plausible
    assert [receipt.call.model_turn for receipt in snapshot.wal] == {"all": [], "interior": [1, 3], "trailing": [1]}[missing_start]
    assert snapshot.frontier is None

    async def forbidden(*args):
        pytest.fail("model or replay admitted despite missing frontier proof")

    result, _ = _recover(delivery_db, replacement, forbidden, replay_read_only={"prometheus_query": forbidden})
    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_unproven"
    assert _row(delivery_db, "SELECT status,error_code,model_turn,turn_checkpoint FROM turns WHERE id=%s", (original[1],)) == {
        "status": "failed", "error_code": "turn_recovery_unproven", "model_turn": 1, "turn_checkpoint": plausible,
    }
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0


@pytest.mark.parametrize("replay_needed", [False, True])
def test_owner_replacement_after_snapshot_prevents_model_or_replay_and_delivery(delivery_db, replay_needed):
    call = _request("query")
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(call)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, call)
    if not replay_needed:
        _event(delivery_db, original, 1, call, ToolWalEventKind.END, {"status": "success"})
    replacement = _replace_owner(delivery_db, original)
    postgres = PostgresTurnRecovery(delivery_db, *replacement)
    repository = PostgresConversationRepository(delivery_db, *replacement)
    latest = None

    class ReplacedAfterLoad(_FixtureRecoverySource):
        async def load(self):
            snapshot = await super().load()
            nonlocal latest
            latest = _replace_owner(delivery_db, replacement)
            return snapshot

    async def forbidden(*args):
        pytest.fail("stale caller reached external work or delivery")

    run = AgentRunInput([], forbidden, conversation_id=str(original[0]))
    turn_input = TurnInput(run, forbidden, turn_id=str(original[1]), worker_run_id=str(replacement[3]))
    result = asyncio.run(recover_turn(
        turn_input, ReplacedAfterLoad(postgres, 1, messages), replay_read_only={"prometheus_query": forbidden},
    ))
    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_owner_lost"

    # The normal delivery seam also rejects an explicit write from the stale claim.
    asyncio.run(repository.deliver(
        [], AgentRunResult(AgentRunStatus.FAILED, error_code="stale"), summary=None, sensitive_processed=False,
    ))
    assert _row(delivery_db, "SELECT status,worker_run_id,error_code,turn_checkpoint FROM turns WHERE id=%s", (original[1],)) == {
        "status": "running", "worker_run_id": latest[3], "error_code": None, "turn_checkpoint": messages,
    }


@pytest.mark.parametrize("change", [None, "prior-retired", "prior-body-changed", "prior-authority-missing",
                                    "session-checkpoint-changed", "session-checkpoint-after-load",
                                    "prior-body-during-reread"])
def test_claimed_turn_resumes_second_passive_batch_only_with_verified_prefix(
    delivery_db, monkeypatch, _local_tokenizer, change,
):
    queries = []
    prior_id = None

    def change_prior_body(conn):
        changed = conn.execute("UPDATE turn_evidence SET value=jsonb_set(value,'{data,result,0,value,1}', '\"99\"') "
                               "WHERE id=%s", (prior_id,))
        assert changed.rowcount == 1

    def upstream(request):
        query = request.url.params["query"]
        queries.append(query)
        if change == "prior-body-during-reread" and query == "scrape_duration_seconds":
            with delivery_db.connection() as conn:
                change_prior_body(conn)
        return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [1700000000, "42"]}]}})

    _metric_transport(monkeypatch, upstream)
    early = _claimed_turn(delivery_db, None, model_turn=0)

    async def earlier(_settings, messages, *, tools):
        return _response()

    assert asyncio.run(run_turn(_assembled(delivery_db, early, _local_tokenizer, earlier))).status is AgentRunStatus.NONE
    with delivery_db.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now() WHERE id=%s", (early[3],))
    original = _claimed_turn(delivery_db, None, model_turn=0, conversation_id=early[0])
    first = _request("observation", args=_METRIC_ARGS)
    second = _request("observation-again", args={**_METRIC_ARGS, "query": "process_start_time_seconds"})
    sibling = _request("unfinished", args={**_METRIC_ARGS, "query": "scrape_duration_seconds"})
    initial_requests = []

    async def initial(_settings, messages, *, tools):
        initial_requests.append(messages)
        return _tool_response(first) if len(initial_requests) == 1 else _tool_response(second, sibling)

    turn = _assembled(delivery_db, original, _local_tokenizer, initial)
    turn.tool_execution_mode = lambda _: ExecutionMode.SERIAL
    wal = turn.tool_wal

    async def interrupt(event):
        # Round 1 deliberately has no WAL. It must not be inferred from WAL or
        # lose its independent observation when the next model is admitted.
        if event.identity.model_turn == 1:
            return
        if event.kind is ToolWalEventKind.END:
            raise _Interrupted
        await wal(event)

    turn.tool_wal = interrupt
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(turn))
    assert queries == ["up", "process_start_time_seconds"]
    prior_result = json.loads(initial_requests[1][-1]["content"])
    prior_id, = prior_result["evidence_ids"]
    with delivery_db.connection() as conn:
        if change == "prior-retired":
            conn.execute("INSERT INTO turn_evidence_retired(id,reason) VALUES (%s,'capacity')", (prior_id,))
        elif change == "prior-body-changed":
            change_prior_body(conn)
        elif change == "prior-authority-missing":
            conn.execute("UPDATE turns SET recovery_frontier=recovery_frontier-'prior_batch' WHERE id=%s", (original[1],))
        elif change == "session-checkpoint-changed":
            conn.execute("UPDATE turns SET turn_checkpoint=jsonb_set(turn_checkpoint,'{-1,content}', '\"not Continued\"') "
                         "WHERE id=%s", (early[1],))

    replacement = _replace_owner(delivery_db, original)
    if change == "session-checkpoint-after-load":
        load = PostgresTurnRecovery.load

        async def remove_checkpoint(self):
            snapshot = await load(self)
            assert snapshot.frontier is not None
            with delivery_db.connection() as conn:
                conn.execute("UPDATE turns SET turn_checkpoint=NULL WHERE id=%s", (early[1],))
            return snapshot

        monkeypatch.setattr(PostgresTurnRecovery, "load", remove_checkpoint)
    resumed = []

    async def final(_settings, messages, *, tools):
        resumed.append(messages)
        return _response()

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, final, recovering=True)))
    if change:
        assert result.error_code == "turn_recovery_unproven"
        expected_queries = ["up", "process_start_time_seconds"]
        if change == "prior-body-during-reread":
            expected_queries.append("scrape_duration_seconds")
        assert not resumed and queries == expected_queries
        assert _row(delivery_db, "SELECT turn_checkpoint FROM turns WHERE id=%s", (original[1],))["turn_checkpoint"] is None
        return

    assert result.status is AgentRunStatus.REPORT and result.model_turn == 3
    assert queries == ["up", "process_start_time_seconds", "scrape_duration_seconds"]
    messages, = resumed
    assert messages[:len(initial_requests[0])] == initial_requests[0]
    results = [(message["tool_call_id"], json.loads(message["content"])) for message in messages if message["role"] == "tool"]
    assert [identifier for identifier, _ in results] == ["observation", "observation-again", "unfinished"]
    assert results[0][1] == prior_result
    assert results[1][1]["evidence_ids"] != [prior_id] and "recovery_observation" not in results[1][1]
    assert results[2][1]["recovery_observation"] == "new"
    assert [item["id"] for item in history(delivery_db, original[0])["turns"]] == [early[1], original[1]]


def test_recovery_rechecks_ordinary_session_checkpoint_after_consuming_first_batch(
    delivery_db, monkeypatch, _local_tokenizer,
):
    _metric_transport(monkeypatch, lambda _request: httpx.Response(200, json={"status": "success", "data": []}))
    early = _claimed_turn(delivery_db, None, model_turn=0)

    async def earlier(_settings, messages, *, tools):
        return _response()

    assert asyncio.run(run_turn(_assembled(delivery_db, early, _local_tokenizer, earlier))).status is AgentRunStatus.NONE
    with delivery_db.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=0,reconciled_at=now() WHERE id=%s", (early[3],))
    original = _claimed_turn(delivery_db, None, model_turn=0, conversation_id=early[0])

    async def initial(_settings, messages, *, tools):
        return _tool_response(_request("saved", args=_METRIC_ARGS))

    interrupted = _assembled(delivery_db, original, _local_tokenizer, initial)

    async def stop(event):
        if event.kind is ToolWalEventKind.END:
            raise _Interrupted

    interrupted.tool_wal = stop
    with pytest.raises(_Interrupted):
        asyncio.run(run_turn(interrupted))
    replacement = _replace_owner(delivery_db, original)
    consume = PostgresTurnRecovery.begin_continuation
    invalidated = []

    @contextmanager
    def change_session_after_consumption(self, snapshot):
        with consume(self, snapshot):
            yield
        with delivery_db.connection() as conn:
            conn.execute("UPDATE turns SET turn_checkpoint=NULL WHERE id=%s", (early[1],))
        invalidated.append(True)

    monkeypatch.setattr(PostgresTurnRecovery, "begin_continuation", change_session_after_consumption)

    async def forbidden_model(*args, **kwargs):
        pytest.fail("the model must not see a Q&A whose Session checkpoint disappeared")

    result = asyncio.run(run_turn(_assembled(delivery_db, replacement, _local_tokenizer, forbidden_model, recovering=True)))
    assert invalidated == [True]
    assert result.error_code == "turn_recovery_unproven"
