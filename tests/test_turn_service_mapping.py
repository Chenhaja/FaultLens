"""Service mapping through the assembled claimed Turn, Tool Pipeline, and PostgreSQL."""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from faultlens.bootstrap import assemble_claimed_turn
from faultlens.harness import run_turn
from faultlens.react_loop import AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tool_registry import build_default_registry
from test_investigation_delivery_postgres import _seed_turn, delivery_db, isolated_delivery_settings


LOKI = "https://loki.invalid"
MAPPING = {"service": "checkout", "source": "loki", "query_identifier": "app",
           "status": "candidate", "uncertainty": "deployment scope unknown"}
TOOL = "submit_service_mapping"


def _call(call_id, arguments, name=TOOL):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}


def _batch(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": list(calls)}}]}


def _answer():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Mapping reviewed."}}]}


def _claim(pool, model, *, conversation=None, **settings_overrides):
    conversation, _, turn = _seed_turn(pool, conversation)
    worker, attempt = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    settings = SimpleNamespace(**(dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(),
        sensitive_patterns=(), model_name="stub", thinking="disabled", max_output_tokens=128,
        max_context=65_536, max_input_tokens=8192, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda _: 100), tempo_url=None, prometheus_url=None,
        loki_url=LOKI, loki_username=None, loki_password=None, loki_bearer_token=None,
        loki_timeout=1, loki_max_response=2048, loki_max_entries=10, loki_max_points=10,
        allow_egress=False, allow_insecure_monitoring_http=False,
    ) | settings_overrides))
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=model, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
    )


def _tool_results(messages):
    return {m["tool_call_id"]: json.loads(m["content"]) for m in messages if m["role"] == "tool"}


def test_mapping_only_turn_saves_a_candidate_without_creating_investigation(delivery_db):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            assert TOOL in {definition["function"]["name"] for definition in tools}
            return _batch(_call("candidate", MAPPING))
        receipts.append(_tool_results(messages)["candidate"])
        return _answer()

    turn = _claim(delivery_db, model)
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.NONE
    receipt, = receipts
    assert receipt == {"status": "saved", "mapping_id": receipt["mapping_id"], "mapping_status": "candidate",
                       "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}
    UUID(receipt["mapping_id"])


@pytest.mark.parametrize("malformed", ['{not-json', '[]', '{"status":"not-valid"}', '{"nul":"\\u0000"}'])
def test_bad_mapping_input_delivers_safe_rejection_and_valid_sibling(delivery_db, malformed):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            bad = _call("bad", {})
            bad["function"]["arguments"] = malformed
            return _batch(bad, _call("good", MAPPING))
        receipts.extend(_tool_results(messages).items())
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, model))).status is AgentRunStatus.NONE
    assert [call for call, _ in receipts] == ["bad", "good"]
    assert receipts[0][1] == {"status": "rejected", "error_code": "invalid_service_mapping_arguments"}
    assert receipts[1][1]["status"] == "saved"


def test_mapping_connection_is_not_inferred_from_configured_sibling_source(delivery_db):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            return _batch(_call("wrong", {**MAPPING, "source": "tempo"}), _call("right", MAPPING))
        receipts.append(_tool_results(messages))
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, model))).status is AgentRunStatus.NONE
    receipt, = receipts
    assert receipt["wrong"] == {"status": "rejected", "error_code": "service_mapping_source_unavailable"}
    assert receipt["right"]["status"] == "saved"
