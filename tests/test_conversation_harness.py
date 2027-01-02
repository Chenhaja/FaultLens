from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from dataclasses import dataclass, replace
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from faultlens.bootstrap import assemble_claimed_turn
from faultlens.context.request import PreparedConversation
from faultlens.harness import ClaimedTurnInput, Sessions, run_turn
from faultlens.model import ModelFailure
from faultlens.persistence.contracts.conversation_repository import (
    ConversationHistory, ConversationSnapshot, SavedTurn, SessionCursor, SessionLoad, TurnSaveError, TurnSegment,
)
from faultlens.persistence.postgres.turn_gate import claim_queued_turn
from faultlens.react_loop import AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tool_registry import build_default_registry

from test_investigation_delivery_postgres import _seed_turn, delivery_db, isolated_delivery_settings  # noqa: F401


@dataclass
class FakeContext:
    async def load(self) -> ConversationHistory:
        return ConversationHistory(
            messages=[{"role": "user", "content": "hello"}],
            saved_summary=None,
            referenced_reports=[],
        )

    async def prepare(self, context: ConversationHistory, model) -> PreparedConversation:
        return PreparedConversation(
            messages=context.messages,
            tools=[{"type": "function", "function": {"name": "ask_user"}}],
            summary=None,
            sensitive_processed=False,
        )


class FakeModel:
    async def complete(self, messages, tools):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "hello back"}}]}


class FakeDelivery:
    def __init__(self) -> None:
        self.calls = []

    async def deliver(self, messages, result, *, summary, sensitive_processed, selected_investigation_id=None) -> None:
        self.calls.append((messages, result))


class FakeGate:
    @contextmanager
    def admit_model(self):
        yield True

    @contextmanager
    def watch(self):
        yield "running"


async def unexpected_tool(call):
    raise AssertionError("ordinary reply must not execute a tool")


def test_harness_assembles_one_turn_from_narrow_capabilities_and_delivers() -> None:
    delivery = FakeDelivery()
    result = asyncio.run(run_turn(ClaimedTurnInput(
        conversation_id="conversation-1",
        turn_id="turn-1",
        context=FakeContext(),
        preparer=FakeContext(),
        model=FakeModel().complete,
        prepare_response=lambda response, tools: (response, 0),
        gate=FakeGate(),
        settle_cancel=lambda: None,
        delivery=delivery,
        execute_tool=unexpected_tool,
    )))

    assert result.status is AgentRunStatus.NONE
    assert result.report == "hello back"
    assert len(delivery.calls) == 1
    assert delivery.calls[0][0][-1] == {"role": "assistant", "content": "hello back"}


@pytest.mark.parametrize("persistence_fails", [True, False], ids=["save-error", "fenced-rejection"])
def test_harness_keeps_only_an_unpersisted_result_not_an_explicitly_rejected_result(persistence_fails, caplog):
    snapshot = ConversationSnapshot("Frozen instructions", [], [], False)
    model_history = []
    attempts = []

    class Source:
        def __init__(self, number):
            self.number = number

        async def load_session(self, after):
            return SessionLoad(
                SessionCursor(self.number, self.number, 0), after is not None, [], [],
                TurnSegment(self.number, {"id": str(self.number), "seq": self.number,
                                          "role": "user", "content": f"input {self.number}"}),
                ConversationHistory([], None, []), snapshot,
            )

    class Preparer(FakeContext):
        async def prepare_session(self, history, model, frozen):
            assert frozen == snapshot
            return await self.prepare(history, model)

    class Delivery:
        async def deliver(self, messages, result, **_):
            attempts.append(result.assistant_content)
            if len(attempts) == 1:
                if persistence_fails:
                    raise TurnSaveError
                return None
            return SavedTurn(3, messages[-1])

    async def model(messages, tools):
        model_history.append([item["content"] for item in messages])
        return {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "hot answer" if len(model_history) == 1 else "next answer",
        }}]}

    def publish(content):
        if content == "hot answer":
            raise RuntimeError("optional fragment write failed")

    class Gate(FakeGate):
        @contextmanager
        def watch(self):
            # Admission's cancellation polling runs before response preparation.
            # Finalizing a validated response must not add another SQL watch.
            assert not validating
            yield "running"

    validating = False

    def prepare(reply, _):
        nonlocal validating
        validating = True
        return reply, 0

    async def scenario():
        nonlocal validating
        delivery = Delivery()
        hot = Sessions()
        for number, sessions in [(1, hot), (2, hot), (3, Sessions())]:
            validating = False
            result = await run_turn(ClaimedTurnInput(
                "conversation", str(number), FakeContext(), FakeContext(), model, prepare,
                Gate(), lambda: None, delivery, unexpected_tool, publish_validated=publish,
                session_source=Source(number), snapshot_preparer=Preparer(),
            ), sessions=sessions)
            assert result.status is AgentRunStatus.NONE
            assert result.assistant_content == ("hot answer" if number == 1 else "next answer")

    asyncio.run(scenario())
    assert model_history == [
        ["input 1"], ["input 1", "hot answer", "input 2"] if persistence_fails else ["input 2"], ["input 3"],
    ]
    assert attempts == ["hot answer", "next answer", "next answer"]
    logged = [getattr(record, "event", None) for record in caplog.records]
    assert logged.count("turn_validated_fragment_persistence_failed") == 1
    assert logged.count("turn_delivery_persistence_failed") == int(persistence_fails)


def _claimed_turn(registry, pool=None, *, claim=None):
    conversation_id, turn_id, attempt_id, worker_run_id = claim or tuple(uuid4() for _ in range(4))
    settings = SimpleNamespace(
        dsn="dbname=stub", auth_password="", model_key="", sensitive_secrets=("fixture-secret",),
        sensitive_fields=(), sensitive_patterns=(), model_name="fixture-model", thinking="disabled",
        max_output_tokens=128, max_input_tokens=2000, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda _: 100),
        tempo_url=None, prometheus_url=None, loki_url=None,
    )
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=registry,
        conversation_id=conversation_id, turn_id=str(turn_id), attempt_id=attempt_id, worker_run_id=worker_run_id,
        complete=FakeModel().complete, owned=lambda *_: None, settle_cancel=lambda *_: None,
        publish_validated=lambda _: None,
    )


def test_claimed_tool_adapter_returns_the_shared_safe_failure_for_a_read_error():
    class FailingPool:
        def connection(self):
            raise RuntimeError("private persistence detail")

    turn = _claimed_turn(build_default_registry(), FailingPool())
    with pytest.raises(ModelFailure, match="^turn_execution_failed$"):
        asyncio.run(turn.execute_tool({
            "name": "read_context_message", "id": "read", "arguments": {"message_id": str(uuid4()), "offset": 0},
        }))


def _tool_reply(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
        for call_id, name, arguments in calls
    ]}}]}


def _run_claimed_tool_turn(turn, *replies):
    requests = []
    delivery = FakeDelivery()

    async def model(messages, tools):
        requests.append((list(messages), {schema["function"]["name"] for schema in tools}))
        assert len(requests) <= len(replies), "unexpected model request"
        return replies[len(requests) - 1]

    result = asyncio.run(run_turn(replace(
        turn, context=FakeContext(), gate=FakeGate(), model=model, delivery=delivery,
    )))
    return result, requests, delivery.calls[0][0]


@pytest.mark.parametrize(("name", "arguments", "error"), [
    ("create_investigation", {}, "unsupported_tool_call"),
    pytest.param("create_investigation", {"question": "Which service is slow?", "scope": "Checkout"},
                 "unsupported_tool_call", id="retired-create-investigation-valid-arguments"),
    ("submit_service_mapping", {"service": "checkout", "source": "tempo", "query_identifier": "trace-1",
                                "status": "verified", "evidence_id": "historical", "uncertainty": "retained only"},
     "unsupported_tool_call"),
    ("http_health_check", {"authorization_id": "retained", "fingerprint": "old"}, "unsupported_tool_call"),
    ("tcp_tls_check", {"authorization_id": "retained"}, "unsupported_tool_call"),
    ("ask_user", {"question": "Which region?", "missing_information_significance": "Limits scope"},
     "invalid_tool_arguments"),
])
def test_claimed_turn_rejects_the_whole_unadmitted_batch(name, arguments, error):
    class UnusedPool:
        def connection(self):
            pytest.fail("a rejected batch must not even run the first read")

    turn = _claimed_turn(build_default_registry(), UnusedPool())
    result, requests, delivered = _run_claimed_tool_turn(turn, _tool_reply(
        ("read-first", "read_context_message", {"message_id": str(uuid4()), "offset": 0}),
        ("rejected", name, arguments),
    ))
    assert [tools for _, tools in requests] == [{"ask_user", "read_context_message"}]
    assert result.status is AgentRunStatus.FAILED and result.error_code == error
    assert all(message["role"] != "tool" for message in delivered)


@pytest.fixture
def claimed_tool_turn(delivery_db):
    conversation, message, turn = _seed_turn(delivery_db, content="original fixture-secret")
    attempt, worker = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (worker,))
        job = conn.execute("SELECT job_id FROM turns WHERE id=%s", (turn,)).fetchone()["job_id"]
    assert claim_queued_turn(delivery_db, str(turn), job, attempt, worker) is not None
    return _claimed_turn(build_default_registry(), delivery_db, claim=(conversation, turn, attempt, worker)), message


def test_claimed_turn_delivers_question_receipt_without_a_second_model_request(claimed_tool_turn):
    turn, _ = claimed_tool_turn
    question = "Which region?"
    result, requests, delivered = _run_claimed_tool_turn(turn, _tool_reply((
        "question", "ask_user", {"question": question, "missing_information_significance": "Limits scope"},
    )))
    assert len(requests) == 1
    assert result.status is AgentRunStatus.HANDOFF
    receipt = result.question_receipt
    assert receipt["status"] == "question" and receipt["call_id"] == "question" and receipt["question"] == question
    assert UUID(receipt["question_id"])
    assert delivered[-2] == {"role": "tool", "tool_call_id": "question", "content": json.dumps(receipt)}
    assert delivered[-1] == {"role": "assistant", "content": question}


def test_claimed_turn_delivers_scoped_read_results_in_model_order_and_redacts(claimed_tool_turn, delivery_db):
    turn, own_id = claimed_tool_turn
    _, foreign_id, _ = _seed_turn(delivery_db, content="foreign fixture text")
    result, requests, delivered = _run_claimed_tool_turn(turn, _tool_reply(
        ("foreign", "read_context_message", {"message_id": str(foreign_id), "offset": 0}),
        ("own", "read_context_message", {"message_id": str(own_id), "offset": 0}),
        ("invalid-id", "read_context_message", {"message_id": "not a UUID", "offset": 0}),
        ("invalid-offset", "read_context_message", {"message_id": str(own_id), "offset": 2**63}),
    ), {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Scoped report"}}]})
    assert result.status is AgentRunStatus.REPORT and len(requests) == 2
    assert all("submit_report" not in tools for _, tools in requests)
    assert result.report == "Scoped report"
    expected = [
        ("foreign", {"message_id": str(foreign_id), "status": "unavailable"}),
        ("own", {"message_id": str(own_id), "source": "user", "content": "original [REDACTED]", "offset": 0,
                 "next_offset": None, "complete": True, "kind": "original_message"}),
        ("invalid-id", {"message_id": "not a UUID", "status": "unavailable"}),
        ("invalid-offset", {"status": "rejected", "error_code": "invalid_message_offset"}),
    ]
    for messages in (requests[-1][0], delivered):
        assert [(item["tool_call_id"], json.loads(item["content"])) for item in messages if item["role"] == "tool"] == expected
