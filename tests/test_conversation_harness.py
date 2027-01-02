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


def test_idle_worker_session_rehydrates_after_another_worker_compacts(delivery_db):
    import os

    from faultlens.model import build_request_payload
    from faultlens.prompt import REQUEST_CONTEXT_TYPE
    from faultlens.tokens import load_tokenizer

    tokenizer = os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH")
    if not tokenizer:
        pytest.skip("set FAULTLENS_TEST_TOKENIZER_PATH")
    counter = load_tokenizer(tokenizer)
    settings = SimpleNamespace(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(),
        sensitive_patterns=(), model_name="deepseek-flash", thinking="disabled", max_output_tokens=128,
        max_context=100_000, max_input_tokens=1800, token_reserve=32, token_counter=counter,
        tempo_url=None, prometheus_url=None, loki_url=None, allow_egress=True,
    )
    requests = []
    summary_calls = []

    async def model(config, messages, *, tools):
        payload = build_request_payload(config, messages, tools or [])
        assert counter.estimate(payload) + settings.token_reserve <= settings.max_input_tokens
        requests.append(messages)
        if not tools:
            summary_calls.append(messages)
            text = f"Summary generation {len(summary_calls)}."
        else:
            text = "ordinary background detail " * 165
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": text}}]}

    async def run(sessions, content, conversation=None):
        conversation, _, turn = _seed_turn(delivery_db, conversation, content=content)
        attempt = uuid4()
        with delivery_db.connection() as conn:
            existing = conn.execute("SELECT id FROM worker_runs WHERE exited_at IS NULL").fetchone()
            if existing is None:
                worker = uuid4()
                conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (worker,))
            else:
                worker = existing["id"]
            job = conn.execute("SELECT job_id FROM turns WHERE id=%s", (turn,)).fetchone()["job_id"]
        assert claim_queued_turn(delivery_db, str(turn), job, attempt, worker) is not None
        def owned(conn, turn_id, attempt_id):
            return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                                (turn_id, attempt_id, worker)).fetchone()
        candidate = assemble_claimed_turn(
            pool=delivery_db, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
            conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
            complete=model, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
            display_independent=True, archive_tool_history=True,
        )
        assert (await run_turn(candidate, sessions=sessions)).status is AgentRunStatus.NONE
        return conversation

    async def scenario():
        worker_a, worker_b = Sessions(), Sessions()
        conversation = await run(worker_a, "First question")
        long = "context detail " * 315
        await run(worker_a, "Second question. " + long, conversation)
        assert len(summary_calls) == 1
        await run(worker_b, "Third question. " + long, conversation)
        assert len(summary_calls) == 2
        settings.max_input_tokens = 6000
        await run(worker_a, "Fourth question", conversation)

    asyncio.run(scenario())
    assert len(summary_calls) == 2 and len(requests) == 6
    envelope = json.loads(requests[-1][1]["content"])
    assert envelope["type"] == REQUEST_CONTEXT_TYPE
    summary, = [item["data"] for item in envelope["items"] if item["kind"] == "conversation_summary"]
    assert summary["content"] == "Summary generation 2."
    assert not any(item["content"].startswith(("First question", "Second question.")) for item in requests[-1])
    assert requests[-1][-1] == {"role": "user", "content": "Fourth question"}


def test_retry_keeps_original_input_and_a_valid_request_after_trimming_a_trailing_batch(delivery_db):
    import os

    from psycopg.types.json import Jsonb
    from faultlens.context.request import check_request
    from faultlens.conversations import history, retry
    from faultlens.persistence.postgres.conversation_repository import deliver_turn
    from faultlens.queue import create_queue
    from faultlens.react_loop import AgentRunResult
    from faultlens.tokens import load_tokenizer

    tokenizer = os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH")
    if not tokenizer:
        pytest.skip("set FAULTLENS_TEST_TOKENIZER_PATH")
    counter = load_tokenizer(tokenizer)
    settings = SimpleNamespace(
        dsn=delivery_db.conninfo, auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(),
        sensitive_patterns=(), model_name="deepseek-flash", thinking="disabled", max_output_tokens=128,
        max_context=100_000, max_input_tokens=1800, token_reserve=32, token_counter=counter,
        tempo_url=None, prometheus_url=None, loki_url=None, allow_egress=True,
    )
    original, notice = "Original retry question", "Earlier safe failure notice."
    conversation, original_id, first = _seed_turn(delivery_db, content=original)
    deliver_turn(delivery_db, conversation, first, [], AgentRunResult(
        AgentRunStatus.FAILED, error_code="invalid_model_response", failure_message=notice,
    ))
    _, task, _ = create_queue(settings)
    admitted = retry(delivery_db, task, conversation, first, uuid4())
    no_reply = admitted["id"]
    assert admitted["user_message_id"] == original_id
    deliver_turn(delivery_db, conversation, no_reply, [], AgentRunResult(
        AgentRunStatus.FAILED, error_code="model_http_error",
    ))
    calls = [{"id": "read", "type": "function", "function": {"name": "read_context_message", "arguments": "{}"}}]
    trajectory = [{"step_seq": 0, "model_turn": 1, "content": "Earlier tool planning. " + "detail " * 1800,
                   "tool_calls": calls, "results": [{"step_seq": 1, "tool_call_id": "read",
                                                       "content": '{"status":"unavailable"}'}]}]
    admitted = retry(delivery_db, task, conversation, no_reply, uuid4())
    turn, attempt, worker = admitted["id"], uuid4(), uuid4()
    assert admitted["user_message_id"] == original_id
    with delivery_db.connection() as conn:
        conn.execute("UPDATE turns SET tool_trajectory=%s WHERE id=%s", (Jsonb(trajectory), no_reply))
        conn.execute("UPDATE conversations SET session_snapshot=%s WHERE id=%s", (Jsonb({
            "system_prompt": "Fixture system prompt", "topology": [], "service_mappings": [],
            "include_history_transcript": True,
        }), conversation))
        conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (worker,))
        job = conn.execute("SELECT job_id FROM turns WHERE id=%s", (turn,)).fetchone()["job_id"]
    assert claim_queued_turn(delivery_db, str(turn), job, attempt, worker) is not None

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    requests = []

    async def model(config, messages, *, tools):
        assert tools, "the pinned retry input is not eligible for summarization"
        check_request(config, messages, tools)
        requests.append(messages)
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Retried successfully."}}]}

    candidate = assemble_claimed_turn(
        pool=delivery_db, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=model, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
        display_independent=True, archive_tool_history=True,
    )
    result = asyncio.run(run_turn(candidate, sessions=Sessions()))
    assert result.status is AgentRunStatus.NONE, result.error_code
    request, = requests
    assert request[2:] == [
        {"role": "user", "content": original}, {"role": "assistant", "content": notice},
        {"role": "user", "content": "Retry the original user input associated with this attempt."},
    ]
    assert [item["content"] for item in history(delivery_db, conversation)["messages"]] == [
        original, notice, "Retried successfully.",
    ]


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
