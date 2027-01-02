"""PostgreSQL seam tests for ReAct Turn delivery."""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
import json
import os
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import UUID, uuid4

import psycopg
import pytest
from fastapi import HTTPException
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from procrastinate.schema import SchemaManager

from faultlens import migrate
from faultlens.context.request import ConversationContextPreparerAdapter
from faultlens.conversations import cancel_turn, create_conversation, eligible_references, history, submit
from faultlens.db import create_pool
from faultlens.harness import ClaimedTurnInput, Sessions, TurnInput, run_turn
from faultlens.investigation_view import canonical_investigation_detail, investigation_view
from faultlens.investigations import cancel, claim, cleanup_evidence, cleanup_reports, create_independent, detail
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository, deliver_turn, running_investigation_context
from faultlens.queue import create_queue
from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_pipeline import validate_arguments
from faultlens.tool_registry import ToolSet, build_default_registry

ROOT = Path(__file__).resolve().parents[1]
DSN = os.environ.get(
    "FAULTLENS_INVESTIGATION_VIEW_DSN",
    "host=127.0.0.1 port=55441 dbname=faultlens_rcaeval_real user=chen",
)


def _schema_dsn(schema: str) -> str:
    return DSN + f" options='-c search_path={schema}'"


@pytest.fixture
def isolated_delivery_settings(monkeypatch):
    schema = "delivery_" + uuid4().hex
    try:
        admin = psycopg.connect(DSN, autocommit=True)
    except psycopg.OperationalError as exc:
        if os.environ.get("FAULTLENS_INVESTIGATION_VIEW_DSN"):
            raise
        pytest.skip(f"PostgreSQL acceptance endpoint unavailable: {type(exc).__name__}")
    with admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        settings = SimpleNamespace(dsn=_schema_dsn(schema))
        monkeypatch.setattr(migrate.Settings, "load", lambda: settings)
        try:
            yield settings
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def delivery_db(isolated_delivery_settings):
    migrate.main()
    with create_pool(isolated_delivery_settings) as pool:
        yield pool


def _seed_turn(pool, conversation_id: UUID | None = None, *, content: str = "why is the service down?") -> tuple[UUID, UUID, UUID]:
    message_id, turn_id = uuid4(), uuid4()
    with pool.connection() as conn:
        if conversation_id is None:
            conversation_id = uuid4()
            conn.execute("INSERT INTO conversations(id) VALUES (%s)", (conversation_id,))
        conn.execute(
            "INSERT INTO messages(id,conversation_id,role,content,seq) "
            "SELECT %s,id,'user',%s,next_seq FROM conversations WHERE id=%s",
            (message_id, content, conversation_id),
        )
        conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (conversation_id,))
        job_id = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) VALUES ('test','test','{}') RETURNING id"
        ).fetchone()["id"]
        conn.execute(
            "INSERT INTO turns(id,conversation_id,user_message_id,job_id,status) VALUES (%s,%s,%s,%s,'queued')",
            (turn_id, conversation_id, message_id, job_id),
        )
    return conversation_id, message_id, turn_id


def _row(pool, query: str, params=()):
    with pool.connection() as conn:
        return conn.execute(query, params).fetchone()


def test_none_persists_assistant_turn_and_checkpoint_without_investigation(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)

    assert deliver_turn(
        delivery_db, conversation_id, turn_id,
        [{"role": "assistant", "content": "ordinary answer"}],
        AgentRunResult(AgentRunStatus.NONE, report="ordinary answer", model_turn=1),
    ) is None

    turn = _row(delivery_db, "SELECT status,response,assistant_message_id,investigation_id,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "succeeded"
    assert turn["response"]["status"] == "none"
    assert turn["assistant_message_id"] is not None
    assert turn["investigation_id"] is None
    assert turn["turn_checkpoint"] == [{"role": "assistant", "content": "ordinary answer"}]
    assert turn["model_turn"] == 1
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0


def test_report_materializes_completed_investigation_and_turn_relation(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)

    investigation_id = deliver_turn(
        delivery_db, conversation_id, turn_id,
        [{"role": "tool", "content": "observation"}, {"role": "assistant", "content": "## outage report"}],
        AgentRunResult(AgentRunStatus.REPORT, report="## outage report", model_turn=2),
    )

    assert investigation_id is not None
    investigation = _row(delivery_db, "SELECT status,source_message_id,source_turn_id,turn_id,model_context,display_name FROM investigations WHERE id=%s", (investigation_id,))
    assert investigation["status"] == "completed"
    assert investigation["source_message_id"] == message_id
    assert investigation["source_turn_id"] == turn_id
    assert investigation["turn_id"] == turn_id
    assert investigation["model_context"][0]["role"] == "tool"
    assert investigation["display_name"] == "outage report"
    turn = _row(delivery_db, "SELECT status,investigation_id,response,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "handed_off"
    assert turn["investigation_id"] == investigation_id
    assert turn["response"]["status"] == "report"
    assert turn["turn_checkpoint"][-1]["role"] == "assistant"
    assert turn["model_turn"] == 2
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigation_turns WHERE investigation_id=%s AND turn_id=%s AND result_type='report'", (investigation_id, turn_id))["n"] == 1
    assert _row(delivery_db, "SELECT investigation_id FROM messages WHERE id=%s", (message_id,))["investigation_id"] == investigation_id


def test_report_is_readable_from_the_investigation_view(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)
    body = "## API outage\nThe upstream response timed out."

    messages = [{"role": "user", "content": "Why did the API time out?"}]

    async def model(history, tools):
        if history[-1]["role"] == "user":
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": None,
                "tool_calls": [{"id": "trace", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}],
            }}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": body}}]}

    async def lookup(call):
        return {"status": "success", "observation": "Upstream timeout"}

    investigation_id = None

    async def deliver(history, result):
        nonlocal investigation_id
        investigation_id = deliver_turn(delivery_db, conversation_id, turn_id, history, result)

    result = asyncio.run(run_turn(TurnInput(
        AgentRunInput(messages, model, tools=[{"name": "lookup"}], execute_tool=lookup), deliver,
    )))
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    assert result.report == body
    assert investigation_id is not None
    view = investigation_view(delivery_db, investigation_id)
    assert view["status"] == "completed"
    assert view["display_name"] == "API outage"
    assert view["report"] == body
    assert [(turn["id"], turn["result_type"], turn["assistant_content"]) for turn in view["turns"]] == [
        (turn_id, "report", body),
    ]


def test_handoff_materializes_running_investigation_and_question_receipt(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)
    receipt = {"status": "question", "question_id": "q1", "question": "which region?"}

    investigation_id = deliver_turn(
        delivery_db, conversation_id, turn_id, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="which region?", question_receipt=receipt, model_turn=1),
        sensitive_processed=True,
    )

    assert investigation_id is not None
    assert _row(delivery_db, "SELECT status FROM investigations WHERE id=%s", (investigation_id,))["status"] == "running"
    turn = _row(delivery_db, "SELECT status,response,investigation_id,sensitive_processed FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "handed_off"
    assert turn["sensitive_processed"] is True
    assert turn["investigation_id"] == investigation_id
    assert turn["response"]["question_receipt"] == receipt
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == investigation_id


def test_first_handoff_title_falls_back_to_source_message(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db, content="Source user question")
    investigation_id = deliver_turn(
        delivery_db, conversation_id, turn_id, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="\n## \n", model_turn=1),
    )
    view = investigation_view(delivery_db, investigation_id)
    assert view["status"] == "running"
    assert view["display_name"] == "Source user question"
    assert view["report"] is None


def test_follow_up_handoff_and_report_share_the_original_investigation(delivery_db) -> None:
    conversation_id, original_message, original_turn = _seed_turn(delivery_db)
    investigation_id = deliver_turn(
        delivery_db, conversation_id, original_turn, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Which region?", model_turn=1),
    )
    _, follow_up_message, follow_up_turn = _seed_turn(delivery_db, conversation_id, content="EU")
    assert deliver_turn(
        delivery_db, conversation_id, follow_up_turn, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Which cluster?", model_turn=1),
        selected_investigation_id=investigation_id,
    ) == investigation_id
    assert investigation_view(delivery_db, investigation_id)["status"] == "running"

    _, final_message, final_turn = _seed_turn(delivery_db, conversation_id, content="Cluster A")
    assert len({original_message, follow_up_message, final_message}) == 3
    assert deliver_turn(
        delivery_db, conversation_id, final_turn, [],
        AgentRunResult(AgentRunStatus.REPORT, report="EU cluster A outage", model_turn=2),
        selected_investigation_id=investigation_id,
    ) == investigation_id

    view = investigation_view(delivery_db, investigation_id)
    assert view["status"] == "completed"
    assert view["display_name"] == "Which region?"
    assert view["report"] == "EU cluster A outage"
    assert [(turn["id"], turn["result_type"], turn["assistant_content"]) for turn in view["turns"]] == [
        (original_turn, "handoff", "Which region?"),
        (follow_up_turn, "handoff", "Which cluster?"),
        (final_turn, "report", "EU cluster A outage"),
    ]
    for turn in view["turns"][1:]:
        assert turn["status"] == "succeeded"
        assert _row(delivery_db, "SELECT investigation_id FROM turns WHERE id=%s", (turn["id"],))["investigation_id"] is None
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == investigation_id


def test_reply_using_inherited_tool_history_does_not_complete_running_investigation(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need more evidence"),
    )
    _, _, followup = _seed_turn(delivery_db, conversation, content="What does that observation mean?")
    history = [
        {"role": "assistant", "content": None, "tool_calls": [{"id": "old", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "old", "content": '{"latency_ms":500}'},
        {"role": "user", "content": "What does that observation mean?"},
    ]

    async def model(messages, tools):
        assert messages[-2]["content"] == '{"latency_ms":500}'
        return {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "The request took half a second.",
        }}]}

    selected = running_investigation_context(delivery_db, conversation)
    assert selected == investigation

    async def deliver(messages, result):
        deliver_turn(delivery_db, conversation, followup, messages, result, selected_investigation_id=selected)

    result = asyncio.run(run_turn(TurnInput(AgentRunInput(history, model), deliver)))
    assert result.status is AgentRunStatus.NONE
    assert result.assistant_content == "The request took half a second."
    view = investigation_view(delivery_db, investigation)
    assert view["status"] == "running"
    assert [turn["id"] for turn in view["turns"]] == [origin]


@pytest.mark.parametrize("max_model_turns, first_finish, first_content, notice", [
    pytest.param(
        1, "length", "Incomplete final",
        "调查已达到最大迭代次数，无法继续执行工具。当前调查尚未完成，请根据已有结果继续处理。",
        id="iteration-limit",
    ),
    pytest.param(
        2, "stop", "",
        "本轮调查未能生成可交付的报告或交接。调查尚未完成，可根据现有结果继续处理。",
        id="before-limit",
    ),
])
@pytest.mark.parametrize("compensation", [
    pytest.param({"finish_reason": "stop", "message": {"role": "assistant", "content": ""}}, id="empty"),
    pytest.param({"finish_reason": "max_tokens", "message": {"role": "assistant", "content": "Partial summary"}}, id="truncated"),
    pytest.param({"finish_reason": "stop", "message": {
        "role": "assistant", "content": "Not a handoff", "tool_calls": [{"id": "forbidden"}],
    }}, id="unexpected-tool"),
])
def test_failed_report_compensation_appends_an_assistant_notice_without_delivering_a_report(
    delivery_db, compensation, max_model_turns, first_finish, first_content, notice,
) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need evidence"),
    )
    _, _, followup = _seed_turn(delivery_db, conversation, content="Continue the investigation")
    replies = iter([
        {"choices": [{"finish_reason": first_finish, "message": {"role": "assistant", "content": first_content}}]},
        {"choices": [compensation]},
    ])
    tools = [{"name": "lookup"}]
    requests = []
    messages = [{"role": "user", "content": "Continue the investigation"}]

    async def model(history, request_tools):
        requests.append(request_tools)
        return next(replies)

    selected = running_investigation_context(delivery_db, conversation)
    assert selected == investigation

    async def deliver(history, result):
        deliver_turn(delivery_db, conversation, followup, history, result, selected_investigation_id=selected)

    result = asyncio.run(run_turn(TurnInput(
        AgentRunInput(messages, model, tools=tools, max_model_turns=max_model_turns), deliver,
    )))
    assert result.status is AgentRunStatus.FAILED
    assert result.report == ""
    assert result.model_turn == 1
    assert requests == [([] if max_model_turns == 1 else tools), []]
    assert result.failure_message == notice
    assistant = {"role": "assistant", "content": notice}
    assert messages == [{"role": "user", "content": "Continue the investigation"}, assistant]
    conversation_history = history(delivery_db, conversation)
    assert [(message["role"], message["content"]) for message in conversation_history["messages"][-2:]] == [
        ("user", "Continue the investigation"), ("assistant", notice),
    ]
    assert conversation_history["active_investigation"]["id"] == investigation
    assert conversation_history["turns"][-1]["assistant_message_id"] == conversation_history["messages"][-1]["id"]
    assert conversation_history["turns"][-1]["status"] == "failed"
    # Checkpoint has no public read API; verify the terminal delivery record.
    turn_record = _row(delivery_db, "SELECT turn_checkpoint,response FROM turns WHERE id=%s", (followup,))
    assert turn_record["turn_checkpoint"][-1] == assistant
    assert turn_record["response"]["status"] == "failed"
    assert turn_record["response"]["report"] is None
    assert turn_record["response"]["choices"][0]["message"]["content"] is None
    view = canonical_investigation_detail(delivery_db, investigation)
    assert view["status"] == "running" and view["report"] is None
    failed = view["turns"][-1]
    assert (failed["id"], failed["result_type"], failed["assistant_content"]) == (followup, "failed", None)
    assert failed["error_message"] == notice


@pytest.mark.parametrize("outcome_type", [
    "handoff", "failed-then-new-turn", "failed-then-retry", "failed-then-thinking",
    "failed-then-http-error", "failed-then-timeout",
])
def test_worker_compensates_when_output_cap_is_reached_before_visible_report_text(
    delivery_db, monkeypatch, outcome_type,
) -> None:
    """An interrupted report gets one compensation; a failure enters ordinary conversation history."""
    import httpx
    from fastapi.testclient import TestClient
    from procrastinate import App

    from faultlens import worker
    from faultlens.api import create_app
    from faultlens.config import Settings
    from test_conversation_http import runtime_items, stream_reply

    transport_error = {
        "failed-then-http-error": "model_http_error",
        "failed-then-timeout": "model_timeout",
    }.get(outcome_type)
    compensation_fails = outcome_type.startswith("failed-")
    thinking = "disabled" if outcome_type in {"failed-then-new-turn", "failed-then-retry"} or transport_error else "enabled"
    origin = "http://testserver"
    tokenizer = load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41")))
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking=thinking, allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=16384, max_response=4096, max_input_tokens=4096,
        max_output_tokens=128, model_context_tokens=4224, token_reserve=32, token_counter=tokenizer,
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    real_worker_loop = App.run_worker_async

    async def poll_queue(queue, **kwargs):
        await real_worker_loop(queue, **(kwargs | {"install_signal_handlers": False, "listen_notify": False,
                                                  "fetch_job_polling_interval": 0.05, "shutdown_graceful_timeout": 3}))

    monkeypatch.setattr(App, "run_worker_async", poll_queue)
    requests = []
    question = "Check the reported queue latency."
    handoff = "The user reported queue latency; check upstream request timing next."
    private_fragment = "Not a visible report: consideration interrupted by the cap."
    malformed_reply = "Malformed compensation fragment"
    follow_up = "What should we check next?"

    def reply(content, *, finish="stop", **fields):
        return {"choices": [{"finish_reason": finish, "message": {
            "role": "assistant", "content": content, **fields,
        }}]}

    def read_message(message_id, call_id):
        reasoning = {"reasoning_content": f"Read the original user statement ({call_id})."} if thinking == "enabled" else {}
        return reply(None, finish="tool_calls", **reasoning, tool_calls=[{
            "id": call_id, "type": "function", "function": {"name": "read_context_message",
                "arguments": json.dumps({"message_id": message_id, "offset": 0})},
        }])

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201, created.text
        url = f"/api/conversations/{created.json()['id']}"
        queued = client.post(f"{url}/messages", json={"content": question, "submission_id": str(uuid4())})
        assert queued.status_code == 202, queued.text
        turn = queued.json()
        replies = iter([
            read_message(turn["user_message_id"], "read-original"),
            reply(None, finish="length", reasoning_content=private_fragment),
            reply(malformed_reply, reasoning_content="Private compensation reasoning", refusal="Bad delta")
            if compensation_fails else reply(handoff),
        ])

        def model_stub(request):
            assert str(request.url) == "https://model.invalid/chat/completions"
            requests.append(json.loads(request.content))
            if len(requests) == 3:
                if transport_error == "model_http_error":
                    return httpx.Response(503, text=malformed_reply)
                if transport_error == "model_timeout":
                    raise httpx.ReadTimeout(malformed_reply, request=request)
            return httpx.Response(200, headers={"content-type": "text/event-stream"},
                                  stream=httpx.ByteStream(stream_reply(next(replies))))

        original_client = httpx.AsyncClient
        monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(transport=httpx.MockTransport(model_stub), **kwargs))

        async def delivered(target, count):
            while True:
                response = client.get(target)
                assert response.status_code == 200, response.text
                turns = response.json()["turns"]
                if len(turns) == count and turns[-1]["status"] not in {"queued", "running"}:
                    return response
                await asyncio.sleep(0.05)

        async def exercise():
            consumer = asyncio.create_task(worker.run())
            try:
                await verify()
            finally:
                consumer.cancel()
                with suppress(asyncio.CancelledError):
                    await consumer

        async def verify():
            nonlocal replies
            response = await delivered(url, 1)
            history = response.json()
            outcome, = history["turns"]
            assert len(requests) == 3
            if compensation_fails:
                notice = "本轮调查未能生成可交付的报告或交接。调查尚未完成，可根据现有结果继续处理。"
                assert (outcome["id"], outcome["status"]) == (turn["id"], "failed")
                assert outcome["error_code"] == (transport_error or "invalid_model_response")
                assert outcome.get("result_type") not in {"report", "handoff"}
                assert outcome.get("report_id") is None and not outcome.get("investigation_id")
                assert history["active_investigation"] is None
                assert [(row["role"], row["content"]) for row in history["messages"]] == [
                    ("user", question), ("assistant", notice),
                ]
                assistant = history["messages"][-1]
                assert outcome["assistant_message_id"] == assistant["id"]
                assert outcome["error_message"] == notice
                assert malformed_reply not in response.text

                continuation = "Check upstream request timing."
                if outcome_type == "failed-then-thinking":
                    # Observe the same historical assistant with tools enabled
                    # and again on this Turn's tool-disabled compensation.
                    replies = iter([
                        read_message(outcome["user_message_id"], "read-prior"),
                        reply(None, finish="length", reasoning_content="Private follow-up reasoning"),
                        reply(continuation),
                    ])
                else:
                    replies = iter([reply(continuation)])
                if outcome_type == "failed-then-retry":
                    assert outcome["can_retry"]
                    queued = client.post(f"{url}/turns/{turn['id']}/retry", json={"submission_id": str(uuid4())})
                    expected_messages = [
                        ("user", question), ("assistant", notice), ("assistant", "Check upstream request timing."),
                    ]
                else:
                    queued = client.post(f"{url}/messages", json={"content": follow_up, "submission_id": str(uuid4())})
                    expected_messages = [
                        ("user", question), ("assistant", notice),
                        ("user", follow_up), ("assistant", "Check upstream request timing."),
                    ]
                assert queued.status_code == 202, queued.text
                assert queued.json()["id"] != turn["id"]
                visible = (await delivered(url, 2)).json()
                assistant_history = {"role": "assistant", "content": assistant["content"]}
                if outcome_type == "failed-then-thinking":
                    assert len(requests) == 6
                    followup_wire, after_read, no_tools_wire = requests[3:]
                    assert followup_wire["tools"] == after_read["tools"] == requests[0]["tools"]
                    assert no_tools_wire["tools"] == []
                    assert no_tools_wire["messages"][-2:] == [assistant_history, {"role": "user", "content": follow_up}]
                    assert all("reasoning_content" not in msg for msg in no_tools_wire["messages"])
                    read_history, = runtime_items(no_tools_wire, "turn_tool_history")
                    assert read_history["data"][-1]["tool_call_id"] == "read-prior"
                    assert "Read the original user statement (read-prior)." not in json.dumps(no_tools_wire)
                    assert [row["status"] for row in visible["turns"]] == ["failed", "handed_off"]
                    assistant_history = {**assistant_history, "reasoning_content": ""}
                else:
                    assert len(requests) == 4
                    followup_wire = requests[-1]
                    assert [row["status"] for row in visible["turns"]] == ["failed", "succeeded"]
                assert [(row["role"], row["content"]) for row in visible["messages"]] == expected_messages
                assert followup_wire["messages"][-3:-1] == [{"role": "user", "content": question}, assistant_history]
                if outcome_type != "failed-then-retry":
                    assert followup_wire["messages"][-1] == {"role": "user", "content": follow_up}
                outbound = json.dumps(requests[3:]) + json.dumps(visible)
                for private in (private_fragment, malformed_reply, "Private compensation reasoning", "read-original", "unsupported_delta"):
                    assert private not in outbound

                # Another conversation never receives this assistant message.
                replies = iter([reply("Can you clarify?")])
                other = client.post("/api/conversations")
                assert other.status_code == 201, other.text
                other_url = f"/api/conversations/{other.json()['id']}"
                queued = client.post(f"{other_url}/messages", json={"content": "Unrelated question", "submission_id": str(uuid4())})
                assert queued.status_code == 202, queued.text
                await delivered(other_url, 1)
                assert len(requests) == (7 if outcome_type == "failed-then-thinking" else 5)
                assert notice not in json.dumps(requests[-1], ensure_ascii=False)
            else:
                assert (outcome["id"], outcome["status"], outcome["result_type"]) == (turn["id"], "handed_off", "handoff")
                assert [(row["role"], row["content"]) for row in history["messages"]] == [("user", question), ("assistant", handoff)]
                investigation = history["active_investigation"]
                detail = client.get(f"/api/investigations/{investigation['id']}")
                assert detail.status_code == 200, detail.text
                assert investigation["status"] == detail.json()["status"] == "running"
                assert detail.json()["report"] is None
                assert [(row["id"], row["result_type"], row["assistant_content"]) for row in detail.json()["turns"]] == [
                    (turn["id"], "handoff", handoff),
                ]
                assert private_fragment not in detail.text
            assert private_fragment not in response.text

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(exercise(), timeout=20))

    initial, capped, compensation = requests[:3]
    assert all(request["max_tokens"] == 128 and request["thinking"] == {"type": thinking} for request in requests)
    assert {tool["function"]["name"] for tool in initial["tools"]} == {"ask_user", "read_context_message"}
    assert capped["tools"] == initial["tools"]
    assert compensation["tools"] == [] and "tool_choice" not in compensation
    (material,) = runtime_items(compensation, "turn_tool_history")
    assert material["data"][-1]["tool_call_id"] == "read-original"
    assert json.loads(material["data"][-1]["content"])["content"] == question
    assert private_fragment not in json.dumps(compensation)


@pytest.mark.parametrize("terminal", ["completed", "cancelled"])
def test_worker_keeps_control_receipts_scoped_to_their_conversation_turn(delivery_db, monkeypatch, terminal) -> None:
    """Run API admission, the real queue consumer, and the canonical control tools in-process."""
    import httpx
    from fastapi.testclient import TestClient
    from procrastinate import App

    from faultlens import worker
    from faultlens.api import create_app
    from faultlens.config import Settings
    from test_conversation_http import runtime_items, stream_reply

    origin = "http://testserver"
    secret = "fixture-sensitive-region"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking="disabled", allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32,
        token_counter=load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41"))),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(secret,),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728, loki_url="https://loki.invalid",
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    real_worker_loop = App.run_worker_async

    async def poll_queue(queue, **kwargs):
        await real_worker_loop(queue, **(kwargs | {"install_signal_handlers": False, "listen_notify": False,
                                                  "fetch_job_polling_interval": 0.05, "shutdown_graceful_timeout": 3}))

    monkeypatch.setattr(App, "run_worker_async", poll_queue)
    requests, replies = [], []

    def model_stub(request):
        assert str(request.url) == settings.model_url, "Unexpected outbound request"
        requests.append(json.loads(request.content))
        assert replies, "Unexpected model request"
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(stream_reply(replies.pop(0))))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(transport=httpx.MockTransport(model_stub), **kwargs))

    def tool_reply(*calls):
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
            {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
            for call_id, name, arguments in calls
        ]}}]}

    def question(text):
        return tool_reply(("clarify", "ask_user", {"question": text, "missing_information_significance": "Limits the scope"}))

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)

        def create():
            response = client.post("/api/conversations")
            assert response.status_code == 201, response.text
            return f"/api/conversations/{response.json()['id']}"

        def send(url, content):
            response = client.post(f"{url}/messages", json={"content": content, "submission_id": str(uuid4())})
            assert response.status_code == 202, response.text
            assert response.json()["status"] == "queued"
            return response.json()

        async def delivered(url, turn, status):
            while True:
                response = client.get(url)
                assert response.status_code == 200, response.text
                current = response.json()
                latest = current["turns"][-1]
                assert latest["id"] == turn["id"]
                if latest["status"] not in {"queued", "running"}:
                    assert latest["status"] == status, latest
                    return current
                await asyncio.sleep(0.05)

        url, other = create(), create()
        foreign_text = "Private to another conversation"
        foreign = send(other, foreign_text)
        replies.append({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Noted."}}]})

        async def exercise():
            consumer = asyncio.create_task(worker.run())
            try:
                await delivered(other, foreign, "succeeded")
                replies.append(question(f"Which region reported {secret}?"))
                first = send(url, "Investigate checkout latency")
                initial = await delivered(url, first, "handed_off")
                investigation = initial["active_investigation"]["id"]
                assert initial["active_investigation"] == {"id": investigation, "status": "running", "waiting_question": None}
                assistant = initial["messages"][-1]
                assert (assistant["role"], assistant["content"]) == ("assistant", "Which region reported [REDACTED]?")
                assert initial["turns"][0]["assistant_message_id"] == assistant["id"]
                assert len(requests) == 2 and not replies  # One model call for this Turn.

                mapping = {"service": "checkout", "source": "loki", "query_identifier": "app",
                           "status": "candidate", "uncertainty": f"Unconfirmed {secret}"}
                next_text = "EU. Read the question and record a candidate mapping."
                replies.extend([
                    tool_reply(
                        ("foreign", "read_context_message", {"message_id": foreign["user_message_id"], "offset": 0}),
                        ("unproven", "submit_service_mapping", {**mapping, "status": "verified"}),
                        ("own", "read_context_message", {"message_id": assistant["id"], "offset": 0}),
                        ("candidate", "submit_service_mapping", mapping),
                    ),
                    {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Checkout mapping recorded."}}]}
                    if terminal == "completed" else question("Which availability zone?"),
                ])
                next_turn = send(url, next_text)
                continuation = await delivered(url, next_turn, "succeeded")
                assert next_turn["id"] != first["id"] and continuation["supplements"] == []
                assert len(requests) == 4 and not replies
                next_request, after_tools = requests[2:4]
                assert runtime_items(next_request, "running_investigation") == []
                assert investigation not in json.dumps(next_request)
                assert next_request["messages"][-2:] == [
                    {"role": "assistant", "content": assistant["content"]}, {"role": "user", "content": next_text},
                ]
                tool_results = [(item["tool_call_id"], json.loads(item["content"]))
                                for item in after_tools["messages"] if item["role"] == "tool"]
                assert [call_id for call_id, _ in tool_results] == ["foreign", "unproven", "own", "candidate"]
                unavailable, rejection, original, mapping_receipt = [result for _, result in tool_results]
                assert unavailable == {"message_id": foreign["user_message_id"], "status": "unavailable"}
                assert rejection == {"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}
                assert original == {"message_id": assistant["id"], "source": "assistant", "content": assistant["content"],
                                    "offset": 0, "next_offset": None, "complete": True, "kind": "original_message"}
                assert mapping_receipt["status"] == "saved" and mapping_receipt["mapping_status"] == "candidate"

                detail_url = f"/api/investigations/{investigation}"
                if terminal == "cancelled":
                    assert continuation["active_investigation"]["waiting_question"] is None
                    stopped = client.post(detail_url + "/cancel")
                    assert stopped.status_code == 202 and stopped.json()["status"] == "cancelled"
                detail = client.get(detail_url)
                assert detail.status_code == 200 and detail.json()["status"] == terminal
                assert [turn["id"] for turn in detail.json()["turns"]] == [first["id"], next_turn["id"]]

                replies.append(question("Which endpoint now?"))
                fresh = send(url, "Investigate a separate outage")
                final = await delivered(url, fresh, "handed_off")
                assert final["active_investigation"]["id"] != investigation
                assert final["supplements"] == []
                assert len(requests) == 5 and not replies
                assert runtime_items(requests[-1], "running_investigation") == []
                assert all(message["role"] != "tool" and "tool_calls" not in message for message in requests[-1]["messages"])
                for view in (initial, continuation, detail.json(), final, *requests[1:]):
                    visible = json.dumps(view)
                    assert secret not in visible and foreign_text not in visible

                # Neither the WAL nor the mapping write has a public read API for these receipts.
                with delivery_db.connection() as conn:
                    assert conn.execute(
                        "SELECT task_name,args->>'turn_id' AS turn_id FROM procrastinate_jobs ORDER BY id"
                    ).fetchall() == [{"task_name": "faultlens.answer", "turn_id": turn["id"]}
                                     for turn in (foreign, first, next_turn, fresh)]
                    question_receipt = conn.execute(
                        "SELECT response->'question_receipt' AS receipt FROM turns WHERE id=%s", (first["id"],),
                    ).fetchone()["receipt"]
                    assert question_receipt == {"status": "question", "call_id": "clarify",
                                         "missing_information_significance": "Limits the scope", "question_id": question_receipt["question_id"]}
                    UUID(question_receipt["question_id"])
                    wal = conn.execute(
                        "SELECT assistant_step_seq,call_index,tool_name FROM tool_calls "
                        "WHERE turn_id=ANY(%s) ORDER BY intended_at,call_index",
                        ([UUID(first["id"]), UUID(next_turn["id"])],),
                    ).fetchall()
                    assert sorted((row["assistant_step_seq"], row["call_index"], row["tool_name"]) for row in wal) == sorted([
                        (0, 0, "ask_user"), (0, 2, "read_context_message"), (0, 3, "submit_service_mapping"),
                        *([(5, 0, "ask_user")] if terminal == "cancelled" else []),
                    ])
                    saved = conn.execute(
                        "SELECT m.status,m.uncertainty,r.selected_investigation_id::text AS selected "
                        "FROM turn_service_mapping_receipts r JOIN service_mapping_versions m ON m.id=r.mapping_id "
                        "WHERE r.turn_id=%s AND r.model_turn=1 AND r.call_id='candidate' AND m.id=%s",
                        (next_turn["id"], mapping_receipt["mapping_id"]),
                    ).fetchone()
                    # A native mapping receipt belongs to its Turn and call, not the display group.
                    assert saved == {"status": "candidate", "uncertainty": "Unconfirmed [REDACTED]", "selected": None}
            finally:
                consumer.cancel()
                with suppress(asyncio.CancelledError):
                    await consumer

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(exercise(), timeout=20))


def test_completed_active_selection_is_not_context_for_the_next_turn(delivery_db) -> None:
    conversation_id, _, first_turn = _seed_turn(delivery_db)
    assert running_investigation_context(delivery_db, conversation_id) is None
    first_id = deliver_turn(
        delivery_db, conversation_id, first_turn, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="First investigation", model_turn=1),
    )
    assert running_investigation_context(delivery_db, conversation_id) == first_id

    _, _, second_turn = _seed_turn(delivery_db, conversation_id)
    assert deliver_turn(
        delivery_db, conversation_id, second_turn, [],
        AgentRunResult(AgentRunStatus.REPORT, report="First report", model_turn=1),
        selected_investigation_id=first_id,
    ) == first_id
    assert running_investigation_context(delivery_db, conversation_id) is None
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == first_id

    _, _, third_turn = _seed_turn(delivery_db, conversation_id)
    second_id = deliver_turn(
        delivery_db, conversation_id, third_turn, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Separate investigation", model_turn=1),
    )
    assert second_id is not None and second_id != first_id
    assert running_investigation_context(delivery_db, conversation_id) == second_id
    assert investigation_view(delivery_db, first_id)["report"] == "First report"


@pytest.mark.parametrize("result_type", ["report", "compensation-failure"])
@pytest.mark.parametrize("scope", ["turn", "investigation"])
def test_cancellation_of_claimed_continuation_keeps_history_and_fences_late_delivery(delivery_db, scope, result_type) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Which region?"),
    )
    _, _, continuation = _seed_turn(delivery_db, conversation, content="EU")
    attempt, worker = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s", (attempt, worker, continuation))
    selected = running_investigation_context(delivery_db, conversation)
    assert selected == investigation

    if scope == "turn":
        assert cancel_turn(delivery_db, conversation, continuation)["status"] == "cancelling"
        expected_status = "running"
    else:
        assert cancel(delivery_db, investigation)["status"] == "cancelled"
        expected_status = "cancelled"
    snapshot = history(delivery_db, conversation)
    assert snapshot["active_investigation"] == {"id": investigation, "status": expected_status, "waiting_question": None}
    assert snapshot["turns"][-1]["status"] == "cancelling"
    assert snapshot["turns"][-1]["investigation_id"] is None
    assert running_investigation_context(delivery_db, conversation) == (investigation if scope == "turn" else None)
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    with pytest.raises(HTTPException) as busy:
        submit(delivery_db, task, conversation, "Too early", uuid4(), "too-early")
    assert busy.value.status_code == 409

    if result_type == "compensation-failure":
        late = AgentRunResult(AgentRunStatus.FAILED, error_code="handoff_failed",
                              failure_message="The late failure notice cannot be delivered")
    else:
        late = AgentRunResult(AgentRunStatus.REPORT, report="The late report cannot be delivered")
    assert deliver_turn(delivery_db, conversation, continuation, [], late,
                        owner=(uuid4(), worker), selected_investigation_id=selected) is None
    assert history(delivery_db, conversation)["turns"][-1]["status"] == "cancelling"
    assert deliver_turn(delivery_db, conversation, continuation, [], late,
                        owner=(attempt, worker), selected_investigation_id=selected) is None
    finished = history(delivery_db, conversation)
    assert finished["turns"][-1]["status"] == "cancelled"
    assert finished["turns"][-1]["assistant_message_id"] is None
    assert finished["messages"] == snapshot["messages"]
    assert finished["active_investigation"] == snapshot["active_investigation"]
    original = investigation_view(delivery_db, investigation)
    assert original["status"] == expected_status and original["report"] is None
    assert [(turn["id"], turn["assistant_content"]) for turn in original["turns"]] == [(origin, "Which region?")]
    successor = submit(delivery_db, task, conversation, "Successor", uuid4(), "successor")
    assert successor["status"] == "queued" and successor["id"] != continuation


def test_investigation_cancellation_waits_for_the_conversation_gate(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need more information"),
    )
    _, _, continuation = _seed_turn(delivery_db, conversation)
    with ThreadPoolExecutor(max_workers=1) as executor, psycopg.connect(delivery_db.conninfo, autocommit=True) as gate:
        with gate.transaction():
            gate.execute("SELECT id FROM conversations WHERE id=%s FOR UPDATE", (conversation,))
            cancelling = executor.submit(cancel, delivery_db, investigation)
            _wait_for_blocked_backend(gate, gate.info.backend_pid, cancelling)
            assert history(delivery_db, conversation)["active_investigation"]["status"] == "running"
        assert cancelling.result(timeout=10) == {"id": investigation, "status": "cancelled"}
    timeline = history(delivery_db, conversation)
    assert timeline["turns"][-1]["id"] == continuation
    assert timeline["turns"][-1]["status"] == "cancelled"


def test_investigation_cancellation_racing_report_delivery_observes_committed_report(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need more information"),
    )
    _, _, continuation = _seed_turn(delivery_db, conversation)
    with ThreadPoolExecutor(max_workers=2) as executor, psycopg.connect(delivery_db.conninfo, autocommit=True) as gate:
        lock_key = uuid4().int % (1 << 63)
        gate.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        gate.execute("""
            CREATE FUNCTION pause_report_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(TG_ARGV[0]::bigint);
                RETURN NEW;
            END $$
        """)
        gate.execute(sql.SQL("""
            CREATE CONSTRAINT TRIGGER pause_report_delivery
            AFTER INSERT ON investigation_turns DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN (NEW.turn_id = {} AND NEW.result_type = 'report')
            EXECUTE FUNCTION pause_report_delivery({})
        """).format(sql.Literal(continuation), sql.Literal(str(lock_key))))
        try:
            delivery = executor.submit(
                deliver_turn, delivery_db, conversation, continuation, [],
                AgentRunResult(AgentRunStatus.REPORT, report="Formal report"),
                selected_investigation_id=investigation,
            )
            delivery_pid = _wait_for_blocked_backend(gate, gate.info.backend_pid, delivery)
            cancelling = executor.submit(cancel, delivery_db, investigation)
            _wait_for_blocked_backend(gate, delivery_pid, cancelling)
        finally:
            gate.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        assert delivery.result(timeout=10) == investigation
        assert cancelling.result(timeout=10) == {"id": investigation, "status": "completed"}
    timeline = history(delivery_db, conversation)
    assert timeline["turns"][-1]["status"] == "succeeded"
    view = investigation_view(delivery_db, investigation)
    assert view["status"] == "completed" and view["report"] == "Formal report"
    assert [turn["id"] for turn in view["turns"]] == [origin, continuation]


def test_cancelled_active_investigation_remains_visible_but_is_not_context(delivery_db) -> None:
    conversation_id, _, original_turn = _seed_turn(delivery_db)
    original = deliver_turn(
        delivery_db, conversation_id, original_turn, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Original handoff", model_turn=1),
    )
    assert running_investigation_context(delivery_db, conversation_id) == original
    assert cancel(delivery_db, original)["status"] == "cancelled"
    assert running_investigation_context(delivery_db, conversation_id) is None
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == original

    _, _, new_turn = _seed_turn(delivery_db, conversation_id)
    assert cancel(delivery_db, original)["status"] == "cancelled"
    assert history(delivery_db, conversation_id)["turns"][-1]["status"] == "queued"
    new = deliver_turn(
        delivery_db, conversation_id, new_turn, [],
        AgentRunResult(AgentRunStatus.REPORT, report="Different investigation", model_turn=2),
    )
    assert new is not None and new != original
    old_view = investigation_view(delivery_db, original)
    assert old_view["status"] == "cancelled"
    assert [turn["id"] for turn in old_view["turns"]] == [original_turn]
    assert cancel(delivery_db, original)["status"] == "cancelled"
    assert [turn["id"] for turn in investigation_view(delivery_db, new)["turns"]] == [new_turn]
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == new


def test_legacy_investigation_cancel_waits_for_its_worker_and_does_not_cancel_an_unrelated_turn(delivery_db) -> None:
    _, _, investigate = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    legacy = create_independent(delivery_db, investigate, uuid4(), "legacy", "Which service is down?")["id"]
    worker = uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
    job = _row(delivery_db, "SELECT job_id FROM investigations WHERE id=%s", (legacy,))["job_id"]
    assert claim(delivery_db, legacy, job, worker) is not None
    conversation, _, unrelated = _seed_turn(delivery_db)

    assert cancel(delivery_db, legacy) == {"id": legacy, "status": "cancelling"}
    assert cancel(delivery_db, legacy) == {"id": legacy, "status": "cancelling"}
    assert detail(delivery_db, legacy)["status"] == "cancelling"
    assert history(delivery_db, conversation)["turns"][-1]["id"] == unrelated
    assert history(delivery_db, conversation)["turns"][-1]["status"] == "queued"


@pytest.mark.parametrize("kind", [AgentRunStatus.HANDOFF, AgentRunStatus.REPORT])
def test_formal_origin_derives_one_line_public_title_without_storing_prose_twice(delivery_db, kind) -> None:
    conversation, _, turn = _seed_turn(delivery_db, content="Original question fallback")
    from faultlens.persistence.postgres.turn_gate import claim_queued_turn

    worker, attempt = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        job_id = conn.execute("SELECT job_id FROM turns WHERE id=%s", (turn,)).fetchone()["job_id"]
    assert claim_queued_turn(delivery_db, str(turn), job_id, attempt, worker) is not None
    repository = PostgresConversationRepository(delivery_db, conversation, turn, attempt, worker, formal_results=True)
    body = "One line of assistant prose."
    asyncio.run(repository.deliver([], AgentRunResult(kind, report=body), summary=None, sensitive_processed=False))

    current = history(delivery_db, conversation)
    investigation_id = current["active_investigation"]["id"]
    detail = canonical_investigation_detail(delivery_db, investigation_id)
    assert detail["display_name"] == body and current["messages"][-1]["content"] == body
    assert detail["turns"][0]["assistant_content"] == body
    assert detail["report"] == (body if kind is AgentRunStatus.REPORT else None)
    assert _row(delivery_db, "SELECT display_name FROM investigations WHERE id=%s", (investigation_id,)) == {
        "display_name": None,
    }


def test_open_legacy_job_blocks_only_formal_group_creation_until_terminal(delivery_db) -> None:
    conversation, source, source_turn = _seed_turn(delivery_db)
    deliver_turn(delivery_db, conversation, source_turn, [], AgentRunResult(AgentRunStatus.NONE, report="Original answer"))
    worker_id, legacy = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker_id,))
        job = conn.execute("INSERT INTO procrastinate_jobs(queue_name,task_name,args) "
                           "VALUES ('investigations','faultlens.investigate','{}') RETURNING id").fetchone()["id"]
        conn.execute(
            "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,request_id,job_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,'queued','[]')",
            (legacy, conversation, source, source_turn, legacy, uuid4(), job),
        )
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (legacy, conversation))

    def deliver(result: AgentRunResult) -> UUID:
        from faultlens.persistence.postgres.turn_gate import claim_queued_turn

        _, _, turn = _seed_turn(delivery_db, conversation)
        job_id = _row(delivery_db, "SELECT job_id FROM turns WHERE id=%s", (turn,))["job_id"]
        attempt = uuid4()
        assert claim_queued_turn(delivery_db, str(turn), job_id, attempt, worker_id) is not None
        store = PostgresConversationRepository(delivery_db, conversation, turn, attempt, worker_id, formal_results=True)
        loaded = asyncio.run(store.load_session(None))
        assert loaded.selected_investigation_id is None
        asyncio.run(store.deliver([], result, summary=None, sensitive_processed=False,
                                  selected_investigation_id=loaded.selected_investigation_id))
        return turn

    ordinary = deliver(AgentRunResult(AgentRunStatus.NONE, report="Unrelated answer"))
    assert history(delivery_db, conversation)["turns"][-1]["id"] == ordinary
    assert history(delivery_db, conversation)["turns"][-1]["status"] == "succeeded"
    rejected = deliver(AgentRunResult(AgentRunStatus.REPORT, report="Rejected report"))
    before_cancel = history(delivery_db, conversation)
    assert before_cancel["active_investigation"]["id"] == legacy
    assert before_cancel["active_investigation"]["status"] == "queued"
    assert before_cancel["turns"][-1]["id"] == rejected
    assert before_cancel["turns"][-1]["error_code"] == "investigation_context_stale"
    assert before_cancel["turns"][-1]["assistant_message_id"] is None

    assert cancel(delivery_db, legacy)["status"] == "cancelled"
    accepted = deliver(AgentRunResult(AgentRunStatus.HANDOFF, report="Which service?"))
    after_cancel = history(delivery_db, conversation)
    current = after_cancel["active_investigation"]
    assert current["id"] != legacy and current["status"] == "running"
    assert after_cancel["turns"][-1]["id"] == accepted
    assert after_cancel["turns"][-1]["investigation_id"] == current["id"]


def test_admitted_legacy_context_read_returns_scoped_original_and_records_progress(delivery_db) -> None:
    from faultlens.investigations import archive_context, save_pending_tool_call, set_tool_lifecycle
    from faultlens.tool_pipeline import CallState, ToolCall, execute_call
    from faultlens.tools.legacy_investigation import LegacyInvestigationControls

    _, _, investigate = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    current = create_independent(delivery_db, investigate, uuid4(), "legacy", "Current question")["id"]
    foreign = create_independent(delivery_db, investigate, uuid4(), "legacy", "Foreign question")["id"]
    worker, name, call_id = uuid4(), "read_context_message", "read-original"
    args = {"message_id": "archive:shared-id", "offset": 5}
    assistant = {"role": "assistant", "content": None, "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(args)}},
    ]}
    job = _row(delivery_db, "SELECT job_id FROM investigations WHERE id=%s", (current,))["job_id"]
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        archive_context(conn, current, [{"role": "user", "id": args["message_id"], "content": "old: current original"}])
        archive_context(conn, foreign, [{"role": "user", "id": args["message_id"], "content": "old: foreign original"}])
    assert claim(delivery_db, current, job, worker) is not None
    save_pending_tool_call(delivery_db, current, job, assistant, 1, worker_run_id=worker)
    registry = build_default_registry()
    controls = LegacyInvestigationControls(delivery_db, current, job, worker)
    executor = controls.bind(registry, 1, assistant, frozenset())[name]

    def lifecycle(event):
        if event.state is CallState.RUNNING:
            set_tool_lifecycle(delivery_db, current, 1, call_id, "running", job_id=job, worker_run_id=worker)

    call = asyncio.run(execute_call(ToolCall(call_id, name, args), registry, ToolSet("legacy", frozenset({name})),
                                   executor, record=lifecycle, defer_settlement=True))
    assert call.result.tool_result == {"message_id": args["message_id"], "source": "user", "content": "current original",
                                       "offset": 5, "next_offset": None, "complete": True, "kind": "original_message"}
    progress, = detail(delivery_db, current)["responsiveness"]
    assert progress["call_id"] == call_id and progress["observation"]


def test_mapping_submit_reuses_only_the_original_committed_call_after_worker_recovery(delivery_db) -> None:
    from faultlens.investigations import save_pending_tool_call, set_tool_lifecycle
    from faultlens.service_mappings import list_mappings, save_admitted_mapping
    from faultlens.tool_pipeline import AgentToolContext, ToolCall

    _, _, investigate = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    legacy = create_independent(delivery_db, investigate, uuid4(), "legacy", "Which service is down?")["id"]
    first_worker, replacement = uuid4(), uuid4()
    tool, call_id = "submit_service_mapping", "map-service"
    connections = {"tempo": "http://tempo.test"}
    arguments = {"service": "checkout", "source": "tempo", "query_identifier": "trace-1",
                 "status": "candidate", "uncertainty": "current owner only"}
    context = AgentToolContext(connections, {}, {})
    call = ToolCall(call_id, tool, arguments, context=context)
    job = _row(delivery_db, "SELECT job_id FROM investigations WHERE id=%s", (legacy,))["job_id"]
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (first_worker,))
    assert claim(delivery_db, legacy, job, first_worker) is not None
    save_pending_tool_call(delivery_db, legacy, job, {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": tool, "arguments": json.dumps(arguments)}},
    ]}, 1, worker_run_id=first_worker)
    set_tool_lifecycle(delivery_db, legacy, 1, call_id, "running", job_id=job, worker_run_id=first_worker)

    def submit_mapping(worker: UUID, admitted: ToolCall = call):
        return save_admitted_mapping(delivery_db, legacy, job, worker, 1, admitted)

    original = submit_mapping(first_worker)
    assert original == {"status": "saved", "mapping_id": original["mapping_id"],
                        "mapping_status": "candidate", "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}
    with delivery_db.connection() as conn:
        # The mapping is committed but the complete batch checkpoint has not advanced.
        conn.execute("UPDATE worker_runs SET exited_at=now(),reconciled_at=now(),exit_code=1 WHERE id=%s", (first_worker,))
        conn.execute("UPDATE investigations SET status='recovering' WHERE id=%s", (legacy,))
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (replacement,))
    assert claim(delivery_db, legacy, job, replacement) is not None
    set_tool_lifecycle(delivery_db, legacy, 1, call_id, "running", job_id=job, worker_run_id=replacement)
    with pytest.raises(ValueError):
        submit_mapping(first_worker)
    with pytest.raises(ValueError):
        submit_mapping(replacement, ToolCall(call_id, tool, dict(arguments, service="another-service")))
    assert submit_mapping(replacement) == original
    assert cancel(delivery_db, legacy)["status"] == "cancelling"
    with pytest.raises(ValueError):
        submit_mapping(replacement)
    with delivery_db.connection() as conn:
        mapping, = list_mappings(conn, connection_id=connections["tempo"], scope=None)
    assert str(mapping["id"]) == original["mapping_id"] and mapping["version"] == 1


@pytest.mark.parametrize("proof", ["owned", "foreign", "retired", "changed_connection", "cancelled_result", "unlinked"])
def test_mapping_submit_uses_current_legacy_evidence_not_historical_proof(delivery_db, proof) -> None:
    from faultlens.investigations import save_pending_tool_call, set_tool_lifecycle
    from faultlens.service_mappings import append_mapping, list_mappings, save_admitted_mapping
    from faultlens.tool_pipeline import AgentToolContext, ToolCall

    _, _, investigate = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    investigation_id = create_independent(delivery_db, investigate, uuid4(), "legacy", "Identify checkout")["id"]
    other_id = create_independent(delivery_db, investigate, uuid4(), "legacy", "Other service")["id"]
    job_id = _row(delivery_db, "SELECT job_id FROM investigations WHERE id=%s", (investigation_id,))["job_id"]
    worker, acquisition_id, evidence_id = uuid4(), uuid4(), uuid4()
    source = "tempo"
    connections = {source: "http://tempo.test"}
    connection_id = "http://old-tempo.test" if proof == "changed_connection" else connections[source]
    evidence_owner = other_id if proof == "foreign" else investigation_id
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                     "VALUES (%s,%s,'trace','tempo_read_trace','{}','succeeded',%s)",
                     (acquisition_id, evidence_owner, Jsonb({"status": "cancelled" if proof == "cancelled_result" else "success"})))
        conn.execute("INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,connection_id,completeness,value) "
                     "VALUES (%s,%s,%s,%s,'trace:trace-1',%s,'complete','{}')",
                     (evidence_id, evidence_owner, acquisition_id, source, connection_id))
        if proof == "retired":
            append_mapping(conn, service="historical", connection_id=connection_id, scope=None,
                           source=source, query_identifier="trace-1", status="verified", evidence_id=evidence_id,
                           uncertainty="Once verified; still historical")
    if proof == "retired":
        assert cleanup_evidence(delivery_db, retention_seconds=0, max_bytes=0) == 1

    name, call_id = "submit_service_mapping", "verify-mapping"
    arguments = {"service": "checkout", "source": source, "query_identifier": "other" if proof == "unlinked" else "trace-1",
                 "status": "verified", "uncertainty": "scope unknown", "evidence_id": str(evidence_id)}
    assert claim(delivery_db, investigation_id, job_id, worker) is not None
    save_pending_tool_call(delivery_db, investigation_id, job_id, {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}},
    ]}, 2, worker_run_id=worker)
    set_tool_lifecycle(delivery_db, investigation_id, 2, call_id, "running", job_id=job_id, worker_run_id=worker)
    result = save_admitted_mapping(delivery_db, investigation_id, job_id, worker, 2,
                                   ToolCall(call_id, name, arguments, context=AgentToolContext(connections, {}, {})))
    with delivery_db.connection() as conn:
        rows = list_mappings(conn, connection_id=connections[source], scope=None)
    if proof == "owned":
        assert result["status"] == "saved" and result["mapping_status"] == "verified"
        mapping, = rows
        assert mapping["evidence_id"] == evidence_id and mapping["evidence_investigation_id"] == investigation_id
        assert mapping["scope"] is None
    else:
        assert result == {"status": "rejected", "reason": "evidence or mapping validation failed"}
        assert [row["service"] for row in rows] == (["historical"] if proof == "retired" else [])


def test_failed_turn_is_durable_but_does_not_fail_active_investigation(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)
    active_id = uuid4()
    with delivery_db.connection() as conn:
        conn.execute(
            "INSERT INTO investigations(id,turn_id,conversation_id,source_message_id,source_turn_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,'running','[]')",
            (active_id, turn_id, conversation_id, message_id, turn_id),
        )
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (active_id, conversation_id))

    deliver_turn(delivery_db, conversation_id, turn_id, [], AgentRunResult(AgentRunStatus.FAILED, error_code="model_error", model_turn=1))

    turn = _row(delivery_db, "SELECT status,response,error_code,error_message,investigation_id FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "failed"
    assert turn["response"]["status"] == "failed"
    assert turn["error_code"] == "model_error"
    assert turn["error_message"] == "Turn failed"
    assert turn["investigation_id"] is None
    assert _row(delivery_db, "SELECT status FROM investigations WHERE id=%s", (active_id,))["status"] == "running"
    assert _row(delivery_db, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation_id,))["active_investigation_id"] == active_id


def test_claimed_turn_failure_uses_legacy_safe_history_text(delivery_db) -> None:
    conversation_id, _, turn_id = _seed_turn(delivery_db)
    attempt, worker = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s", (attempt, worker, turn_id))
    result = AgentRunResult(AgentRunStatus.FAILED, error_code="model_timeout", model_turn=1)

    assert deliver_turn(delivery_db, conversation_id, turn_id, [], result, owner=(uuid4(), worker)) is None
    assert _row(delivery_db, "SELECT status FROM turns WHERE id=%s", (turn_id,))["status"] == "running"
    assert deliver_turn(delivery_db, conversation_id, turn_id, [], result, owner=(attempt, worker)) is None
    assert _row(delivery_db, "SELECT status,error_code,error_message FROM turns WHERE id=%s", (turn_id,)) == {
        "status": "failed", "error_code": "model_timeout", "error_message": "处理失败，未保存助手回答（model_timeout）",
    }


def test_failed_turn_preserves_checkpoint_without_delivering_failure_notice(delivery_db) -> None:
    conversation, _, turn = _seed_turn(delivery_db)
    checkpoint = [{"role": "user", "content": "Original checkpoint"}]
    with delivery_db.connection() as conn:
        conn.execute("UPDATE turns SET turn_checkpoint=%s,model_turn=1 WHERE id=%s", (Jsonb(checkpoint), turn))

    result = AgentRunResult(
        AgentRunStatus.FAILED, error_code="handoff_failed", model_turn=2,
        failure_message="Report compensation was undeliverable", preserve_checkpoint=True,
    )
    messages = [{"role": "user", "content": "Unsaved checkpoint"}]

    assert deliver_turn(delivery_db, conversation, turn, messages, result) is None
    assert _row(delivery_db, "SELECT status,assistant_message_id,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn,)) == {
        "status": "failed", "assistant_message_id": None, "turn_checkpoint": checkpoint, "model_turn": 1,
    }
    assert [message["role"] for message in history(delivery_db, conversation)["messages"]] == ["user"]


def test_view_preserves_legacy_origin_when_a_failed_turn_is_linked(delivery_db) -> None:
    conversation_id, source_message, origin_turn = _seed_turn(delivery_db, content="Original incident question")
    investigation_id, legacy_call, legacy_evidence = uuid4(), uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute(
            "INSERT INTO investigations(id,turn_id,conversation_id,source_message_id,source_turn_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,'running','[]')",
            (investigation_id, origin_turn, conversation_id, source_message, origin_turn),
        )
        conn.execute("UPDATE turns SET status='handed_off',investigation_id=%s WHERE id=%s", (investigation_id, origin_turn))
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (investigation_id, conversation_id))
        conn.execute(
            "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
            "VALUES (%s,%s,'legacy-call','query','{}','succeeded','{}')", (legacy_call, investigation_id),
        )
        conn.execute(
            "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,completeness,value) "
            "VALUES (%s,%s,%s,'prometheus','legacy-api','complete','{}')", (legacy_evidence, investigation_id, legacy_call),
        )
    _, _, ordinary_turn = _seed_turn(delivery_db, conversation_id, content="Ordinary question")
    assert deliver_turn(delivery_db, conversation_id, ordinary_turn, [], AgentRunResult(AgentRunStatus.NONE, report="Ordinary answer")) is None
    _, _, failed_turn = _seed_turn(delivery_db, conversation_id, content="Follow-up")
    assert deliver_turn(delivery_db, conversation_id, failed_turn, [], AgentRunResult(AgentRunStatus.FAILED, error_code="model_error")) is None

    view = investigation_view(delivery_db, investigation_id)
    assert view["status"] == "running"
    assert view["display_name"] == "Original incident question"
    assert view["report"] is None
    assert [(turn["id"], turn["result_type"]) for turn in view["turns"]] == [(origin_turn, "handoff")]
    assert history(delivery_db, conversation_id)["turns"][-1]["error_code"] == "model_error"
    assert [call["id"] for call in view["tool_calls"]] == [legacy_call]
    assert [item["id"] for item in view["evidence"]] == [legacy_evidence]


def test_view_preserves_structured_report_for_legacy_independent_investigation(delivery_db) -> None:
    investigation_id = uuid4()
    report = {"conclusion": "Insufficient evidence", "evidence": []}
    with delivery_db.connection() as conn:
        conn.execute(
            "INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_inconclusive','[]')",
            (investigation_id, investigation_id),
        )
        conn.execute(
            "INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,%s)",
            (uuid4(), investigation_id, Jsonb(report)),
        )

    view = investigation_view(delivery_db, investigation_id)
    assert view["status"] == "completed_inconclusive"
    assert view["report"] == report
    assert view["turns"] == []
    assert investigation_view(delivery_db, uuid4()) is None


def test_public_canonical_detail_only_projects_references_from_linked_turns(delivery_db) -> None:
    conversation, first_source, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(delivery_db, conversation, origin, [],
                                 AgentRunResult(AgentRunStatus.HANDOFF, report="Need more context"))
    _, ordinary_source, ordinary = _seed_turn(delivery_db, conversation)
    deliver_turn(delivery_db, conversation, ordinary, [], AgentRunResult(AgentRunStatus.NONE, report="Not a report"))
    _, next_source, continuation = _seed_turn(delivery_db, conversation)
    referenced, unrelated = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        for historical in (referenced, unrelated):
            conn.execute(
                "INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_inconclusive','[]')",
                (historical, historical),
            )
        for source, historical in ((first_source, referenced), (next_source, referenced), (ordinary_source, unrelated)):
            conn.execute("INSERT INTO message_investigation_references(message_id,conversation_id,investigation_id) "
                         "VALUES (%s,%s,%s)", (source, conversation, historical))
    deliver_turn(delivery_db, conversation, continuation, [], AgentRunResult(AgentRunStatus.REPORT, report="A formal report"),
                 selected_investigation_id=investigation)

    public = canonical_investigation_detail(delivery_db, investigation)
    assert public["related_investigations"] == [{"referenced_investigation_id": referenced, "source_message_id": first_source}]
    assert [turn["id"] for turn in public["turns"]] == [origin, continuation]
    history_turns = history(delivery_db, conversation)["turns"]
    assert [(turn["id"], turn.get("result_type"), turn["investigation_id"]) for turn in history_turns] == [
        (origin, "handoff", investigation), (ordinary, None, None), (continuation, "report", investigation),
    ]


def test_reference_selector_offers_formal_continuation_not_handoff(delivery_db) -> None:
    source, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(delivery_db, source, origin, [],
                                 AgentRunResult(AgentRunStatus.HANDOFF, report="Need more context"))
    assert eligible_references(delivery_db) == {"investigations": []}

    _, _, continuation = _seed_turn(delivery_db, source)
    text = "## Incident report\nThe upstream timed out."
    deliver_turn(delivery_db, source, continuation, [{"role": "tool", "content": "private raw payload"}],
                 AgentRunResult(AgentRunStatus.REPORT, report=text), selected_investigation_id=investigation)

    report_id = history(delivery_db, source)["turns"][-1]["assistant_message_id"]
    assert eligible_references(delivery_db) == {"investigations": [
        {"id": investigation, "status": "completed", "report_id": report_id, "report": text},
    ]}


def test_submit_can_explicitly_reference_another_conversations_formal_report(delivery_db) -> None:
    source, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(delivery_db, source, origin, [], AgentRunResult(AgentRunStatus.REPORT, report="Formal report"))
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))

    result = submit(delivery_db, task, receiver, "Explain the earlier conclusion", uuid4(), "reference",
                    reference_ids=[investigation, investigation])

    assert result["status"] == "queued"
    receiving_history = history(delivery_db, receiver)
    assert receiving_history["active_investigation"] is None
    assert receiving_history["turns"][0]["investigation_id"] is None
    assert [ref["investigation_id"] for ref in receiving_history["messages"][0]["references"]] == [str(investigation)]


def test_conversation_history_reads_only_formal_report_text_for_canonical_reference(delivery_db) -> None:
    source, _, turn = _seed_turn(delivery_db)
    _seed_turn_records(delivery_db, source, turn)
    text = "## Formal report\nThe upstream timed out."
    investigation = deliver_turn(delivery_db, source, turn, [
        {"role": "assistant", "content": text, "reasoning_content": "provider reasoning"},
        {"role": "tool", "content": "private tool result"},
    ], AgentRunResult(AgentRunStatus.REPORT, report=text))
    report_id = history(delivery_db, source)["turns"][0]["assistant_message_id"]
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    submit(delivery_db, task, receiver, "Explain this", uuid4(), "reference", reference_ids=[investigation])

    assert history(delivery_db, receiver)["messages"][0]["references"] == [{
        "investigation_id": str(investigation), "status": "completed", "report_id": str(report_id),
        "report": text, "report_unavailable_reason": None, "evidence": [],
    }]


def test_context_source_reads_reference_for_its_explicit_turn_only(delivery_db) -> None:
    source, _, origin = _seed_turn(delivery_db)
    _seed_turn_records(delivery_db, source, origin)
    text = "A report, not a new observation."
    investigation = deliver_turn(delivery_db, source, origin, [
        {"role": "assistant", "content": text, "reasoning_content": "provider reasoning"},
        {"role": "tool", "content": "private tool result"},
    ], AgentRunResult(AgentRunStatus.REPORT, report=text))
    report_id = history(delivery_db, source)["turns"][0]["assistant_message_id"]
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    selected = submit(delivery_db, task, receiver, "Explain this", uuid4(), "reference", reference_ids=[investigation])
    deliver_turn(delivery_db, receiver, selected["id"], [], AgentRunResult(AgentRunStatus.NONE, report="An explanation"))
    unrelated = submit(delivery_db, task, receiver, "New question", uuid4(), "unrelated")

    def load(conversation_id, turn_id):
        store = PostgresConversationRepository(delivery_db, conversation_id, turn_id, uuid4(), uuid4())
        return asyncio.run(store.load())

    context_source = load(receiver, selected["id"])
    assert context_source.referenced_reports == [{
        "message_id": str(selected["user_message_id"]), "investigation_id": str(investigation),
        "status": "completed", "report_id": str(report_id), "report": text,
    }]
    assert context_source.running_investigation is None
    assert load(receiver, unrelated["id"]).referenced_reports == []
    assert load(source, selected["id"]).referenced_reports == []


def test_chat_can_reference_legacy_and_canonical_reports_together(delivery_db) -> None:
    source, _, turn = _seed_turn(delivery_db)
    prose = "Formal report from an earlier conversation."
    canonical = deliver_turn(delivery_db, source, turn, [], AgentRunResult(AgentRunStatus.REPORT, report=prose))
    canonical_report_id = history(delivery_db, source)["turns"][0]["assistant_message_id"]
    legacy, legacy_report_id = uuid4(), uuid4()
    structured = {"conclusion": "A legacy structured report", "evidence": []}
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_conclusive','[]')",
                     (legacy, legacy))
        conn.execute("INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,%s)",
                     (legacy_report_id, legacy, Jsonb(structured)))

    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    accepted = submit(delivery_db, task, receiver, "Explain both historical results", uuid4(), "mixed",
                      reference_ids=[legacy, canonical])
    receiving_history = history(delivery_db, receiver)
    message, = receiving_history["messages"]
    expected = {str(legacy): (str(legacy_report_id), structured), str(canonical): (str(canonical_report_id), prose)}
    assert {item["investigation_id"]: (item["report_id"], item["report"]) for item in message["references"]} == expected
    assert receiving_history["active_investigation"] is None
    store = PostgresConversationRepository(delivery_db, receiver, accepted["id"], uuid4(), uuid4())
    model_history = asyncio.run(store.load())
    assert {item["investigation_id"]: (item["report_id"], item["report"]) for item in model_history.referenced_reports} == expected
    assert all(item["message_id"] == str(message["id"]) for item in model_history.referenced_reports)
    assert model_history.running_investigation is None


def test_legacy_reference_contract_survives_report_and_evidence_retirement(delivery_db) -> None:
    legacy, report_id, call_id, evidence_id = (uuid4() for _ in range(4))
    report = {"conclusion": "Legacy conclusion", "evidence": [str(evidence_id)]}
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_conclusive','[]')",
                     (legacy, legacy))
        conn.execute("INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,%s)",
                     (report_id, legacy, Jsonb(report)))
        conn.execute("INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                     "VALUES (%s,%s,'legacy-call','query','{}','succeeded','{}')", (call_id, legacy))
        conn.execute("INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,completeness,value) "
                     "VALUES (%s,%s,%s,'prometheus','service','complete','{}')", (evidence_id, legacy, call_id))
    assert eligible_references(delivery_db) == {"investigations": [
        {"id": legacy, "status": "completed_conclusive", "report_id": report_id, "report": report},
    ]}
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    accepted = submit(delivery_db, task, receiver, "Explain this", uuid4(), "reference", reference_ids=[legacy])
    store = PostgresConversationRepository(delivery_db, receiver, accepted["id"], uuid4(), uuid4())
    core = {"investigation_id": str(legacy), "status": "completed_conclusive", "report_id": str(report_id)}
    assert asyncio.run(store.load()).referenced_reports == [
        {**core, "message_id": str(accepted["user_message_id"]), "report": report},
    ]
    assert history(delivery_db, receiver)["messages"][0]["references"] == [{
        **core, "report": report, "report_unavailable_reason": None,
        "evidence": [{"id": str(evidence_id), "available": True, "unavailable_reason": None}],
    }]

    assert cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0) == 1
    assert cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0) == 1
    assert eligible_references(delivery_db) == {"investigations": []}
    assert asyncio.run(store.load()).referenced_reports == []
    assert history(delivery_db, receiver)["messages"][0]["references"] == [{
        **core, "report": None, "report_unavailable_reason": "capacity",
        "evidence": [{"id": str(evidence_id), "available": False, "unavailable_reason": "capacity"}],
    }]
    fresh_receiver = create_conversation(delivery_db)["id"]
    with pytest.raises(HTTPException) as exc:
        submit(delivery_db, task, fresh_receiver, "Explain the retired report", uuid4(), "retired", reference_ids=[legacy])
    assert exc.value.status_code == 422
    assert history(delivery_db, fresh_receiver)["messages"] == []


def test_selector_and_submit_reject_handoff_failed_and_foreign_assistant_messages(delivery_db) -> None:
    source, _, origin = _seed_turn(delivery_db)
    handoff = deliver_turn(delivery_db, source, origin, [], AgentRunResult(AgentRunStatus.HANDOFF, report="Next steps"))
    _, _, failed_turn = _seed_turn(delivery_db, source)
    deliver_turn(delivery_db, source, failed_turn, [], AgentRunResult(AgentRunStatus.FAILED, error_code="incomplete"),
                 selected_investigation_id=handoff)
    foreign, _, other_turn = _seed_turn(delivery_db)
    deliver_turn(delivery_db, foreign, other_turn, [], AgentRunResult(AgentRunStatus.NONE, report="Unrelated private answer"))
    foreign_message_id = history(delivery_db, foreign)["turns"][0]["assistant_message_id"]
    source2, _, origin2 = _seed_turn(delivery_db)
    invalid_report = deliver_turn(delivery_db, source2, origin2, [], AgentRunResult(AgentRunStatus.REPORT, report="Formal text"))
    with delivery_db.connection() as conn:
        conn.execute("UPDATE turns SET assistant_message_id=%s WHERE id=%s", (foreign_message_id, origin2))
        # Even a completed aggregate does not turn a handoff or failed Turn into a report.
        conn.execute("UPDATE investigations SET status='completed' WHERE id=%s", (handoff,))

    assert eligible_references(delivery_db) == {"investigations": []}
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    for investigation in (handoff, invalid_report):
        with pytest.raises(HTTPException) as exc:
            submit(delivery_db, task, receiver, "Explain this", uuid4(), "reference", reference_ids=[investigation])
        assert exc.value.status_code == 422
    assert history(delivery_db, receiver)["messages"] == []


def test_view_collects_only_linked_turn_tools_and_evidence(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    outsider, _, foreign = _seed_turn(delivery_db)
    origin_calls, origin_evidence = _seed_turn_records(delivery_db, conversation, origin)
    _seed_turn_records(delivery_db, outsider, foreign)
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need regional details", model_turn=3),
    )
    _, _, ordinary = _seed_turn(delivery_db, conversation)
    _seed_turn_records(delivery_db, conversation, ordinary)
    deliver_turn(delivery_db, conversation, ordinary, [], AgentRunResult(AgentRunStatus.NONE, report="No change"))
    _, _, continuation = _seed_turn(delivery_db, conversation)
    next_calls, next_evidence = _seed_turn_records(delivery_db, conversation, continuation)
    deliver_turn(
        delivery_db, conversation, continuation, [], AgentRunResult(AgentRunStatus.REPORT, report="Report", model_turn=3),
        selected_investigation_id=investigation,
    )

    view = investigation_view(delivery_db, investigation)
    assert [turn["id"] for turn in view["turns"]] == [origin, continuation]
    assert [(row["id"], row["turn_id"], row["model_turn"], row["call_id"]) for row in view["tool_calls"]] == [
        (ids[index], turn, model_turn, call_id)
        for turn, ids in [(origin, origin_calls), (continuation, next_calls)]
        for index, (model_turn, call_id) in enumerate([(1, "z-first"), (1, "a-second"), (2, "z-first")])
    ]
    assert [(row["status"], row["result"]) for row in view["tool_calls"][:3]] == [
        ("completed", {"cpu": 40}), ("failed", {"error": "unavailable"}), ("unknown", None),
    ]
    assert {(row["id"], row["turn_id"], row["model_turn"], row["call_id"]) for row in view["evidence"]} == {
        (origin_evidence, origin, 3, "no-wal"), (next_evidence, continuation, 3, "no-wal"),
    }


def _seed_turn_records(pool, conversation_id: UUID, turn_id: UUID) -> tuple[list[UUID], UUID]:
    first, second, later, evidence = [uuid4() for _ in range(4)]
    with pool.connection() as conn:
        for row_id, model_turn, index, call_id, status, result in (
            (second, 1, 1, "a-second", "failed", Jsonb({"error": "unavailable"})),
            (later, 2, 0, "z-first", "unknown", None),
            (first, 1, 0, "z-first", "completed", Jsonb({"cpu": 40})),
        ):
            conn.execute(
                "INSERT INTO investigation_tool_calls(id,conversation_id,turn_id,model_turn,call_index,call_id,"
                "tool_name,arguments,status,result,completed_at) VALUES (%s,%s,%s,%s,%s,%s,'query','{}',%s,%s,now())",
                (row_id, conversation_id, turn_id, model_turn, index, call_id, status, result),
            )
        conn.execute(
            "INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,completeness,value) "
            "VALUES (%s,%s,%s,3,'no-wal','prometheus','service','complete','{}')",
            (evidence, conversation_id, turn_id),
        )
    return [first, second, later], evidence


def test_investigation_links_and_active_selection_enforce_same_conversation(delivery_db) -> None:
    conversation, _, first_turn = _seed_turn(delivery_db)
    outsider, _, foreign_turn = _seed_turn(delivery_db)
    closed = deliver_turn(delivery_db, conversation, first_turn, [], AgentRunResult(AgentRunStatus.REPORT, report="Closed"))
    _, _, second_turn = _seed_turn(delivery_db, conversation)
    active = deliver_turn(delivery_db, conversation, second_turn, [], AgentRunResult(AgentRunStatus.HANDOFF, report="New"))

    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="investigation_turns_turn_owner_fk"):
        with delivery_db.connection() as conn:
            conn.execute(
                "INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) "
                "VALUES (%s,%s,%s,'failed')", (active, foreign_turn, conversation),
            )
    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="investigation_turns_investigation_owner_fk"):
        with delivery_db.connection() as conn:
            conn.execute(
                "INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) "
                "VALUES (%s,%s,%s,'failed')", (active, foreign_turn, outsider),
            )
    with pytest.raises(psycopg.errors.UniqueViolation):
        with delivery_db.connection() as conn:
            conn.execute(
                "INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) "
                "VALUES (%s,%s,%s,'failed')", (closed, second_turn, conversation),
            )
    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="conversations_active_investigation_owner_fk"):
        with delivery_db.connection() as conn:
            conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (active, outsider))
    with pytest.raises(psycopg.errors.ForeignKeyViolation, match="turn_evidence_turn_owner_fk"):
        with delivery_db.connection() as conn:
            conn.execute(
                "INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,completeness,value) "
                "VALUES (%s,%s,%s,1,'call','prometheus','service','complete','{}')", (uuid4(), conversation, foreign_turn),
            )
    assert running_investigation_context(delivery_db, outsider) is None
    assert [turn["id"] for turn in investigation_view(delivery_db, active)["turns"]] == [second_turn]


def test_upgrade_and_legacy_retention_preserve_turn_owned_artifacts(isolated_delivery_settings) -> None:
    migrations = ROOT / "migrations"
    with psycopg.connect(isolated_delivery_settings.dsn) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version (version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for number in range(1, 38):
            path, = migrations.glob(f"{number:03d}_*.sql")
            conn.execute(path.read_text(encoding="utf-8"))
        conn.execute("UPDATE faultlens_schema_version SET version=37")

    # Populate existing link/active rows and legacy artifacts before migration.
    legacy, legacy_call, evidence, report, canonical, assistant = (uuid4() for _ in range(6))
    with ConnectionPool(isolated_delivery_settings.dsn, kwargs={"row_factory": dict_row}, open=True) as pool:
        conversation, user, turn = _seed_turn(pool)
        with pool.connection() as conn:
            # Seed the v37 representation directly; current delivery requires
            # the migrated schema, just as the production pool does.
            conn.execute(
                "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,status,model_context) "
                "VALUES (%s,%s,%s,%s,%s,'completed','[]')", (canonical, conversation, user, turn, turn),
            )
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) "
                         "VALUES (%s,%s,'assistant','Formal report',2)", (assistant, conversation))
            conn.execute("UPDATE turns SET status='handed_off',investigation_id=%s,assistant_message_id=%s,"
                         "response=%s WHERE id=%s", (canonical, assistant, Jsonb({"report": "Formal report"}), turn))
            conn.execute("INSERT INTO investigation_turns(investigation_id,conversation_id,turn_id,result_type) "
                         "VALUES (%s,%s,%s,'report')", (canonical, conversation, turn))
            conn.execute("UPDATE conversations SET active_investigation_id=%s,next_seq=3 WHERE id=%s",
                         (canonical, conversation))
            conn.execute(
                "INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_inconclusive','[]')",
                (legacy, legacy),
            )
            conn.execute(
                "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                "VALUES (%s,%s,'legacy-call','query','{}','succeeded','{}')", (legacy_call, legacy),
            )
            conn.execute(
                "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,completeness,value) "
                "VALUES (%s,%s,%s,'prometheus','legacy-api','complete','{}')", (evidence, legacy, legacy_call),
            )
            conn.execute(
                "INSERT INTO investigation_reports(id,investigation_id,content) VALUES (%s,%s,'{\"conclusion\":\"Legacy\"}')",
                (report, legacy),
            )

    migrate.main()
    migrate.main()
    with create_pool(isolated_delivery_settings) as pool:
        calls, turn_evidence = _seed_turn_records(pool, conversation, turn)
        assert _row(pool, "SELECT active_investigation_id FROM conversations WHERE id=%s", (conversation,)) == {
            "active_investigation_id": canonical,
        }
        assert investigation_view(pool, legacy)["report"] == {"conclusion": "Legacy"}
        assert investigation_view(pool, canonical)["report"] == "Formal report"
        assert _row(pool, "SELECT t.result_type,it.result_type AS historical_kind,t.response FROM turns t "
                    "JOIN investigation_turns it ON (it.conversation_id,it.turn_id)=(t.conversation_id,t.id) "
                    "WHERE t.id=%s", (turn,)) == {
            "result_type": None, "historical_kind": "report", "response": {"report": "Formal report"},
        }
        assert [row["id"] for row in investigation_view(pool, legacy)["evidence"]] == [evidence]
        assert cleanup_evidence(pool, retention_seconds=3600, max_bytes=0) == 1
        assert cleanup_reports(pool, retention_seconds=3600, max_bytes=0) == 1
        old = detail(pool, legacy)
        assert old["report_id"] == report and old["report_unavailable_reason"] == "capacity"
        assert [(row["id"], row["available"], row["unavailable_reason"]) for row in old["evidence"]] == [
            (evidence, False, "capacity"),
        ]
        view = investigation_view(pool, canonical)
        assert view["report"] is None and view["report_unavailable_reason"] == "capacity"
        assert view["report_id"] == history(pool, conversation)["turns"][0]["assistant_message_id"]
        assert [row["id"] for row in view["tool_calls"]] == calls
        assert [row["id"] for row in view["evidence"]] == [turn_evidence]


def test_upgraded_topology_uses_formal_delivery_not_the_later_display_status(isolated_delivery_settings) -> None:
    from test_turn_tempo_search import _claimed_search

    with psycopg.connect(isolated_delivery_settings.dsn) as conn:
        conn.execute(SchemaManager.get_schema())
        conn.execute("CREATE TABLE faultlens_schema_version (version integer PRIMARY KEY)")
        conn.execute("INSERT INTO faultlens_schema_version VALUES (0)")
        for number in range(1, 56):
            path, = (ROOT / "migrations").glob(f"{number:03d}_*.sql")
            conn.execute(path.read_text(encoding="utf-8"))
        conn.execute("UPDATE faultlens_schema_version SET version=55")

    configured = "http://127.0.0.1:1"
    with ConnectionPool(isolated_delivery_settings.dsn, kwargs={"row_factory": dict_row}, open=True) as old:
        conversation, user, turn = _seed_turn(old)
        investigation, assistant = uuid4(), uuid4()
        _, _, orphan = _seed_turn(old)
        with old.connection() as conn:
            conn.execute("INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,status,model_context) "
                         "VALUES (%s,%s,%s,%s,%s,'cancelled','[]')", (investigation, conversation, user, turn, turn))
            conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) "
                         "VALUES (%s,%s,'assistant','Which service?',2)", (assistant, conversation))
            conn.execute("UPDATE turns SET status='handed_off',investigation_id=%s,assistant_message_id=%s,"
                         "response='{}',model_turn=2 WHERE id=%s", (investigation, assistant, turn))
            conn.execute("INSERT INTO investigation_turns(investigation_id,conversation_id,turn_id,result_type) "
                         "VALUES (%s,%s,%s,'handoff')", (investigation, conversation, turn))
            conn.execute("UPDATE conversations SET next_seq=3,active_investigation_id=%s WHERE id=%s", (investigation, conversation))
            conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (orphan,))

        _, _, unfinished = _seed_turn(old, conversation)
        with old.connection() as conn:
            conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (unfinished,))
            for index, (source_turn, connection, callee) in enumerate((
                (turn, configured, "payments"), (turn, configured + "/other", "wrong-connection"),
                (unfinished, configured, "undelivered"), (orphan, configured, "foreign"),
            )):
                batch = uuid4()
                conn.execute("INSERT INTO turn_topology_batches(id,conversation_id,turn_id,model_turn,operation_key) "
                             "SELECT %s,conversation_id,id,1,%s FROM turns WHERE id=%s", (batch, str(index) * 64, source_turn))
                conn.execute("INSERT INTO topology_observations(id,evidence_id,connection_id,source,trace_id,"
                             "observed_start,observed_end,completeness,trigger,reason,edges,limitations,turn_topology_batch_id) "
                             "VALUES (%s,%s,%s,'tempo','sample',now()-interval '1 minute',now(),'partial',"
                             "'investigation','migration fixture',%s,'[]',%s)",
                             (uuid4(), uuid4(), connection, Jsonb([{"caller": "checkout", "callee": callee}]), batch))

    migrate.main()
    with create_pool(isolated_delivery_settings) as pool:
        async def model(_settings, messages, *, tools):
            from test_conversation_http import runtime_items

            items = runtime_items({"messages": messages}, "historical_topology")
            if production:
                item, = items
                edges, = [relationship["edges"] for relationship in item["data"]]
                assert edges == [{"caller": "checkout", "callee": "payments"}]
            else:
                assert items == []
            return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Understood."}}]}

        worker = uuid4()
        with pool.connection() as conn:
            conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        for production in (False, True):
            next_turn = _claimed_search(pool, model, conversation_id=conversation, worker_id=worker,
                                        tempo_url=configured, display_independent=production)
            assert asyncio.run(run_turn(next_turn, sessions=Sessions() if production else None)).status is AgentRunStatus.NONE


def test_delivery_failure_rolls_back_all_turn_side_effects(delivery_db) -> None:
    conversation_id, message_id, turn_id = _seed_turn(delivery_db)
    with delivery_db.connection() as conn:
        conn.execute("CREATE FUNCTION reject_delivery() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'delivery rejected'; END $$")
        conn.execute("CREATE TRIGGER reject_delivery BEFORE INSERT ON investigation_turns FOR EACH ROW EXECUTE FUNCTION reject_delivery()")

    with pytest.raises(psycopg.Error):
        deliver_turn(
            delivery_db, conversation_id, turn_id,
            [{"role": "tool", "content": "observation"}],
            AgentRunResult(AgentRunStatus.REPORT, report="report", model_turn=1),
            summary={"summary": "must roll back with the Turn"},
        )

    turn = _row(delivery_db, "SELECT status,assistant_message_id,turn_checkpoint,model_turn FROM turns WHERE id=%s", (turn_id,))
    assert turn["status"] == "queued"
    assert turn["assistant_message_id"] is None
    assert turn["turn_checkpoint"] is None
    assert turn["model_turn"] == 0
    conversation = _row(delivery_db, "SELECT active_investigation_id,context_summary FROM conversations WHERE id=%s", (conversation_id,))
    assert conversation == {"active_investigation_id": None, "context_summary": None}
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0
    assert _row(delivery_db, "SELECT count(*) AS n FROM messages WHERE conversation_id=%s", (conversation_id,))["n"] == 1


def _wait_for_blocked_backend(gate, blocker_pid, operation) -> int:
    deadline = monotonic() + 10
    while monotonic() < deadline:
        row = gate.execute(
            "SELECT pid FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid))",
            (blocker_pid,),
        ).fetchone()
        if row is not None:
            return row[0]
        if operation.done():
            pytest.fail(f"Expected a PostgreSQL lock wait, but the operation returned {operation.result()!r}")
        sleep(0.01)
    pytest.fail("Expected a PostgreSQL lock wait before the deadline")


def test_ordinary_submit_racing_question_commit_queues_distinct_turn_and_uses_running_context(delivery_db) -> None:
    settings = SimpleNamespace(
        dsn=delivery_db.conninfo, auth_password="", model_key="", sensitive_secrets=(),
        sensitive_fields=(), sensitive_patterns=(), model_name="deepseek-flash", thinking="disabled",
        max_input_tokens=8192, max_output_tokens=128, token_reserve=32,
        token_counter=load_tokenizer(Path(os.environ.get(
            "FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41"),
        ))),
    )
    _, task, _ = create_queue(settings)
    conversation = create_conversation(delivery_db)["id"]
    first = submit(delivery_db, task, conversation, "API errors after release", uuid4(), "first")
    first_turn = first["id"]
    _, evidence = _seed_turn_records(delivery_db, conversation, first_turn)
    worker = uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))

    class Gate:
        @contextmanager
        def admit_model(self):
            yield True

        @contextmanager
        def watch(self):
            yield "running"

    toolset = ToolSet("investigation", frozenset({"ask_user"}))
    registry = build_default_registry()
    preparer = ConversationContextPreparerAdapter(settings, SensitivePolicy(settings), lambda: toolset.schemas(registry))

    async def execute(call):
        tool = validate_arguments(registry, toolset, call["name"], call["arguments"])
        return tool.executor(call["arguments"], call["id"]), 0

    def run(turn_id, model):
        attempt = uuid4()
        with delivery_db.connection() as conn:
            conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s", (attempt, worker, turn_id))
        store = PostgresConversationRepository(delivery_db, conversation, turn_id, attempt, worker)
        return asyncio.run(run_turn(ClaimedTurnInput(
            str(conversation), str(turn_id), store, preparer, model, lambda response, tools: (response, 0),
            Gate(), lambda: None, store, execute,
        )))

    calls = []
    before_delivery = None

    async def ask(messages, tools):
        nonlocal before_delivery
        calls.append("ask")
        before_delivery = history(delivery_db, conversation)
        with pytest.raises(HTTPException) as busy:
            submit(delivery_db, task, conversation, "too early", uuid4(), "busy")
        assert busy.value.status_code == 409
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": "question-1", "type": "function", "function": {
                    "name": "ask_user", "arguments": json.dumps({
                        "question": "Which region?", "missing_information_significance": "Limits evidence scope",
                    }),
                },
            }],
        }}]}

    def queued_jobs():
        # Conversation history intentionally does not expose native queue jobs.
        with delivery_db.connection() as conn:
            return conn.execute("SELECT task_name,args,status FROM procrastinate_jobs ORDER BY id").fetchall()

    def answer_job(turn_id):
        return {"task_name": "faultlens.answer", "args": {"turn_id": str(turn_id)}, "status": "todo"}
    with ThreadPoolExecutor(max_workers=2) as executor, psycopg.connect(delivery_db.conninfo, autocommit=True) as gate:
        lock_key = uuid4().int % (1 << 63)
        gate.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        # A deferred trigger fires at COMMIT, after all formal question writes
        # but while the delivery transaction still holds its conversation lock.
        gate.execute("""
            CREATE FUNCTION pause_question_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(TG_ARGV[0]::bigint);
                RETURN NEW;
            END $$
        """)
        gate.execute(sql.SQL("""
            CREATE CONSTRAINT TRIGGER pause_question_commit
            AFTER INSERT ON investigation_turns DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN (NEW.turn_id = {} AND NEW.result_type = 'handoff')
            EXECUTE FUNCTION pause_question_commit({})
        """).format(sql.Literal(first_turn), sql.Literal(str(lock_key))))
        try:
            delivery = executor.submit(run, first_turn, ask)
            delivery_pid = _wait_for_blocked_backend(gate, gate.info.backend_pid, delivery)
            racing_submit = executor.submit(
                submit, delivery_db, task, conversation, "EU", uuid4(), "second",
            )
            _wait_for_blocked_backend(gate, delivery_pid, racing_submit)

            before_commit = history(delivery_db, conversation)
            assert before_commit == before_delivery
            assert queued_jobs() == [answer_job(first_turn)]
        finally:
            gate.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        first_result = delivery.result(timeout=10)
        second = racing_submit.result(timeout=10)

    assert first_result.status is AgentRunStatus.HANDOFF
    assert first_result.question_receipt["call_id"] == "question-1"
    assert calls == ["ask"]
    assert second["status"] == "queued" and second["id"] != first_turn
    assert second["user_message_id"] != first["user_message_id"]
    after_commit = history(delivery_db, conversation)
    active = after_commit["active_investigation"]
    assert active["status"] == "running" and active["waiting_question"] is None
    assert [(turn["id"], turn["status"], turn["investigation_id"]) for turn in after_commit["turns"]] == [
        (first_turn, "handed_off", active["id"]), (second["id"], "queued", None),
    ]
    assert [(message["role"], message["content"]) for message in after_commit["messages"]] == [
        ("user", "API errors after release"), ("assistant", "Which region?"), ("user", "EU"),
    ]
    assert after_commit["messages"][-1]["id"] == second["user_message_id"]
    assert after_commit["supplements"] == []
    assert queued_jobs() == [answer_job(first_turn), answer_job(second["id"])]
    assert [turn["id"] for turn in investigation_view(delivery_db, active["id"])["turns"]] == [first_turn]

    async def answer(messages, tools):
        calls.append("answer")
        envelope = next(json.loads(message["content"]) for message in messages
                        if message["role"] == "user" and message["content"].startswith('{"type":"faultlens_request_context"'))
        item = next(item for item in envelope["items"] if item["kind"] == "running_investigation")
        assert item["data"]["investigation_id"] == str(active["id"])
        assert [record["evidence_id"] for record in item["data"]["evidence"]] == [str(evidence)]
        assert [m["content"] for m in messages[-2:]] == ["Which region?", "EU"]
        assert not any(m["role"] == "tool" for m in messages)
        assert [tool["function"]["name"] for tool in tools] == ["ask_user"]
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Got it."}}]}

    second_result = run(second["id"], answer)
    assert second_result.status is AgentRunStatus.NONE
    assert second_result.model_turn == first_result.model_turn == 1
    assert calls == ["ask", "answer"]
    assert history(delivery_db, conversation)["supplements"] == []
    view = investigation_view(delivery_db, active["id"])
    assert view["status"] == "running"
    assert [(turn["id"], turn["assistant_content"]) for turn in view["turns"]] == [(first_turn, "Which region?")]

    third = submit(delivery_db, task, conversation, "Please clarify further", uuid4(), "third")

    async def question_reply(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None, "tool_calls": [{
                "id": "question-2", "type": "function", "function": {
                    "name": "ask_user", "arguments": json.dumps({
                        "question": "Do not deliver this question", "missing_information_significance": "scope",
                    }),
                },
            }],
        }}]}

    async def cancel_before_question(messages, tools):
        assert cancel(delivery_db, active["id"])["status"] == "cancelled"
        return await question_reply(messages, tools)

    run(third["id"], cancel_before_question)
    after_cancel = history(delivery_db, conversation)
    assert after_cancel["active_investigation"]["id"] == active["id"]
    assert after_cancel["active_investigation"]["status"] == "cancelled"
    assert after_cancel["turns"][-1]["status"] == "cancelled"
    assert "Do not deliver this question" not in json.dumps(after_cancel, default=str)
    assert [turn["id"] for turn in investigation_view(delivery_db, active["id"])["turns"]] == [first_turn]
    fourth = submit(delivery_db, task, conversation, "New request", uuid4(), "fourth")
    assert fourth["status"] == "queued"

    async def new_request(messages, tools):
        envelope = next(json.loads(m["content"]) for m in messages if m["role"] == "user")
        assert all(item["kind"] != "running_investigation" for item in envelope["items"])
        return await question_reply(messages, tools)

    assert run(fourth["id"], new_request).status is AgentRunStatus.HANDOFF
    new_active = history(delivery_db, conversation)["active_investigation"]
    assert new_active["status"] == "running" and new_active["id"] != active["id"]
    assert [turn["id"] for turn in investigation_view(delivery_db, new_active["id"])["turns"]] == [fourth["id"]]


def test_turn_with_no_selection_never_adopts_an_investigation_opened_after_snapshot(delivery_db) -> None:
    conversation, source, writer = _seed_turn(delivery_db)
    deliver_turn(delivery_db, conversation, writer, [], AgentRunResult(AgentRunStatus.NONE, report="Prior answer"))
    _, _, stale = _seed_turn(delivery_db, conversation, content="In-flight original request")
    attempt, worker = uuid4(), uuid4()
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s", (attempt, worker, stale))
    store = PostgresConversationRepository(delivery_db, conversation, stale, attempt, worker)
    assert asyncio.run(store.load()).running_investigation is None

    # Model the intervening durable state at the persistence seam; do not
    # create a second active Turn to set up the race.
    late_candidate = uuid4()
    with delivery_db.connection() as conn:
        conn.execute(
            "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,status,model_context) "
            "VALUES (%s,%s,%s,%s,%s,'running','[]')", (late_candidate, conversation, source, writer, writer),
        )
        conn.execute(
            "INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) VALUES (%s,%s,%s,'handoff')",
            (late_candidate, writer, conversation),
        )
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (late_candidate, conversation))
    asyncio.run(store.deliver(
        [], AgentRunResult(AgentRunStatus.REPORT, report="Undeliverable report", model_turn=2),
        summary=None, sensitive_processed=False, selected_investigation_id=None,
    ))

    session = history(delivery_db, conversation)
    assert session["active_investigation"]["id"] == late_candidate
    assert session["turns"][-1]["status"] == "failed"
    assert session["turns"][-1]["error_code"] == "investigation_context_stale"
    assert "Undeliverable report" not in json.dumps(session, default=str)
    view = investigation_view(delivery_db, late_candidate)
    assert view["status"] == "running" and view["report"] is None
    assert [turn["id"] for turn in view["turns"]] == [writer]
