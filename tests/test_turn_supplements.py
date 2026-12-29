"""Canonical Investigation supplements through HTTP and the in-process claimed Worker."""
from __future__ import annotations

import asyncio
from base64 import b64encode
from contextlib import suppress
import json
import os
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient
import httpx
from procrastinate import App
from procrastinate.jobs import Status
import psycopg
import pytest

from faultlens import bootstrap, supervisor, worker
from faultlens.api import create_app
from faultlens.config import Settings
from faultlens.queue import create_queue
from faultlens.tokens import load_tokenizer
from test_conversation_http import stream_reply
from test_investigation_delivery_postgres import ROOT, delivery_db, isolated_delivery_settings


def _reply(content):
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}


def _tools(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
        {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
        for call_id, name, arguments in calls
    ]}}]}


@pytest.mark.parametrize("outcome", [
    "report", "early_answer", "early_question", "cancel_turn", "cancel_investigation", "invalid_response",
    "tools_then_report", "included_before_cancel", "during_batch", "batch_failed", "batch_cancelled",
    "late_first_supplement", "late_early_answer", "late_early_question", "rejected_question",
    "penultimate_question", "penultimate_rejected_question",
    "successive_supplements", "successive_then_unusable", "exit_before_freeze", "exit_after_inclusion",
])
def test_running_continuation_settles_supplement_at_the_normal_response_boundary(delivery_db, monkeypatch, outcome):
    origin = "http://testserver"
    secret = "fixture-private-region"
    exit_case = outcome.startswith("exit_")
    penultimate = outcome.startswith("penultimate_")
    final_round = 30  # The specified limit; do not replace the runtime limit in this case.
    thinking = "enabled" if outcome in {"tools_then_report", "included_before_cancel"} else "disabled"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking=thinking, allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32,
        token_counter=load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41"))),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(secret,),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )
    monkeypatch.setattr(Settings, "load", lambda: settings)
    monkeypatch.delenv("FAULTLENS_WORKER_RUN_ID", raising=False)
    real_worker_loop = App.run_worker_async
    claimed_jobs = []

    async def poll_queue(queue, **kwargs):
        if exit_case:
            # Use the native queue API in-process, leaving the claimed job
            # doing across the simulated exit. No native Worker process.
            queue_worker = await queue.job_manager.register_worker()
            while True:
                job = await queue.job_manager.fetch_job(["conversations"], queue_worker)
                if job is None:
                    await asyncio.sleep(0.025)
                    continue
                claimed_jobs.append(job.id)
                await queue.tasks[job.task_name].func(SimpleNamespace(job=job), **job.task_kwargs)
                await queue.job_manager.finish_job(job, Status.SUCCEEDED, delete_job=False)
        else:
            await real_worker_loop(queue, **(kwargs | {"install_signal_handlers": False, "listen_notify": False,
                                                      "fetch_job_polling_interval": 0.05, "shutdown_graceful_timeout": 3}))

    monkeypatch.setattr(App, "run_worker_async", poll_queue)
    first_request, after_batch = asyncio.Event(), asyncio.Event()
    return_batch, return_response = asyncio.Event(), asyncio.Event()
    next_request, return_report = asyncio.Event(), asyncio.Event()
    requests, replies = [], []
    successive = outcome.startswith("successive_")
    rejected_question = outcome.endswith("rejected_question")
    late_first = outcome.startswith("late_")
    blocked_batch = exit_case or successive or late_first or outcome in {"during_batch", "batch_failed", "batch_cancelled"}
    tool_release = [Event() for _ in range(4 if successive else 2)] if blocked_batch else []
    tool_started = [Event() for _ in tool_release]
    if blocked_batch:
        def read_context_stub(_pool, _conversation_id, _message_id, offset):
            tool_started[offset].set()
            if not tool_release[offset].wait(timeout=10):
                raise TimeoutError("Read-only tool stub was not released")
            if offset == 1 and outcome == "batch_failed":
                raise RuntimeError("Fixture read failed")
            return {"status": "available", "content": f"Read-only result {offset}"}

        # Replace only the read-only domain adapter, not Tool Pipeline or Harness.
        monkeypatch.setattr(bootstrap, "read_context_message", read_context_stub)
    elif penultimate:
        # Advance the real loop with one small, I/O-free read per round.
        monkeypatch.setattr(bootstrap, "read_context_message", lambda *_: {"status": "available", "content": "Fixture read"})

    supplement = "  补充：22:03 回滚后仍有超时。\nKeep the original line breaks.  "
    report = f"Checkout report: Rollback timing is user-provided; {secret} is unverified."
    provider_reasoning = "Internal fixture reasoning should not enter an inclusion receipt."
    provider_metadata = "Unrecognized fixture metadata should not enter an inclusion receipt."

    def provider_reply(response, *, stub_call_extras=False):
        response["choices"][0]["message"]["reasoning_content"] = provider_reasoning
        response["extra_transport"] = provider_metadata
        if stub_call_extras:
            call, = response["choices"][0]["message"]["tool_calls"]
            call["extra_call"] = provider_metadata
            call["function"]["extra_function"] = provider_metadata
        return response

    async def model_stub(request):
        assert str(request.url) == settings.model_url, "Unexpected outbound request"
        requests.append(json.loads(request.content))
        # requests[0] belongs to the setup Turn, so the continuation's
        # model round equals its index in requests.
        if len(requests) == (final_round if penultimate else 2):
            first_request.set()
            await return_batch.wait()
        if len(requests) == (final_round + 1 if penultimate else 3):
            after_batch.set()
            await return_response.wait()
        if not penultimate and len(requests) == 4:
            next_request.set()
            await return_report.wait()
        assert replies, "Unexpected model request"
        reply = replies.pop(0)
        if thinking == "enabled" and reply["choices"][0]["finish_reason"] == "tool_calls":
            reply["choices"][0]["message"].setdefault("reasoning_content", "Fixture tool reasoning")
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(stream_reply(reply)))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(
        transport=httpx.MockTransport(model_stub), **kwargs,
    ))

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201, created.text
        url = f"/api/conversations/{created.json()['id']}"

        def send(content, submission_id=None, *, supplement_turn_id=None):
            body = {"content": content, "submission_id": submission_id or str(uuid4())}
            if supplement_turn_id is not None:
                body["supplement_turn_id"] = supplement_turn_id
            return client.post(f"{url}/messages", json=body)

        def no_private_receipt(payload):
            encoded = json.dumps(payload)
            for private in ("fingerprint", "inclusion_response", "reasoning_content", provider_reasoning, provider_metadata):
                assert private not in encoded

        def history():
            response = client.get(url)
            assert response.status_code == 200, response.text
            data = response.json()
            no_private_receipt(data)
            return data

        async def first_supplement_change(position, kind):
            # Invoke the public streaming route as ASGI and disconnect on the
            # requested frame, rather than buffer the infinite stream in TestClient.
            auth = b64encode(f"{settings.auth_user}:{settings.auth_password}".encode())
            path = f"{url}/events"
            disconnected = asyncio.Event()
            change = {}

            async def receive():
                await disconnected.wait()
                return {"type": "http.disconnect"}

            async def send_frame(frame):
                if frame["type"] == "http.response.start":
                    assert frame["status"] == 200
                    return
                for line in frame.get("body", b"").decode().splitlines():
                    if line.startswith("data: "):
                        data = json.loads(line[6:])
                        no_private_receipt(data)
                        if data.get("kind") == kind:
                            change.update(data)
                            disconnected.set()

            await asyncio.wait_for(client.app({
                "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "method": "GET",
                "path": path, "raw_path": path.encode(), "query_string": f"cursor={position}".encode(),
                "root_path": "", "scheme": "http", "headers": [(b"authorization", b"Basic " + auth)],
                "state": dict(client.app_state),
            }, receive, send_frame), timeout=3)
            return change

        def assert_durable_receipt(receipt, finish, assistant):
            # Persistence-only audit: no public surface returns this body.
            # The behavior is established through the Worker/API seam.
            with psycopg.connect(delivery_db.conninfo) as conn:
                durable, = conn.execute(
                    "SELECT inclusion_response FROM investigation_supplements WHERE user_message_id=%s",
                    (receipt["user_message_id"],),
                ).fetchone()
            assert durable == {"choices": [{"finish_reason": finish, "message": assistant}]}

        async def delivered():
            while True:
                current = history()
                if current["turns"][-1]["status"] not in {"queued", "running", "cancelling"}:
                    return current
                await asyncio.sleep(0.05)

        async def exercise():
            consumer = asyncio.create_task(worker.run())
            try:
                question = "When did checkout begin timing out?"
                replies.append(_tools(("clarify", "ask_user", {"question": question, "missing_information_significance": "Scope"})))
                first = send("Investigate checkout latency")
                assert first.status_code == 202 and first.json()["status"] == "queued", first.text
                initial = await delivered()
                investigation = initial["active_investigation"]
                assert initial["turns"][0]["status"] == "handed_off"
                assert investigation["status"] == "running"

                if penultimate:
                    replies.extend(_tools((f"read-{round_number}", "read_context_message", {
                        "message_id": first.json()["user_message_id"], "offset": 0,
                    })) for round_number in range(1, final_round - 1))
                continuation = send("It began after the checkout deployment; read the prior messages.")
                assert continuation.status_code == 202 and continuation.json()["status"] == "queued", continuation.text
                turn = continuation.json()
                assert turn["id"] != first.json()["id"]
                await first_request.wait()
                before = history()
                assert before["turns"][-1]["status"] == "running" and before["supplements"] == []
                boundary_request = requests[-1]
                assert not any(message.get("content") == supplement for message in boundary_request["messages"])
                if penultimate:
                    assert len(requests) == final_round and not replies
                    assert boundary_request["tools"]
                    assert boundary_request["messages"][-1]["tool_call_id"] == f"read-{final_round - 2}"

                if blocked_batch:
                    replies.append(_tools(
                        ("first-read", "read_context_message", {"message_id": first.json()["user_message_id"], "offset": 0}),
                        ("second-read", "read_context_message", {"message_id": first.json()["user_message_id"], "offset": 1}),
                    ))
                    return_batch.set()
                    assert await asyncio.to_thread(tool_started[0].wait, 5)
                    assert len(requests) == 2

                if rejected_question:
                    assert before["can_submit_supplement"] is True
                    replies.append(_tools(("rejected-question", "ask_user", {
                        "question": " ", "missing_information_significance": "Rejected proposal payload",
                    })))
                    return_batch.set()
                    await after_batch.wait()
                    wire = requests[-1]
                    opened = history()
                    assert opened["turns"][-1]["status"] == "running"
                    assert opened["active_investigation"] == investigation
                    assert opened["messages"] == before["messages"] and opened["supplements"] == []
                    if penultimate:
                        assert wire["tools"] == []
                        assert opened["can_submit_supplement"] is False and opened["supplement_turn_id"] is None
                        assert send(supplement, supplement_turn_id=turn["id"]).status_code == 409
                        replies.append(_reply(report))
                        return_response.set()
                        final = await delivered()
                        assert final["turns"][-1]["result_type"] == "report"
                        assert final["supplements"] == []
                        assert len(requests) == final_round + 1 and not replies
                        return
                    assert wire["tools"] == boundary_request["tools"] and wire["tools"]
                    rejection = wire["messages"][-1]
                    assert (rejection["role"], rejection["tool_call_id"], json.loads(rejection["content"])) == (
                        "tool", "rejected-question", {"status": "failed", "error_code": "invalid_arguments"},
                    )
                    assert opened["can_submit_supplement"] is True
                    assert opened["supplement_turn_id"] == turn["id"]
                elif late_first:
                    for release in tool_release:
                        release.set()
                    await after_batch.wait()
                    assert history()["supplements"] == []
                if late_first or rejected_question:
                    assert not any(message.get("content") == supplement for message in requests[2]["messages"])

                check_receipt_order = outcome == "successive_supplements"
                submission = "00000000-0000-4000-8000-000000000002" if check_receipt_order else str(uuid4())
                binding = {"supplement_turn_id": turn["id"]} if rejected_question else {}
                accepted = send(supplement, submission, **binding)
                assert accepted.status_code == 202, accepted.text
                receipt = accepted.json()
                no_private_receipt(receipt)
                assert receipt == {"status": "pending_supplement", "user_message_id": receipt["user_message_id"],
                                   "investigation_id": investigation["id"], "turn_id": turn["id"]}
                assert send(supplement, submission, **binding).json() == receipt
                assert send(supplement + "!", submission, **binding).status_code == 409
                assert send("A separate submission while this one is pending").status_code == 409
                pending = history()
                assert pending["cursor"] != before["cursor"]
                assert [item["id"] for item in pending["turns"]] == [first.json()["id"], turn["id"]]
                row, = pending["supplements"]
                assert (row["status"], row["turn_id"], row["user_message_id"], row["inclusion_model_round"]) == (
                    "pending_supplement", turn["id"], receipt["user_message_id"], None,
                )
                assert [(item["role"], item["content"]) for item in pending["messages"][-1:]] == [("user", supplement)]

                if exit_case:
                    # Without a supported recovery frontier, exit fails rather
                    # than replaying the in-progress canonical continuation.
                    if outcome == "exit_after_inclusion":
                        for release in tool_release:
                            release.set()
                        await after_batch.wait()
                        replies.append(_tools(("after-inclusion", "read_context_message", {
                            "message_id": first.json()["user_message_id"], "offset": 0,
                        })))
                        return_response.set()
                        await next_request.wait()
                        assert history()["supplements"][0]["status"] == "included"
                        late_receipt = send("Included first, but this one never reached another request.")
                        assert late_receipt.status_code == 202, late_receipt.text
                    # Stop the in-process job without a business terminal
                    # write. The only simulated fact is confirmed process exit.
                    consumer.cancel()
                    with suppress(asyncio.CancelledError):
                        await consumer
                    with delivery_db.connection() as conn:
                        owner = conn.execute("SELECT worker_run_id FROM turns WHERE id=%s", (turn["id"],)).fetchone()
                        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=74 WHERE id=%s", (owner["worker_run_id"],))
                    await supervisor.reconcile(settings, delivery_db, owner["worker_run_id"])
                    final = history()
                    assert final["turns"][-1]["error_code"] == "execution_interrupted"
                    assert final["turns"][-1]["assistant_message_id"] is None
                    assert final["active_investigation"] == investigation
                    unresolved = final["supplements"][-1]
                    assert (unresolved["status"], unresolved["status_reason"], unresolved["inclusion_model_round"]) == (
                        "not_included", "execution_interrupted", None,
                    )
                    if outcome == "exit_after_inclusion":
                        assert final["supplements"][0]["status"] == "included"
                        assert len(final["supplements"]) == 2
                        assert len(requests) == 4
                    else:
                        assert len(final["supplements"]) == 1 and len(requests) == 2
                    assert send(supplement, submission).json() == receipt
                    queue, _, _ = create_queue(settings)
                    async with queue.open_async():
                        assert not await queue.job_manager.list_jobs_async(queue="conversations", status="todo")
                        failed_job, = await queue.job_manager.list_jobs_async(queue="conversations", status="failed")
                    assert len(claimed_jobs) == 2 and failed_job.id == claimed_jobs[-1]
                    return

                if outcome in {"early_answer", "early_question", "late_early_answer", "late_early_question",
                               "rejected_question", "penultimate_question"}:
                    stale = "Stale: this response cannot reflect the newly accepted supplement."
                    stale_reply = _reply(stale) if outcome.endswith("answer") else _tools((
                        "stale-question", "ask_user", {"question": stale, "missing_information_significance": "Scope"},
                    ))
                    if penultimate:
                        stale_reply["choices"][0]["message"]["content"] = stale
                    replies.append(stale_reply)
                    (return_response if late_first or rejected_question else return_batch).set()
                    try:
                        await asyncio.wait_for((next_request if late_first or rejected_question else after_batch).wait(), timeout=3)
                    except TimeoutError:
                        pytest.fail(f"No next normal model request: {history()['turns'][-1]}")
                    wire, previous = requests[-1], requests[-2]
                    supplement_message = {"role": "user", "content": supplement}
                    if penultimate:
                        assert len(requests) == final_round + 1
                        assert wire["tools"] == []
                        closed = history()
                        assert closed["can_submit_supplement"] is False and closed["supplement_turn_id"] is None
                        assert any(message["role"] == "system"
                                   and "Write the final investigation report" in message["content"]
                                   for message in wire["messages"])
                        assert wire["messages"].count(supplement_message) == 1
                        assert wire["messages"][-1] == supplement_message
                        final_prompt = json.dumps(wire["messages"])
                        assert stale not in final_prompt and "stale-question" not in final_prompt
                    else:
                        assert wire["tools"] and wire["tools"] == previous["tools"]
                        if rejected_question:
                            # Keep the rejected call/result in protocol history,
                            # not the later stale terminal proposal or its payload.
                            assert wire["messages"].count(supplement_message) == 1
                            assert [item for item in wire["messages"] if item != supplement_message] == previous["messages"]
                            assert stale not in json.dumps(wire["messages"]) and "stale-question" not in json.dumps(wire["messages"])
                        else:
                            assert wire["messages"] == [*previous["messages"], supplement_message]
                    assert history()["supplements"] == pending["supplements"]
                    assert send("Still only one unresolved supplement").status_code == 409

                    if outcome.endswith("question") and not (penultimate or rejected_question):
                        fresh = "After the rollback, did every checkout region still time out?"
                        arguments = {"question": fresh, "missing_information_significance": "Scope after rollback"}
                        updated = _tools(("fresh-question", "ask_user", arguments))
                        finish = "tool_calls"
                        inclusion = {"role": "assistant", "content": None, "tool_calls": [
                            {"id": "fresh-question", "type": "function", "function": {
                                "name": "ask_user", "arguments": json.dumps(arguments),
                            }},
                        ]}
                    else:
                        fresh = report.replace(secret, "[REDACTED]")
                        updated = _reply(report)
                        finish = "stop"
                        inclusion = {"role": "assistant", "content": fresh}
                    replies.append(provider_reply(updated))
                    (return_report if late_first or rejected_question else return_response).set()
                    final = await delivered()
                    latest = final["turns"][-1]
                    assert len(final["turns"]) == 2 and latest["id"] == turn["id"]
                    assert latest["status"] == "succeeded" and latest["error_code"] is None
                    result_type = "handoff" if finish == "tool_calls" else "report" if blocked_batch or penultimate else None
                    assert latest.get("result_type") == result_type
                    assert final["active_investigation"] == {
                        **investigation, "status": "completed" if result_type == "report" else "running",
                    }
                    assert final["messages"][-1]["content"] == fresh
                    assert stale not in json.dumps(final)
                    if rejected_question:
                        assert final["can_submit_supplement"] is False
                        assert [m["content"] for m in final["messages"]].count(supplement) == 1
                        assert "Rejected proposal payload" not in json.dumps(final)
                    included, = final["supplements"]
                    included_round = final_round if penultimate else 3 if late_first or rejected_question else 2
                    assert (included["status"], included["inclusion_model_round"], included["status_reason"]) == (
                        "included", included_round, None,
                    )
                    assert_durable_receipt(receipt, finish, inclusion)
                    # Persistence-only audit: the stale proposal must not have entered tool WAL.
                    with delivery_db.connection() as conn:
                        questions = conn.execute(
                            "SELECT model_turn,call_id FROM investigation_tool_calls WHERE turn_id=%s AND tool_name='ask_user'",
                            (turn["id"],),
                        ).fetchall()
                    expected_questions = [{"model_turn": included_round, "call_id": "fresh-question"}] if finish == "tool_calls" else []
                    if rejected_question:
                        expected_questions = [{"model_turn": 1, "call_id": "rejected-question"}]
                    assert questions == expected_questions
                    assert len(requests) == included_round + 1 and not replies
                    assert send(supplement, submission, **binding).json() == receipt
                    return

                if late_first:
                    replies.append(_tools(("late-read", "read_context_message", {
                        "message_id": first.json()["user_message_id"], "offset": 0,
                    })))
                    return_response.set()
                    await next_request.wait()
                    assert requests[3]["messages"][-2]["tool_call_id"] == "late-read"
                    assert requests[3]["messages"][-1] == {"role": "user", "content": supplement}
                    assert history()["supplements"] == pending["supplements"]
                    replies.append(_reply(report))
                    return_report.set()
                    final = await delivered()
                    assert final["turns"][-1]["result_type"] == "report"
                    included, = final["supplements"]
                    assert (included["status"], included["inclusion_model_round"]) == ("included", 3)
                    assert len(requests) == 4 and not replies
                    return

                if blocked_batch:
                    tool_release[0].set()
                    assert await asyncio.to_thread(tool_started[1].wait, 5)
                    assert len(requests) == 2
                    assert history()["supplements"] == pending["supplements"]
                    if outcome == "batch_cancelled":
                        cancelled = client.post(f"{url}/turns/{turn['id']}/cancel")
                        assert cancelled.status_code == 202, cancelled.text
                        # Check settlement while the read is still blocked.
                        stopped = history()
                        assert stopped["turns"][-1]["status"] in {"cancelling", "cancelled"}
                        assert stopped["supplements"][0]["status"] == "not_included"
                    tool_release[1].set()
                    if outcome in {"batch_failed", "batch_cancelled"}:
                        final = await delivered()
                        status, reason = (("failed", "turn_execution_failed") if outcome == "batch_failed"
                                          else ("cancelled", "turn_cancelled"))
                        assert final["turns"][-1]["status"] == status
                        assert final["active_investigation"] == investigation
                        assert final["messages"] == pending["messages"]
                        non_included, = final["supplements"]
                        assert (non_included["status"], non_included["inclusion_model_round"], non_included["status_reason"]) == (
                            "not_included", None, reason,
                        )
                        assert send(supplement, submission).json() == receipt
                        assert len(requests) == 2 and not replies
                        return
                else:
                    replies.append(_tools(
                        ("first-read", "read_context_message", {"message_id": first.json()["user_message_id"], "offset": 0}),
                        ("second-read", "read_context_message", {"message_id": receipt["user_message_id"], "offset": 0}),
                    ))
                    return_batch.set()
                await after_batch.wait()
                wire = requests[2]["messages"]
                assert [message.get("tool_call_id") for message in wire[-3:-1]] == ["first-read", "second-read"]
                if outcome == "during_batch" or successive:
                    assert [json.loads(message["content"])["content"] for message in wire[-3:-1]] == [
                        "Read-only result 0", "Read-only result 1",
                    ]
                else:
                    assert json.loads(wire[-2]["content"])["status"] == "unavailable"
                assert wire[-1] == {"role": "user", "content": supplement}
                assert sum(message.get("content") == supplement for message in wire) == 1
                frozen = history()
                assert frozen["supplements"][0]["status"] == "pending_supplement"
                assert send("A late supplement in the second request").status_code == 409
                if successive:
                    later_batch = [
                        ("later-first", "read_context_message", {"message_id": first.json()["user_message_id"], "offset": 2}),
                        ("later-last", "read_context_message", {"message_id": first.json()["user_message_id"], "offset": 3}),
                    ]
                    replies.append(_tools(*later_batch))
                    return_response.set()
                    assert await asyncio.to_thread(tool_started[2].wait, 5)
                    first_included, = history()["supplements"]
                    assert (first_included["status"], first_included["inclusion_model_round"]) == ("included", 2)
                    later = "  Second supplement: only checkout-east was affected.  "
                    later_submission = "00000000-0000-4000-8000-000000000001" if check_receipt_order else str(uuid4())
                    accepted_later = send(later, later_submission)
                    assert accepted_later.status_code == 202, accepted_later.text
                    later_receipt = accepted_later.json()
                    assert later_receipt == {**receipt, "user_message_id": later_receipt["user_message_id"]}
                    assert later_receipt["user_message_id"] != receipt["user_message_id"]
                    assert send(supplement, submission).json() == receipt
                    assert send(later, later_submission).json() == later_receipt
                    assert send(later + "!", later_submission).status_code == 409
                    assert send("No third supplement while the second is pending").status_code == 409
                    if check_receipt_order:
                        # Give the later acceptance an earlier transaction time, then a tie.
                        # Its lower submission UUID would also put it first in the tied case.
                        accepted_order = [receipt["user_message_id"], later_receipt["user_message_id"]]
                        orders = {}
                        for timing, earlier_by in (("inverted", 1), ("equal", 0)):
                            with delivery_db.connection() as conn:
                                conn.execute(
                                    "UPDATE investigation_supplements later "
                                    "SET created_at=first.created_at - %s * interval '1 second' "
                                    "FROM investigation_supplements first "
                                    "WHERE first.user_message_id=%s AND later.user_message_id=%s",
                                    (earlier_by, *accepted_order),
                                )
                            orders[timing] = [row["user_message_id"] for row in history()["supplements"]]
                        assert orders == {"inverted": accepted_order, "equal": accepted_order}
                    admitted = history()
                    assert admitted["supplements"][0] == first_included
                    assert admitted["supplements"][1]["status"] == "pending_supplement"
                    assert admitted["messages"][-1]["content"] == later
                    assert len(admitted["turns"]) == 2
                    assert len(requests) == 3
                    tool_release[2].set()
                    assert await asyncio.to_thread(tool_started[3].wait, 5)
                    assert len(requests) == 3
                    tool_release[3].set()
                    await next_request.wait()
                    wire = requests[3]["messages"]
                    assert [message.get("tool_call_id") for message in wire[-3:-1]] == ["later-first", "later-last"]
                    assert wire[-1] == {"role": "user", "content": later}
                    assert [message["content"] for message in wire if message["role"] == "user"] == [
                        *[message["content"] for message in requests[2]["messages"] if message["role"] == "user"], later,
                    ]
                    assert history()["supplements"] == admitted["supplements"]
                    if outcome == "successive_then_unusable":
                        replies.append(_reply(""))
                        return_report.set()
                        failed = await delivered()
                        assert failed["turns"][-1]["status"] == "failed"
                        assert failed["turns"][-1]["error_code"] == "supplement_response_unusable"
                        assert failed["turns"][-1]["can_retry"] is False
                        retry_url = f"{url}/turns/{turn['id']}/retry"
                        assert client.post(retry_url, json={"submission_id": str(uuid4())}).status_code == 409
                        assert failed["messages"] == admitted["messages"]
                        assert failed["active_investigation"] == investigation
                        first_final, later_final = failed["supplements"]
                        assert first_final == first_included
                        assert (later_final["status"], later_final["status_reason"], later_final["inclusion_model_round"]) == (
                            "not_included", "supplement_response_unusable", None,
                        )
                        assert send(supplement, submission).json() == receipt
                        assert send(later, later_submission).json() == later_receipt
                        assert len(requests) == 4 and not replies

                        # A new ordinary Turn can see the included dialogue,
                        # never the unresolved or explicitly excluded input.
                        replies.append(_reply("A new ordinary answer."))
                        follow_up = send("Continue with what was actually processed.")
                        assert follow_up.status_code == 202 and follow_up.json()["status"] == "queued"
                        continued = await delivered()
                        assert len(continued["turns"]) == 3
                        user_dialogue = [message["content"] for message in requests[-1]["messages"] if message["role"] == "user"]
                        assert user_dialogue.count(supplement) == 1 and later not in user_dialogue
                        assert len(requests) == 5 and not replies
                        return
                    replies.append(provider_reply(_reply(report)))
                    return_report.set()
                    final = await delivered()
                    assert len(final["turns"]) == 2
                    assert final["turns"][-1]["id"] == turn["id"]
                    assert final["turns"][-1]["result_type"] == "report"
                    assert final["active_investigation"] == {**investigation, "status": "completed"}
                    first_final, later_final = final["supplements"]
                    assert first_final == first_included
                    assert (later_final["user_message_id"], later_final["status"], later_final["inclusion_model_round"]) == (
                        later_receipt["user_message_id"], "included", 3,
                    )
                    assert final["messages"][-1]["content"] == report.replace(secret, "[REDACTED]")
                    assert len(requests) == 4 and not replies
                    assert_durable_receipt(later_receipt, "stop", {
                        "role": "assistant", "content": report.replace(secret, "[REDACTED]"),
                    })
                    return

                if outcome in {"cancel_turn", "cancel_investigation"}:
                    cancel_path = (f"{url}/turns/{turn['id']}/cancel" if outcome == "cancel_turn" else
                                   f"/api/investigations/{investigation['id']}/cancel")
                    cancelled = client.post(cancel_path)
                    assert cancelled.status_code == 202, cancelled.text
                    # Cancellation acceptance (not just eventual Worker exit)
                    # durably resolves the in-flight supplement.
                    settled = history()
                    status = "running" if outcome == "cancel_turn" else "cancelled"
                    assert settled["active_investigation"] == {**investigation, "status": status}
                    non_included, = settled["supplements"]
                    assert (non_included["status"], non_included["inclusion_model_round"], non_included["status_reason"]) == (
                        "not_included", None, "turn_cancelled",
                    )
                    assert settled["cursor"] != frozen["cursor"]
                    final = await delivered()
                    assert final["turns"][-1]["status"] == "cancelled"
                    assert final["supplements"] == settled["supplements"]
                    assert send(supplement, submission).json() == receipt
                    return

                if outcome == "invalid_response":
                    replies.append(_reply(""))
                    return_response.set()
                    final = await delivered()
                    assert final["turns"][-1]["status"] == "failed"
                    assert final["active_investigation"] == investigation
                    non_included, = final["supplements"]
                    assert (non_included["status"], non_included["inclusion_model_round"], non_included["status_reason"]) == (
                        "not_included", None, "supplement_response_unusable",
                    )
                    assert len(requests) == 3 and not replies
                    return

                if outcome in {"tools_then_report", "included_before_cancel"}:
                    arguments = {"message_id": receipt["user_message_id"], "offset": 0}
                    replies.extend([
                        provider_reply(_tools(("read-included", "read_context_message", arguments)), stub_call_extras=True),
                        _reply(report),
                    ])
                    inclusion = {"role": "assistant", "content": None, "tool_calls": [{
                        "id": "read-included", "type": "function", "function": {
                            "name": "read_context_message", "arguments": json.dumps(arguments),
                        },
                    }]}
                    finish = "tool_calls"
                    return_response.set()
                    await next_request.wait()
                    interim = history()
                    assert interim["turns"][-1]["status"] == "running"
                    assert interim["messages"][-1]["content"] == supplement
                    assert interim["supplements"][0]["status"] == "included"
                    assert interim["cursor"] != frozen["cursor"]
                    assert sum(message.get("content") == supplement for message in requests[3]["messages"]) == 1
                    assert json.loads(requests[3]["messages"][-1]["content"])["content"] == supplement
                    created_change = await first_supplement_change(before["cursor"], "supplement.created")
                    settled_change = await first_supplement_change(frozen["cursor"], "supplement.updated")
                    for change in (created_change, settled_change):
                        assert change["entity_id"] == receipt["user_message_id"]
                        assert change["reload"] is True
                    assert created_change["version"] < settled_change["version"]
                    if outcome == "included_before_cancel":
                        assert client.post(f"{url}/turns/{turn['id']}/cancel").status_code == 202
                        final = await delivered()
                        assert final["turns"][-1]["status"] == "cancelled"
                        assert final["active_investigation"] == investigation
                        assert final["messages"][-1]["content"] == supplement
                        assert final["supplements"] == interim["supplements"]
                        assert send(supplement, submission).json() == receipt
                        assert_durable_receipt(receipt, finish, inclusion)
                        return
                    return_report.set()
                else:
                    replies.append(provider_reply(_reply(report)))
                    inclusion = {"role": "assistant", "content": report.replace(secret, "[REDACTED]")}
                    finish = "stop"
                    return_response.set()

                final = await delivered()
                assert len(requests) == (4 if outcome == "tools_then_report" else 3) and not replies
                assert final["cursor"] != frozen["cursor"]
                assert final["turns"][-1]["id"] == turn["id"]
                assert final["turns"][-1]["result_type"] == "report"
                assert final["active_investigation"]["status"] == "completed"
                assert final["active_investigation"]["id"] == investigation["id"]
                included, = final["supplements"]
                assert (included["status"], included["inclusion_model_round"], included["status_reason"]) == ("included", 2, None)
                assert final["messages"][-1]["content"] == report.replace(secret, "[REDACTED]")
                assert send(supplement, submission).json() == receipt
                assert_durable_receipt(receipt, finish, inclusion)
            finally:
                for release in tool_release:
                    release.set()
                consumer.cancel()
                with suppress(asyncio.CancelledError):
                    await consumer

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(exercise(), timeout=20))
