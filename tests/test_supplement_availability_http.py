"""Trace canonical Supplement availability through ordinary History and SSE."""
from __future__ import annotations

import asyncio
from base64 import b64encode
from contextlib import suppress
import json
import os
from uuid import uuid4

from fastapi.testclient import TestClient
import httpx
from procrastinate import App
import pytest

from faultlens import worker
from faultlens.api import create_app
from faultlens.config import Settings
from faultlens.tokens import load_tokenizer
from test_conversation_http import stream_reply
from test_investigation_delivery_postgres import ROOT, delivery_db, isolated_delivery_settings  # noqa: F401
from test_turn_supplements import _reply, _tools


async def _replay_changes(client, path, cursor, *, last_event_id=None):
    """Read one public SSE polling batch and disconnect at its keepalive."""
    auth = b64encode(b"test-user:test-password")
    headers = [(b"authorization", b"Basic " + auth)]
    if last_event_id is not None:
        headers.append((b"last-event-id", last_event_id.encode()))
    disconnected = asyncio.Event()
    changes = []

    async def receive():
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(frame):
        if frame["type"] == "http.response.start":
            assert frame["status"] == 200
            return
        body = frame.get("body", b"").decode()
        if body.startswith("event: change\n"):
            _, identity, data, *_ = body.splitlines()
            changes.append((identity.removeprefix("id: "), json.loads(data.removeprefix("data: "))))
        if body == ": keepalive\n\n":
            disconnected.set()

    await asyncio.wait_for(client.app({
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "method": "GET",
        "path": path, "raw_path": path.encode(), "query_string": f"cursor={cursor}".encode(),
        "root_path": "", "scheme": "http", "headers": headers, "state": dict(client.app_state),
    }, receive, send), timeout=3)
    return changes


@pytest.mark.parametrize("outcome", ["empty-window", "receipt", "receipt-reopen"])
def test_history_supplement_availability_and_sse(delivery_db, monkeypatch, outcome):
    origin = "http://testserver"
    settings = Settings(
        dsn=delivery_db.conninfo, auth_user="test-user", auth_password="test-password",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="stub-only",
        thinking="disabled", allow_egress=True, origins=(origin,), model_timeout=5,
        max_input=2048, max_context=32768, max_response=8192, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=8320, token_reserve=32,
        token_counter=load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41"))),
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
    first_request, second_request, third_request = asyncio.Event(), asyncio.Event(), asyncio.Event()
    release_first, release_second, release_third = asyncio.Event(), asyncio.Event(), asyncio.Event()
    replies = [_tools(("ask-release-time", "ask_user", {
        "question": "When was the deployment?",
        "missing_information_significance": "The deployment sets the observation window.",
    }))]
    calls = []

    async def model_stub(request):
        assert str(request.url) == settings.model_url
        calls.append(json.loads(request.content))
        if len(calls) == 2:
            first_request.set()
            await release_first.wait()
        elif len(calls) == 3:
            second_request.set()
            await release_second.wait()
        elif len(calls) == 4:
            third_request.set()
            await release_third.wait()
        assert replies, "Unexpected outbound model request"
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(stream_reply(replies.pop(0))))

    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: real_client(
        transport=httpx.MockTransport(model_stub), **kwargs,
    ))

    with TestClient(create_app(), base_url=origin, headers={"Origin": origin}) as client:
        client.auth = (settings.auth_user, settings.auth_password)
        created = client.post("/api/conversations")
        assert created.status_code == 201
        url = f"/api/conversations/{created.json()['id']}"
        path = f"{url}/events"

        def history():
            response = client.get(url)
            assert response.status_code == 200, response.text
            return response.json()

        def send(text):
            response = client.post(f"{url}/messages", json={"content": text, "submission_id": str(uuid4())})
            assert response.status_code == 202, response.text
            return response.json()

        async def delivered():
            while (current := history())["turns"][-1]["status"] in {"queued", "running", "cancelling"}:
                await asyncio.sleep(0.05)
            return current

        async def exercise():
            consumer = asyncio.create_task(worker.run())
            try:
                assert history()["can_submit_supplement"] is False
                initial = send("Investigate checkout latency.")
                selected = await delivered()
                assert selected["turns"][-1]["status"] == "handed_off"
                assert selected["active_investigation"]["status"] == "running"
                assert selected["can_submit_supplement"] is False

                continuation = send("Checkout slowed after our deployment.")
                queued = history()
                assert queued["turns"][-1]["status"] == "queued"
                assert queued["can_submit_supplement"] is False
                await first_request.wait()
                opened = history()
                assert opened["can_submit_supplement"] is True
                assert opened["active_investigation"] == selected["active_investigation"]
                assert opened["supplements"] == []
                opened_changes = await _replay_changes(client, path, queued["cursor"])
                assert [change["kind"] for _, change in opened_changes] == ["turn.updated", "supplement.availability"]
                opened_cursor, opened_change = opened_changes[-1]
                assert opened_cursor == opened["cursor"]
                assert opened_change == {"kind": "supplement.availability", "reload": True,
                                         "entity_id": continuation["id"], "version": int(opened_cursor.rsplit(".", 1)[-1]),
                                         "change_id": opened_change["change_id"]}

                if outcome == "empty-window":
                    assert opened["supplement_turn_id"] == continuation["id"]
                    stale_input = {"content": "The rollback finished at 22:03.", "submission_id": str(uuid4()),
                                   "supplement_turn_id": opened["supplement_turn_id"]}
                    replies.append(_tools(("follow-up-question", "ask_user", {
                        "question": "Was the rollback completed?",
                        "missing_information_significance": "A completed rollback bounds the follow-up.",
                    })))
                    release_first.set()
                    closed = await delivered()
                    assert closed["can_submit_supplement"] is False
                    assert closed["supplements"] == []
                    changes = await _replay_changes(client, path, "invalid", last_event_id=opened_cursor)
                    assert changes[0][1]["kind"] == "supplement.availability"
                    assert changes[0][1]["entity_id"] == continuation["id"]
                    assert changes[0][1]["reload"] is True
                    assert sum(change["kind"] == "supplement.availability" for _, change in changes) == 1
                    assert changes[-1][0] == closed["cursor"]
                    rejected = client.post(f"{url}/messages", json=stale_input)
                    assert rejected.status_code == 409, rejected.text
                    assert history() == closed

                    replies.append(_tools(("another-question", "ask_user", {
                        "question": "Has traffic returned to normal?",
                        "missing_information_significance": "This establishes whether the symptoms persist.",
                    })))
                    follow_up = send("Traffic is stable again.")
                    await second_request.wait()
                    other_window = history()
                    assert other_window["supplement_turn_id"] == follow_up["id"]
                    rejected = client.post(f"{url}/messages", json=stale_input)
                    assert rejected.status_code == 409, rejected.text
                    assert history() == other_window
                    release_second.set()
                    await delivered()
                    assert len(calls) == 3 and not replies
                    return

                content = "The rollback finished at 22:03."
                if outcome == "receipt":
                    # Old clients can still submit an unassociated ordinary POST.
                    receipt = send(content)
                else:
                    original = {"content": content, "submission_id": str(uuid4()),
                                "supplement_turn_id": opened["supplement_turn_id"]}
                    accepted = client.post(f"{url}/messages", json=original)
                    assert accepted.status_code == 202, accepted.text
                    receipt = accepted.json()
                    assert receipt["turn_id"] == continuation["id"]
                assert receipt["status"] == "pending_supplement"
                pending = history()
                assert pending["can_submit_supplement"] is False
                assert pending["supplement_turn_id"] is None
                if outcome == "receipt-reopen":
                    replay = client.post(f"{url}/messages", json=original)
                    assert (replay.status_code, replay.json()) == (202, receipt)
                    for changed in ({"supplement_turn_id": initial["id"]}, {"supplement_turn_id": None},
                                    {"content": "The rollback finished at 22:04."}):
                        conflict = client.post(f"{url}/messages", json=original | changed)
                        assert conflict.status_code == 409, conflict.text
                    competing = client.post(f"{url}/messages", json=original | {"submission_id": str(uuid4())})
                    assert competing.status_code == 409, competing.text
                    assert history() == pending
                changes = await _replay_changes(client, path, opened["cursor"])
                assert [change["kind"] for _, change in changes] == ["message.created", "supplement.created"]
                assert changes[-1][0] == pending["cursor"]
                assert changes == await _replay_changes(client, path, opened["cursor"])
                assert changes[1:] == await _replay_changes(client, path, "invalid", last_event_id=changes[0][0])
                assert changes[-1][1]["entity_id"] == receipt["user_message_id"]
                assert all(change["reload"] is True for _, change in changes)

                replies.append(_tools(("read-anchor", "read_context_message", {
                    "message_id": initial["user_message_id"], "offset": 0,
                })))
                release_first.set()
                await second_request.wait()
                frozen = history()
                assert frozen["can_submit_supplement"] is False
                # Tool-batch bookkeeping may already publish a Turn change.
                # Freezing the already-visible pending receipt publishes no receipt update.
                assert frozen["supplements"] == pending["supplements"]
                assert all(not change["kind"].startswith("supplement.")
                           for _, change in await _replay_changes(client, path, pending["cursor"]))
                if outcome == "receipt-reopen":
                    replies.append(_tools(("read-anchor-again", "read_context_message", {
                        "message_id": initial["user_message_id"], "offset": 0,
                    })))
                    release_second.set()
                    await third_request.wait()
                    reopened = history()
                    assert reopened["can_submit_supplement"] is True
                    assert reopened["supplements"][0]["status"] == "included"
                    changes = await _replay_changes(client, path, frozen["cursor"])
                    assert [change["entity_id"] for _, change in changes
                            if change["kind"] == "supplement.updated"] == [receipt["user_message_id"]]
                    assert all(change["kind"] != "supplement.availability" for _, change in changes)
                    assert changes[-1][0] == reopened["cursor"]
                    replies.append(_reply("The rollback timing is user-provided; the cause remains unverified."))
                    release_third.set()
                    final = await delivered()
                    assert final["can_submit_supplement"] is False
                    assert final["supplements"] == reopened["supplements"]
                    replay = client.post(f"{url}/messages", json=original)
                    assert (replay.status_code, replay.json()) == (202, receipt)
                    assert history() == final
                    changes = await _replay_changes(client, path, reopened["cursor"])
                    assert changes[0][1]["kind"] == "supplement.availability"
                    assert sum(change["kind"] == "supplement.availability" for _, change in changes) == 1
                    assert len(calls) == 4 and not replies
                    return

                replies.append(_reply("The rollback timing is user-provided; the cause remains unverified."))
                release_second.set()
                final = await delivered()
                assert final["can_submit_supplement"] is False
                assert final["supplements"][0]["status"] == "included"
                changes = await _replay_changes(client, path, frozen["cursor"])
                settled = [change for _, change in changes if change["kind"] == "supplement.updated"]
                assert [change["entity_id"] for change in settled] == [receipt["user_message_id"]]
                assert all(change["kind"] != "supplement.availability" for _, change in changes)
                assert changes[-1][0] == final["cursor"]
                assert len(calls) == 3 and not replies
            finally:
                consumer.cancel()
                with suppress(asyncio.CancelledError):
                    await consumer

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(exercise(), timeout=20))
