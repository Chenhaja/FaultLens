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


def test_history_supplement_availability_and_receipt_sse(delivery_db, monkeypatch):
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
    first_request, second_request = asyncio.Event(), asyncio.Event()
    release_first, release_second = asyncio.Event(), asyncio.Event()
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

                send("Checkout slowed after our deployment.")
                await first_request.wait()
                opened = history()
                assert opened["can_submit_supplement"] is True
                assert opened["active_investigation"] == selected["active_investigation"]
                assert opened["supplements"] == []

                receipt = send("The rollback finished at 22:03.")
                assert receipt["status"] == "pending_supplement"
                pending = history()
                assert pending["can_submit_supplement"] is False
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
                replies.append(_reply("The rollback timing is user-provided; the cause remains unverified."))
                release_second.set()
                final = await delivered()
                assert final["can_submit_supplement"] is False
                assert final["supplements"][0]["status"] == "included"
                changes = await _replay_changes(client, path, frozen["cursor"])
                settled = [change for _, change in changes if change["kind"] == "supplement.updated"]
                assert [change["entity_id"] for change in settled] == [receipt["user_message_id"]]
                assert changes[-1][0] == final["cursor"]
                assert len(calls) == 3 and not replies
            finally:
                consumer.cancel()
                with suppress(asyncio.CancelledError):
                    await consumer

        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(asyncio.wait_for(exercise(), timeout=20))
