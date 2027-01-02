"""Seed queued Investigations left by pre-cutover entry points."""
from __future__ import annotations

import asyncio
import hashlib
import json
from types import SimpleNamespace
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from procrastinate.jobs import Status

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.investigations import create_independent, handoff
from faultlens.queue import create_queue
from faultlens.safety import SensitivePolicy

if TYPE_CHECKING:
    from test_conversation_http import Harness


LEGACY_CALL_ID = "legacy-handoff-fixture"


def seed_legacy_independent_job(
    app: Harness, question: str, *, submission_id: str | None = None, reference_ids: list[str] | None = None,
) -> str:
    """Recreate a pre-cutover independent submission using the real transaction, not HTTP."""
    settings = Settings.load(app.env)
    refs = [UUID(item) for item in reference_ids or []]
    original = (question + "\0" + ",".join(sorted(str(item) for item in refs))).encode("utf-8")
    fingerprint = hashlib.sha256(original).hexdigest()
    safe_question, _ = SensitivePolicy(settings).process(question)
    _, _, task = create_queue(settings)
    with create_pool(settings) as pool:
        receipt = create_independent(pool, task, UUID(submission_id) if submission_id else uuid4(),
                                     fingerprint, safe_question, refs)
    assert receipt["status"] == "queued"
    return str(receipt["id"])


def seed_legacy_queued_handoff(app: Harness, conversation: str, question: str, *, scope: str) -> str:
    """Record the predecessor's durable handoff before starting the real Worker."""
    accepted = app.send(conversation, question)
    assert accepted.status_code == 202, accepted.text
    source = accepted.json()
    turn_id = UUID(source["id"])
    run_id, attempt_id = uuid4(), uuid4()
    settings = SimpleNamespace(dsn=app.env["FAULTLENS_DATABASE_DSN"])
    queue, _, investigation_task = create_queue(settings)

    with create_pool(settings) as pool:
        # Seed ownership only. The original handoff transaction writes the links,
        # the active pointer, the protocol receipt and the real Investigation job.
        with pool.connection() as conn:
            conn.execute("INSERT INTO worker_runs(id,child_started) VALUES (%s,true)", (run_id,))
            turn = conn.execute(
                "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s "
                "WHERE id=%s AND status='queued' RETURNING job_id",
                (attempt_id, run_id, turn_id),
            ).fetchone()
            assert turn is not None
        context = [
            {"id": source["user_message_id"], "role": "user", "content": question},
            {"role": "assistant", "content": None, "tool_calls": [{
                "id": LEGACY_CALL_ID, "type": "function", "function": {
                    "name": "create_investigation", "arguments": json.dumps({"question": question, "scope": scope}),
                },
            }]},
        ]
        receipt = handoff(
            pool, investigation_task, UUID(conversation), turn_id, attempt_id, run_id,
            LEGACY_CALL_ID, question, scope, context, False,
        )

        async def finish_source_job() -> None:
            async with queue.open_async():
                await queue.job_manager.finish_job_by_id_async(turn["job_id"], Status.SUCCEEDED, delete_job=False)

        asyncio.run(finish_source_job(), loop_factory=asyncio.SelectorEventLoop)
        with pool.connection() as conn:
            conn.execute(
                "UPDATE worker_runs SET exited_at=clock_timestamp(),exit_code=0,reconciled_at=clock_timestamp() WHERE id=%s",
                (run_id,),
            )
    assert receipt["status"] == "queued"
    identifier = str(receipt["investigation_id"])
    history = app.history(conversation, "handed_off")
    assert history["turns"][0]["investigation_id"] == identifier
    assert history["active_investigation"]["id"] == identifier
    detail = app.client.get(f"/api/investigations/{identifier}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["status"] == "queued"
    assert not app.calls
    return identifier
