from __future__ import annotations

from uuid import uuid4

import asyncio
from contextlib import contextmanager
from threading import Event

import pytest
from fastapi import HTTPException

from faultlens import conversations, investigations
from faultlens.harness.cancellation import call_until_stopped
from faultlens.model import ModelFailure


class Result:
    def __init__(self, row=None):
        self.row = row
        self.rowcount = 1

    def fetchone(self):
        return self.row


class Connection:
    def __init__(self, rows):
        self.rows = iter(rows)
        self.queries: list[tuple[str, object]] = []

    def execute(self, query, params=None):
        self.queries.append((query, params))
        try:
            return Result(next(self.rows))
        except StopIteration:
            return Result(None)

    def transaction(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class Pool:
    def __init__(self, conn):
        self.conn = conn

    def connection(self):
        return self.conn


class _Gate:
    def __init__(self, started: Event, release: Event, cancel: Event):
        self.started, self.release, self.cancel = started, release, cancel

    @contextmanager
    def admit_model(self):
        yield True

    @contextmanager
    def watch(self):
        yield "cancelling" if self.cancel.is_set() else "running"


def test_cancellation_joins_admitted_sync_observation_before_settling():
    asyncio.run(_test_cancellation_joins_admitted_sync_observation_before_settling())


async def _test_cancellation_joins_admitted_sync_observation_before_settling():
    started, release, cancel_event = Event(), Event(), Event()
    settled = []

    async def observation():
        started.set()
        await asyncio.to_thread(release.wait, 5)
        return "late-audit-payload"

    async def cancel():
        assert started.wait(2)
        release.set()

    task = asyncio.create_task(call_until_stopped(
        _Gate(started, release, cancel_event), observation, lambda: settled.append(True), join_on_cancel=True,
    ))
    await asyncio.sleep(0.06)
    cancel_event.set()
    with pytest.raises(ModelFailure, match="context_cancelled"):
        await task
    assert settled == [True]



def test_cancel_turn_without_active_turn_is_not_an_investigation_operation():
    conversation_id, turn_id = uuid4(), uuid4()
    conn = Connection([{ "id": conversation_id }, None])
    with pytest.raises(HTTPException) as error:
        conversations.cancel_turn(Pool(conn), conversation_id, turn_id)
    assert error.value.status_code == 404


def test_cancel_turn_conditionally_marks_only_the_requested_running_turn():
    conversation_id, turn_id, investigation_id = uuid4(), uuid4(), uuid4()
    conn = Connection([
        {"id": conversation_id},
        {"id": turn_id, "status": "running", "investigation_id": investigation_id, "attempt_id": uuid4(), "worker_run_id": uuid4()},
        {"id": turn_id, "status": "cancelling", "investigation_id": investigation_id, "attempt_id": uuid4(), "worker_run_id": uuid4()},
    ])
    result = conversations.cancel_turn(Pool(conn), conversation_id, turn_id)
    assert result["status"] == "cancelling"
    assert "investigations" not in conn.queries[-1][0].lower()
    assert "status='running'" in conn.queries[-1][0]


def test_investigation_cancel_of_missing_id_is_not_a_turn_operation():
    with pytest.raises(HTTPException) as error:
        investigations.cancel(Pool(Connection([None])), uuid4())
    assert error.value.status_code == 404
