from __future__ import annotations

from uuid import uuid4

import pytest
from fastapi import HTTPException

from faultlens import conversations, investigations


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


def test_investigation_cancel_is_terminal_and_cancels_current_turn_separately():
    investigation_id, conversation_id = uuid4(), uuid4()
    conn = Connection([
        {"id": investigation_id, "status": "running", "conversation_id": conversation_id, "source_turn_id": uuid4()},
        {"id": investigation_id, "status": "cancelled"},
        None, None, None,
    ])
    result = investigations.cancel(Pool(conn), investigation_id)
    assert result == {"id": investigation_id, "status": "cancelled"}
    assert any("UPDATE turns SET status='cancelled'" in query for query, _ in conn.queries)
    assert any("UPDATE investigations SET status='cancelled'" in query for query, _ in conn.queries)


def test_cancelled_investigation_is_not_a_running_continuation_context():
    from faultlens.investigation_view import _running_investigation

    class Conn:
        def execute(self, query, params):
            assert "status='running'" in query
            return type("R", (), {"fetchone": lambda self: None})()

    assert _running_investigation(Conn(), uuid4()) is None
