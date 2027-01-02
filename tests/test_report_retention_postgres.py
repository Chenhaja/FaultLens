"""Report availability and identity through the PostgreSQL read/cleanup seams."""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException
from psycopg.types.json import Jsonb

from faultlens.conversations import create_conversation, eligible_references, history, read_context_message, submit
from faultlens.investigation_view import canonical_investigation_detail, investigation_view
from faultlens.investigations import cleanup_reports, detail, read_context_original
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository, deliver_turn
from faultlens.queue import create_queue
from faultlens.react_loop import AgentRunResult, AgentRunStatus
from faultlens.realtime import read_batch

from test_investigation_delivery_postgres import _seed_turn, delivery_db, isolated_delivery_settings  # noqa: F401


def test_expired_canonical_report_keeps_its_identity_in_investigation_views(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db, content="Original question")
    body = "Old private report"
    investigation = deliver_turn(delivery_db, conversation, origin, [], AgentRunResult(AgentRunStatus.REPORT, report=body))
    report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]
    assert canonical_investigation_detail(delivery_db, investigation)["report"] == body

    with delivery_db.connection() as conn:
        conn.execute("UPDATE messages SET created_at=now()-interval '2 hours' WHERE id=%s", (report_id,))
    # Canonical retirement is not a physical deletion and is not in that count.
    assert cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=100_000) == 0

    for view in (canonical_investigation_detail, investigation_view):
        aged = view(delivery_db, investigation)
        assert aged["status"] == "completed"
        assert aged["report_id"] == report_id
        assert aged["report"] is None and aged["report_available"] is False
        assert aged["report_unavailable_reason"] == "expired"
        assert aged["display_name"] == "Original question"
        assert aged["turns"][0]["result_type"] == "report"
        assert aged["turns"][0]["assistant_content"] is None
    assert canonical_investigation_detail(delivery_db, investigation)["turns"][0]["assistant_message_id"] == report_id


def test_retired_report_is_no_longer_referenceable_but_existing_reference_keeps_its_identity(delivery_db) -> None:
    conversation, _, turn = _seed_turn(delivery_db)
    body = "A delivered report, not raw model reasoning."
    investigation = deliver_turn(delivery_db, conversation, turn, [], AgentRunResult(AgentRunStatus.REPORT, report=body))
    report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]
    receiver = create_conversation(delivery_db)["id"]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    accepted = submit(delivery_db, task, receiver, "Explain the report", uuid4(), "reference", reference_ids=[investigation])
    store = PostgresConversationRepository(delivery_db, receiver, accepted["id"], uuid4(), uuid4())
    assert asyncio.run(store.load()).referenced_reports[0]["report"] == body

    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    assert eligible_references(delivery_db) == {"investigations": []}
    assert asyncio.run(store.load()).referenced_reports == []
    assert history(delivery_db, receiver)["messages"][0]["references"] == [{
        "investigation_id": str(investigation), "status": "completed", "report_id": str(report_id),
        "report": None, "report_unavailable_reason": "capacity", "evidence": [],
    }]
    fresh_receiver = create_conversation(delivery_db)["id"]
    with pytest.raises(HTTPException) as error:
        submit(delivery_db, task, fresh_receiver, "Explain retired material", uuid4(), "retired", reference_ids=[investigation])
    assert error.value.status_code == 422
    assert history(delivery_db, fresh_receiver)["messages"] == []


def test_history_retires_only_the_formal_report_message_and_keeps_its_sequence(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    handoff = "Which region is affected?"
    investigation = deliver_turn(delivery_db, conversation, origin, [], AgentRunResult(AgentRunStatus.HANDOFF, report=handoff))
    _, _, continuation = _seed_turn(delivery_db, conversation)
    body = "The report text also occurs in ordinary conversation."
    deliver_turn(delivery_db, conversation, continuation, [], AgentRunResult(AgentRunStatus.REPORT, report=body),
                 selected_investigation_id=investigation)
    _, user_id, next_turn = _seed_turn(delivery_db, conversation, content=body)
    deliver_turn(delivery_db, conversation, next_turn, [], AgentRunResult(AgentRunStatus.NONE, report=body))
    before = history(delivery_db, conversation)
    report_id = before["turns"][1]["assistant_message_id"]
    report_message = next(row for row in before["messages"] if row["id"] == report_id)
    assert report_message["content"] == body

    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    after = history(delivery_db, conversation)
    assert [(row["id"], row["role"], row["seq"]) for row in after["messages"]] == [
        (row["id"], row["role"], row["seq"]) for row in before["messages"]
    ]
    messages = {row["id"]: row for row in after["messages"]}
    assert body not in messages[report_id]["content"]
    assert messages[user_id]["content"] == messages[before["turns"][2]["assistant_message_id"]]["content"] == body
    assert messages[before["turns"][0]["assistant_message_id"]]["content"] == handoff
    assert after["turns"][1]["assistant_message_id"] == after["turns"][1]["report_id"] == report_id
    assert after["turns"][1]["report_unavailable_reason"] == "capacity"
    view = canonical_investigation_detail(delivery_db, investigation)
    assert view["display_name"] == handoff and view["turns"][0]["assistant_content"] == handoff


def test_original_message_readers_do_not_fall_back_to_retired_report_archive(delivery_db) -> None:
    conversation, source_id, turn = _seed_turn(delivery_db, content="Normal question")
    body = "Canonical report only"
    investigation = deliver_turn(delivery_db, conversation, turn, [], AgentRunResult(AgentRunStatus.REPORT, report=body))
    report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]
    alias = "context:historic:v1"
    with delivery_db.connection() as conn:
        archived = Jsonb({"id": str(report_id), "role": "assistant", "content": body})
        for archive_id in (str(report_id), alias):
            conn.execute("INSERT INTO investigation_context_originals(investigation_id,id,message) VALUES (%s,%s,%s)",
                         (investigation, archive_id, archived))
    assert read_context_message(delivery_db, conversation, report_id)["content"] == body
    assert read_context_original(delivery_db, investigation, alias, 0)["content"] == body

    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    for result in (read_context_message(delivery_db, conversation, report_id),
                   read_context_original(delivery_db, investigation, str(report_id), 0),
                   read_context_original(delivery_db, investigation, alias, 0)):
        assert result["status"] == "unavailable"
        assert result["report_unavailable_reason"] == "capacity"
        assert "content" not in result
    assert read_context_message(delivery_db, conversation, source_id)["content"] == "Normal question"
    assert read_context_message(delivery_db, uuid4(), report_id) == {"message_id": str(report_id), "status": "unavailable"}


def test_original_message_read_does_not_return_report_retired_at_dispatch(delivery_db) -> None:
    conversation, _, turn = _seed_turn(delivery_db)
    body = "Private report retired while the read is admitted."
    deliver_turn(delivery_db, conversation, turn, [], AgentRunResult(AgentRunStatus.REPORT, report=body))
    report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]

    def retire_after_admission(_conn):
        # Separate transaction commits at the actual dispatch seam, before the payload read.
        cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    assert read_context_message(delivery_db, conversation, report_id, on_dispatch=retire_after_admission) == {
        "message_id": str(report_id), "status": "unavailable", "report_unavailable_reason": "capacity",
    }


def test_new_turn_inputs_exclude_retired_message_and_its_saved_summary(delivery_db) -> None:
    conversation, _, origin = _seed_turn(delivery_db)
    text = "Body from the original report only"
    investigation = deliver_turn(delivery_db, conversation, origin, [{"role": "assistant", "content": text}],
                                 AgentRunResult(AgentRunStatus.REPORT, report=text))
    report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]
    _, spoken_message, followup = _seed_turn(delivery_db, conversation, content="New user question")
    store = PostgresConversationRepository(delivery_db, conversation, followup, uuid4(), uuid4())
    summary = {"kind": "conversation_context_summary", "content": text, "source_message_ids": [str(report_id)],
               "retired_through_message_id": str(report_id)}
    with delivery_db.connection() as conn:
        conn.execute("UPDATE conversations SET context_summary=%s WHERE id=%s", (Jsonb(summary), conversation))
    live = asyncio.run(store.load())
    assert live.saved_summary == summary
    assert any(row["content"] == text for row in live.messages)

    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    fresh = asyncio.run(store.load())
    assert fresh.saved_summary is None
    assert all(row["id"] != str(report_id) and text not in row["content"] for row in fresh.messages)
    assert any(row["id"] == str(spoken_message) and row["content"] == "New user question" for row in fresh.messages)
    assert fresh.running_investigation is None
    # This is deliberately not a purge. Preserve the original recovery and
    # response material rather than inferring provenance from matching text.
    with delivery_db.connection() as conn:
        durable = conn.execute("SELECT turn_checkpoint,response FROM turns WHERE id=%s", (origin,)).fetchone()
        stored_summary = conn.execute("SELECT context_summary FROM conversations WHERE id=%s", (conversation,)).fetchone()
        stored_report = conn.execute("SELECT content FROM messages WHERE id=%s", (report_id,)).fetchone()
        stored_investigation = conn.execute("SELECT model_context,turn_checkpoint FROM investigations WHERE id=%s", (investigation,)).fetchone()
    assert durable["turn_checkpoint"][0]["content"] == durable["response"]["report"] == text
    assert stored_investigation["model_context"] == stored_investigation["turn_checkpoint"] == durable["turn_checkpoint"]
    assert stored_summary["context_summary"] == summary and stored_report["content"] == text


def test_capacity_reserves_legacy_bytes_then_keeps_newest_canonical_reports_without_resurrection(delivery_db) -> None:
    legacy_ids = {name: (uuid4(), uuid4()) for name in ("live", "capacity", "expired")}
    with delivery_db.connection() as conn:
        for name, (investigation, report) in legacy_ids.items():
            conn.execute("INSERT INTO investigations(id,turn_id,status,model_context) VALUES (%s,%s,'completed_inconclusive','[]')",
                         (investigation, investigation))
            conn.execute("INSERT INTO investigation_reports(id,investigation_id,content,created_at) VALUES (%s,%s,%s,now()-make_interval(secs => %s))",
                         (report, investigation, Jsonb({"conclusion": name, "padding": "x" * (300 if name == "capacity" else 0)}),
                          {"live": 240, "capacity": 300, "expired": 7200}[name]))
    canonical = {}
    for name, age, body in (("older", 180, "旧报告" * 7), ("newer", 60, "新报告" * 7)):
        conversation, _, turn = _seed_turn(delivery_db)
        investigation = deliver_turn(delivery_db, conversation, turn, [], AgentRunResult(AgentRunStatus.REPORT, report=body))
        report_id = history(delivery_db, conversation)["turns"][0]["assistant_message_id"]
        canonical[name] = (investigation, report_id, body)
        with delivery_db.connection() as conn:
            conn.execute("UPDATE messages SET created_at=now()-make_interval(secs => %s) WHERE id=%s", (age, report_id))
    with delivery_db.connection() as conn:
        # A boundary exactly equal to one live JSONB report plus one formal
        # UTF-8 text value, measured with the same PostgreSQL byte accounting.
        limit = conn.execute("SELECT pg_column_size(r.content)+pg_column_size(m.content) AS bytes "
                             "FROM investigation_reports r CROSS JOIN messages m WHERE r.id=%s AND m.id=%s",
                             (legacy_ids["live"][1], canonical["newer"][1])).fetchone()["bytes"]

    assert cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=limit) == 2
    legacy = {name: detail(delivery_db, investigation) for name, (investigation, _) in legacy_ids.items()}
    assert legacy["live"]["report_available"] and legacy["live"]["report"]["conclusion"] == "live"
    for name in ("capacity", "expired"):
        assert legacy[name]["report_id"] == legacy_ids[name][1]
        assert legacy[name]["report"] is None and legacy[name]["report_unavailable_reason"] == name
    older = canonical_investigation_detail(delivery_db, canonical["older"][0])
    assert older["report_id"] == canonical["older"][1] and older["report_unavailable_reason"] == "capacity"
    assert canonical_investigation_detail(delivery_db, canonical["newer"][0])["report"] == canonical["newer"][2]

    # A later, looser policy or freed space must not resurrect a tombstone.
    assert cleanup_reports(delivery_db, retention_seconds=86400, max_bytes=1_000_000) == 0
    assert canonical_investigation_detail(delivery_db, canonical["older"][0]) == older


def test_retirement_invalidates_source_and_referencing_conversation_snapshots(delivery_db) -> None:
    source, _, turn = _seed_turn(delivery_db)
    investigation = deliver_turn(delivery_db, source, turn, [], AgentRunResult(AgentRunStatus.REPORT, report="Formal body"))
    receiver, unrelated = [create_conversation(delivery_db)["id"] for _ in range(2)]
    _, task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    submit(delivery_db, task, receiver, "Explain this report", uuid4(), "reference", reference_ids=[investigation])
    cursors = {conversation: history(delivery_db, conversation)["cursor"] for conversation in (source, receiver, unrelated)}

    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)
    cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    for conversation in (source, receiver):
        changes, fragments = read_batch(delivery_db, conversation, cursors[conversation])
        assert [change["kind"] for change in changes] == ["investigation.report_retired"]
        assert not fragments
        assert changes[0]["cursor"] == history(delivery_db, conversation)["cursor"]
    assert read_batch(delivery_db, unrelated, cursors[unrelated]) == ([], [])


def test_retirement_invalidates_reference_admitted_during_cleanup(delivery_db) -> None:
    source, _, turn = _seed_turn(delivery_db)
    investigation = deliver_turn(delivery_db, source, turn, [], AgentRunResult(AgentRunStatus.REPORT, report="Formal body"))
    receiver = create_conversation(delivery_db)["id"]
    position = history(delivery_db, receiver)["cursor"]
    _, native_task, _ = create_queue(SimpleNamespace(dsn=delivery_db.conninfo))
    entered, finish, cleaning = Event(), Event(), Event()

    class PausedQueue:
        def configure(self, *, connection):
            task = native_task.configure(connection=connection)

            def defer(**kwargs):
                # Admission and reference insertion have completed, but this
                # is still within the public submission transaction.
                entered.set()
                if not finish.wait(10):
                    raise TimeoutError("test did not release the reference submission")
                return task.defer(**kwargs)

            return SimpleNamespace(defer=defer)

    def cleanup():
        cleaning.set()
        return cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)

    with ThreadPoolExecutor(max_workers=2) as threads:
        submission = threads.submit(submit, delivery_db, PausedQueue(), receiver, "Explain this report", uuid4(),
                                    "reference", reference_ids=[investigation])
        try:
            assert entered.wait(10)
            retirement = threads.submit(cleanup)
            assert cleaning.wait(10)
            # The exclusive retirement cannot complete before the already
            # admitted reference is committed to the invalidation snapshot.
            with pytest.raises(TimeoutError):
                retirement.result(timeout=1)
        finally:
            finish.set()
        assert submission.result(timeout=10)["status"] == "queued"
        assert retirement.result(timeout=10) == 0

    after = history(delivery_db, receiver)
    assert after["messages"][0]["references"][0]["report_unavailable_reason"] == "capacity"
    changes, _ = read_batch(delivery_db, receiver, position)
    assert [change["kind"] for change in changes] == ["message.created", "turn.created", "investigation.report_retired"]
