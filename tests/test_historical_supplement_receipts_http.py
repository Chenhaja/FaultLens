"""Historical Turn supplement receipts remain readable and replayable after cutover."""
from __future__ import annotations

from hashlib import sha256
import json
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
import pytest

from test_conversation_http import Harness, app  # noqa: F401


@pytest.mark.parametrize("explicit_binding", [False, True])
def test_history_and_replay_of_an_accepted_supplement(app: Harness, explicit_binding: bool) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start(worker=True)
    conversation = app.create()
    body = "  回滚后仍有超时。\n原始换行。  "
    question = "从何时开始超时？"
    app.reply = {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
        "id": "historical-clarification", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({
            "question": question, "missing_information_significance": "限定时间范围",
        })},
    }]}}]}
    opening = "排查服务超时"
    first = app.send(conversation, opening)
    assert first.status_code == 202, first.text
    handed_off = app.history(conversation, "handed_off")
    turn_id = first.json()["id"]
    investigation_id = handed_off["active_investigation"]["id"]
    submission_id, message_id = str(uuid4()), str(uuid4())
    posted = {"content": body, "submission_id": submission_id}
    # Seed the on-disk contract of a previously accepted request; do not run retired admission code.
    if explicit_binding:
        posted["supplement_turn_id"] = turn_id
        fingerprint = sha256(f"\0supplement_turn:{turn_id}\0{body}".encode()).hexdigest()
    else:
        fingerprint = sha256((body + "\\0").encode()).hexdigest()
    status = "included" if explicit_binding else "not_included"
    reason = None if explicit_binding else "turn_cancelled"
    stored_reply = Jsonb({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Historical result"}}]})
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        seq, = conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s RETURNING next_seq-1", (conversation,)).fetchone()
        conn.execute("INSERT INTO messages(id,conversation_id,role,seq,content,investigation_id) VALUES (%s,%s,'user',%s,%s,%s)",
                     (message_id, conversation, seq, body, investigation_id))
        conn.execute("""
            INSERT INTO investigation_supplements(conversation_id, submission_id, user_message_id, investigation_id,
                turn_id, turn_attempt_id, fingerprint, status, status_reason, inclusion_model_round, inclusion_response, request_id)
            SELECT t.conversation_id,%s,%s,%s,t.id,t.attempt_id,%s,%s,%s,%s,%s,%s FROM turns t WHERE t.id=%s
        """, (submission_id, message_id, investigation_id, fingerprint, status, reason,
              2 if explicit_binding else None, stored_reply if explicit_binding else None,
              uuid4() if explicit_binding else None, turn_id))

    history = app.history(conversation)
    assert [(message["role"], message["content"]) for message in history["messages"]] == [
        ("user", opening), ("assistant", question), ("user", body),
    ]
    assert history["supplements"] == [{
        "submission_id": submission_id, "user_message_id": message_id, "investigation_id": investigation_id,
        "status": status, "inclusion_model_round": 2 if explicit_binding else None, "status_reason": reason,
        "turn_id": turn_id,
    }]
    url = f"/api/conversations/{conversation}"
    receipt = {"status": "pending_supplement", "user_message_id": message_id,
               "investigation_id": investigation_id, "turn_id": turn_id}
    for _ in range(2):
        replay = app.client.post(f"{url}/messages", json=posted)
        assert (replay.status_code, replay.json()) == (202, receipt)
    for changed in ({"content": "不同正文"}, {"supplement_turn_id": str(uuid4())}):
        assert app.client.post(f"{url}/messages", json=posted | changed).status_code == 409
    crossed = app.client.post(f"{url}/turns/{turn_id}/retry", json={"submission_id": submission_id})
    assert crossed.status_code == 409 and "提交身份" in crossed.text
    assert app.history(conversation) == history
    assert len(app.calls) == 1

    # The historical inclusion fence still controls what the actual Worker sees.
    app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "明白。"}}]}
    assert app.send(conversation, "请继续").status_code == 202
    finished = app.history(conversation, "succeeded")
    assert len(finished["turns"]) == 2 and len(app.calls) == 2
    assert finished["supplements"] == history["supplements"]
    seen_as_user = [message["content"] for message in app.calls[-1]["body"]["messages"] if message["role"] == "user"]
    assert (body in seen_as_user) == explicit_binding


def test_historical_supplement_keeps_its_original_position_in_hot_and_cold_model_history(app: Harness) -> None:
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="2048", FAULTLENS_MODEL_CONTEXT_TOKENS="2176",
                   FAULTLENS_MAX_CONTEXT_BYTES="8192")
    app.start(worker=True)
    conversation = app.create()
    opening, included, excluded, answer = "Historical opening", "Included supplement", "Cancelled supplement", "Historical reply"
    next_question = "Continue the conversation"
    app.reply = {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
        "id": "historical-clarification", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({
            "question": answer, "missing_information_significance": "Choose the time window",
        })},
    }]}}]}
    receipt = app.send(conversation, opening)
    assert receipt.status_code == 202
    first = app.history(conversation, "handed_off")
    origin, investigation = receipt.json()["id"], first["active_investigation"]["id"]
    old_worker = app.processes[-1]
    old_worker.terminate()
    old_worker.wait(timeout=10)
    # Recreate a persisted timeline from before the retirement of supplements.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=%s,reconciled_at=now() WHERE exited_at IS NULL",
                     (old_worker.returncode,))
        conn.execute("UPDATE messages SET seq=4 WHERE id=%s", (first["messages"][-1]["id"],))
        conn.execute("UPDATE conversations SET next_seq=5 WHERE id=%s", (conversation,))
        for position, text in [(2, included), (3, excluded)]:
            message = uuid4()
            conn.execute("INSERT INTO messages(id,conversation_id,role,seq,content,investigation_id) VALUES (%s,%s,'user',%s,%s,%s)",
                         (message, conversation, position, text, investigation))
            conn.execute("""
                INSERT INTO investigation_supplements(conversation_id,submission_id,user_message_id,investigation_id,
                    turn_id,turn_attempt_id,fingerprint,status,status_reason,inclusion_model_round,inclusion_response,request_id)
                SELECT t.conversation_id,%s,%s,%s,t.id,t.attempt_id,'historical-order',%s,%s,%s,%s,%s FROM turns t WHERE t.id=%s
            """, (uuid4(), message, investigation, "included" if text == included else "not_included",
                  None if text == included else "turn_cancelled", 2 if text == included else None,
                  Jsonb({"included": True}) if text == included else None, uuid4() if text == included else None, origin))
    assert [message["content"] for message in app.history(conversation)["messages"]] == [opening, included, excluded, answer]
    app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Follow-up reply"}}]}
    app.worker()
    assert app.send(conversation, next_question).status_code == 202
    app.history(conversation, "succeeded")
    assert app.send(conversation, "Continue again").status_code == 202
    app.history(conversation, "succeeded")
    for messages in [call["body"]["messages"] for call in app.calls[1:]]:
        projection = [item["content"] for item in messages]
        begin = projection.index(opening)
        assert projection[begin:begin+4] == [opening, included, answer, next_question]
        assert excluded not in projection
    assert len(app.calls) == 3
