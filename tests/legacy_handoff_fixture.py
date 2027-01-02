"""Seed persisted pre-cutover Investigations, without running the production Worker."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
import hashlib
import json
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.queue import create_queue
from faultlens.safety import SensitivePolicy

if TYPE_CHECKING:
    from test_conversation_http import Harness


LEGACY_CALL_ID = "legacy-handoff-fixture"


@dataclass(frozen=True)
class LegacyEvidence:
    tool_name: str
    source: str
    target: str
    value: dict[str, Any]
    id: UUID = field(default_factory=uuid4)
    query: str | None = None
    observed_at: datetime | None = None
    observed_start: datetime | None = None
    observed_end: datetime | None = None
    executed_at: datetime | None = None
    completeness: str = "complete"
    warnings: Sequence[str] = ()


def _independent_identity(question: str, reference_ids: list[str] | None) -> tuple[str, list[UUID]]:
    refs = [UUID(item) for item in reference_ids or []]
    original = (question + "\0" + ",".join(sorted(str(item) for item in refs))).encode("utf-8")
    return hashlib.sha256(original).hexdigest(), list(dict.fromkeys(refs))


def seed_legacy_completed_investigation(
    app: Harness, question: str, *, report: dict[str, Any], evidence: Sequence[LegacyEvidence] = (),
    submission_id: str | None = None, reference_ids: list[str] | None = None,
    created_at: datetime | None = None,
) -> str:
    """Insert a historical structured report and its already-sanitized snapshots.

    The native job is terminal from the start: even an active Worker cannot run it.
    """
    settings = Settings.load(app.env)
    fingerprint, refs = _independent_identity(question, reference_ids)
    safe_question, _ = SensitivePolicy(settings).process(question)
    identifier, report_id = uuid4(), uuid4()
    status = "completed_conclusive" if report.get("certainty") == "conclusive" else "completed_inconclusive"
    content = {"evidence": [str(snapshot.id) for snapshot in evidence], **report}
    with psycopg.connect(settings.dsn) as conn:
        job_id, = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args,status,attempts) "
            "VALUES ('investigations','faultlens.investigate',%s,'succeeded',1) RETURNING id",
            (Jsonb({"investigation_id": str(identifier)}),),
        ).fetchone()
        conn.execute(
            "INSERT INTO investigations(id,turn_id,request_id,request_fingerprint,job_id,status,model_context,created_at) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,COALESCE(%s,now()))",
            (identifier, identifier, UUID(submission_id) if submission_id else uuid4(), fingerprint, job_id, status,
             Jsonb([{"role": "user", "content": safe_question}]), created_at),
        )
        for ref in refs:
            conn.execute(
                "INSERT INTO investigation_reference_lineage(investigation_id,referenced_investigation_id,source_message_id) "
                "VALUES (%s,%s,NULL)", (identifier, ref),
            )
        for snapshot in evidence:
            tool_call_id = uuid4()
            conn.execute(
                "INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result,user_visible) "
                "VALUES (%s,%s,%s,%s,%s,'succeeded',%s,true)",
                (tool_call_id, identifier, f"historical-{snapshot.id}", snapshot.tool_name,
                 Jsonb({"query": snapshot.query} if snapshot.query is not None else {}),
                 Jsonb({"status": "success", "evidence_ids": [str(snapshot.id)]})),
            )
            conn.execute(
                "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,observed_at,observed_start,"
                "observed_end,executed_at,query,completeness,value,warnings,sensitive_processed) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,COALESCE(%s,now()),%s,%s,%s,%s,true)",
                (snapshot.id, identifier, tool_call_id, snapshot.source, snapshot.target, snapshot.observed_at,
                 snapshot.observed_start, snapshot.observed_end, snapshot.executed_at, snapshot.query,
                 snapshot.completeness, Jsonb(snapshot.value), Jsonb(list(snapshot.warnings))),
            )
        conn.execute(
            "INSERT INTO investigation_reports(id,investigation_id,content,created_at) VALUES (%s,%s,%s,COALESCE(%s,now()))",
            (report_id, identifier, Jsonb(content), created_at),
        )
    return str(identifier)


def seed_legacy_independent_job(
    app: Harness, question: str, *, submission_id: str | None = None, reference_ids: list[str] | None = None,
) -> str:
    """Recreate a pre-cutover independent submission using the evaluator transaction, not HTTP."""
    from faultlens.investigations import create_independent

    settings = Settings.load(app.env)
    fingerprint, refs = _independent_identity(question, reference_ids)
    safe_question, _ = SensitivePolicy(settings).process(question)
    _, _, task = create_queue(settings)
    with create_pool(settings) as pool:
        receipt = create_independent(pool, task, UUID(submission_id) if submission_id else uuid4(),
                                     fingerprint, safe_question, refs)
    assert receipt["status"] == "queued"
    return str(receipt["id"])


def seed_legacy_queued_handoff(app: Harness, conversation: str, question: str, *, scope: str) -> str:
    """Seed a bodyless legacy handoff with its durable tool receipt and queued job."""
    accepted = app.send(conversation, question)
    assert accepted.status_code == 202, accepted.text
    source = accepted.json()
    turn_id, identifier = UUID(source["id"]), str(uuid4())
    context = [
        {"id": source["user_message_id"], "role": "user", "content": question},
        {"role": "assistant", "content": None, "tool_calls": [{
            "id": LEGACY_CALL_ID, "type": "function", "function": {
                "name": "create_investigation", "arguments": json.dumps({"question": question, "scope": scope}),
            },
        }]},
        {"role": "tool", "tool_call_id": LEGACY_CALL_ID,
         "content": json.dumps({"investigation_id": identifier, "status": "queued"})},
    ]
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        job_id, = conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name,task_name,args) "
            "VALUES ('investigations','faultlens.investigate',%s) RETURNING id",
            (Jsonb({"investigation_id": identifier}),),
        ).fetchone()
        conn.execute(
            "INSERT INTO investigations(id,conversation_id,source_message_id,source_turn_id,turn_id,request_id,"
            "request_fingerprint,job_id,status,model_context) VALUES (%s,%s,%s,%s,%s,%s,'legacy-fixture',%s,'queued',%s)",
            (identifier, conversation, source["user_message_id"], turn_id, turn_id, uuid4(), job_id, Jsonb(context)),
        )
        source_job, = conn.execute(
            "UPDATE turns SET status='handed_off',investigation_id=%s WHERE id=%s AND status='queued' RETURNING job_id",
            (identifier, turn_id),
        ).fetchone()
        conn.execute("UPDATE procrastinate_jobs SET status='succeeded' WHERE id=%s", (source_job,))
        conn.execute("UPDATE conversations SET active_investigation_id=%s WHERE id=%s", (identifier, conversation))
    history = app.history(conversation, "handed_off")
    assert history["turns"][0]["investigation_id"] == identifier
    assert history["active_investigation"]["id"] == identifier
    detail = app.client.get(f"/api/investigations/{identifier}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["status"] == "queued"
    assert not app.calls
    return identifier
