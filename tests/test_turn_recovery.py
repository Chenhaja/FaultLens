"""Historical recovery compatibility; production exit behavior lives in test_recovery_http."""
from __future__ import annotations
import asyncio
import json
from dataclasses import asdict, replace
from uuid import uuid4
import pytest
from psycopg.types.json import Jsonb
from faultlens import worker
from faultlens.conversations import history
from faultlens.harness import TurnInput, recover_turn
from faultlens.investigation_view import investigation_view
from faultlens.investigations import cancel
from faultlens.persistence.postgres.conversation_repository import PostgresConversationRepository, deliver_turn, running_investigation_context
from faultlens.persistence.postgres.tool_wal import record_tool_wal
from faultlens.persistence.postgres.turn_recovery import PostgresTurnRecovery
from faultlens.react_loop import AgentRunInput, AgentRunResult, AgentRunStatus
from faultlens.recovery import RecoveryCall, RecoveryFrontier, ToolReceipt
from faultlens.tool_pipeline import CallState, ToolCall, ToolWalCallSpec, ToolWalEvent, ToolWalEventKind, ToolWalIdentity, execute_batch
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings


def _request(call_id, name="prometheus_query", args=None):
    return {"id": call_id, "type": "function", "function": {
        "name": name, "arguments": json.dumps({"query": "up"} if args is None else args),
    }}

def _assistant(*calls):
    return {"role": "assistant", "content": None, "tool_calls": list(calls)}

def _response():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Continued"}}]}

def _claimed_turn(pool, messages, model_turn=1, *, conversation_id=None):
    conversation, _, turn = _seed_turn(pool, conversation_id)
    attempt, worker = uuid4(), uuid4()
    with pool.connection() as conn:
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute(
            "UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s,turn_checkpoint=%s,model_turn=%s WHERE id=%s",
            (attempt, worker, Jsonb(messages) if messages is not None else None, model_turn, turn),
        )
    return conversation, turn, attempt, worker

def _replace_owner(pool, claim):
    conversation, turn, _, old_worker = claim
    attempt, worker = uuid4(), uuid4()
    # The runtime handoff is a fixture; no Worker process runs in this suite.
    with pool.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=1,reconciled_at=now() WHERE id=%s", (old_worker,))
        conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute(
            "UPDATE turns SET attempt_id=%s,worker_run_id=%s,recovery_count=1,recovered_run_id=%s WHERE id=%s",
            (attempt, worker, old_worker, turn),
        )
    return conversation, turn, attempt, worker

def _start(pool, claim, model_turn, *calls):
    conversation, turn, _, worker = claim
    record_tool_wal(pool, ToolWalEvent(
        ToolWalEventKind.START, ToolWalIdentity(str(conversation), str(turn), model_turn, "", str(worker)), "batch",
        calls=tuple(ToolWalCallSpec(call["id"], call["function"]["name"], json.loads(call["function"]["arguments"]))
                    for call in calls),
    ))

def _event(pool, claim, model_turn, call, kind, result=None):
    conversation, turn, _, worker = claim
    record_tool_wal(pool, ToolWalEvent(
        kind, ToolWalIdentity(str(conversation), str(turn), model_turn, call["id"], str(worker)),
        call["function"]["name"], CallState.COMPLETED if kind is ToolWalEventKind.END else None, result,
    ))

class _FixtureDomainReceiptStore:
    """Independent tool-domain commit/read adapter, not production evidence or WAL."""

    def __init__(self, pool):
        self.pool = pool
        with pool.connection() as conn:
            conn.execute("CREATE TABLE fixture_tool_receipts (receipt jsonb NOT NULL)")

    def commit(self, receipt):
        with self.pool.connection() as conn:
            conn.execute("INSERT INTO fixture_tool_receipts VALUES (%s)", (Jsonb(asdict(receipt)),))

    def load(self):
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT receipt FROM fixture_tool_receipts").fetchall()
        receipts = []
        for row in rows:
            receipt = row["receipt"]
            receipts.append(ToolReceipt(RecoveryCall(**receipt["call"]), receipt["state"], receipt["result"]))
        return tuple(receipts)

class _FixtureRecoverySource:
    """Synthetic proof for cases outside the bounded production Prometheus slice."""

    def __init__(self, postgres, model_turn, messages, turn_start=0, *, domain=None):
        self.postgres = postgres
        self.model_turn = model_turn
        self.messages = messages
        self.turn_start = turn_start
        self.domain = domain
        self.loads = 0

    async def load(self):
        self.loads += 1
        snapshot = await self.postgres.load()
        receipts = await asyncio.to_thread(self.domain.load) if self.domain is not None else snapshot.domain_receipts
        return replace(
            snapshot,
            frontier=RecoveryFrontier(snapshot.claim, self.model_turn, self.messages, self.turn_start),
            domain_receipts=receipts,
        )

    def admit(self, claim):
        return self.postgres.admit(claim)

def _recover(pool, claim, model, *, fixture_proof=None, domain=None, selected_investigation_id=None,
             prometheus_connection_id="https://prometheus.test", **kwargs):
    conversation, turn, _, worker = map(str, claim)
    repository = PostgresConversationRepository(pool, *claim)
    recovery = PostgresTurnRecovery(pool, *claim, prometheus_connection_id=prometheus_connection_id)
    if fixture_proof is not None:
        recovery = _FixtureRecoverySource(recovery, *fixture_proof, domain=domain)

    async def deliver(messages, result):
        await repository.deliver(
            messages, result, summary=None, sensitive_processed=False,
            selected_investigation_id=selected_investigation_id,
        )

    input_ = TurnInput(AgentRunInput([], model, conversation_id=conversation), deliver, turn_id=turn,
                       worker_run_id=worker, selected_investigation_id=selected_investigation_id)
    result = asyncio.run(recover_turn(input_, recovery, **kwargs))
    if isinstance(recovery, _FixtureRecoverySource):
        assert recovery.loads == 1
    return result, input_

@pytest.mark.parametrize("probe_name", ["tcp_tls_check", "http_health_check"])
@pytest.mark.parametrize("wal_state", ["absent", "pending", "running"])
def test_recovery_reuses_only_the_same_logical_call_and_never_resends_an_uncertain_probe(
    delivery_db, probe_name, wal_state,
):
    reuse, same_args, probe = _request("reuse"), _request("fresh"), _request("probe", probe_name, {})
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(reuse, same_args, probe)]
    original = _claimed_turn(delivery_db, messages)
    recorded = (reuse, same_args) if wal_state == "absent" else (reuse, same_args, probe)
    _start(delivery_db, original, 1, *recorded)
    # A missing WAL row does not establish that the unfinished call never ran.
    _event(delivery_db, original, 1, reuse, ToolWalEventKind.END, {"status": "success", "sample": 41})
    if wal_state == "running":
        _event(delivery_db, original, 1, probe, ToolWalEventKind.RUNNING)
    replacement = _replace_owner(delivery_db, original)
    reread_ids = []

    async def replay(call):
        assert call.tool_name == "prometheus_query", "recovery must not replay a probe"
        reread_ids.append(call.call_id)
        return {"status": "success", "sample": 42}

    async def model(messages, tools):
        assert messages[1] == _assistant(reuse, same_args, probe)
        assert [message["tool_call_id"] for message in messages[2:]] == ["reuse", "fresh", "probe"]
        saved, fresh, uncertain = [json.loads(message["content"]) for message in messages[2:]]
        assert saved == {"status": "success", "sample": 41}
        assert fresh == {"status": "success", "sample": 42, "recovery_observation": "new"}
        assert uncertain == {
            "status": "unknown",
            "message": "探测结果未知。无法确认此前的探测是否已执行，因此为避免重复副作用，本次未重新发出探测。",
        }
        return _response()

    result, input_ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages),
        replay_read_only={"prometheus_query": replay, probe_name: replay},
    )
    assert reread_ids == ["fresh"]
    assert input_.run.execution_generation == (str(original[1]), 1)
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    history = asyncio.run(PostgresConversationRepository(delivery_db, *replacement).load())
    assert history.messages[-1]["content"] == "Continued"

def test_recovery_reuses_domain_result_committed_before_missing_wal_end(delivery_db):
    saved, fresh = _request("saved"), _request("fresh")  # Equal arguments, different logical calls.
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(saved, fresh)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, saved, fresh)
    _event(delivery_db, original, 1, saved, ToolWalEventKind.RUNNING)
    sample = {
        "status": "success", "samples": [[10, 0], [20, 1]],
        "evidence": {"ref": "synthetic-snapshot", "limits": ["bounded window"]},
    }
    domain = _FixtureDomainReceiptStore(delivery_db)
    domain.commit(ToolReceipt(
        RecoveryCall(str(original[0]), str(original[1]), 1, "saved", "prometheus_query", {"query": "up"}),
        "completed", sample,
    ))
    # The receipt survives independently of WAL End and of the old Worker claim.
    replacement = _replace_owner(delivery_db, original)
    rereads = []
    model_inputs = []

    async def reread(call):
        rereads.append(call.call_id)
        return {"status": "success", "samples": [[30, 0]]}

    async def model(messages, tools):
        model_inputs.append([
            (message["tool_call_id"], json.loads(message["content"]))
            for message in messages if message["role"] == "tool"
        ])
        return _response()

    result, input_ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages), domain=domain,
        replay_read_only={"prometheus_query": reread},
    )

    assert rereads == ["fresh"]
    assert model_inputs == [[
        ("saved", sample), ("fresh", {"status": "success", "samples": [[30, 0]], "recovery_observation": "new"}),
    ]]
    assert input_.run.execution_generation == (str(original[1]), 1)
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2
    delivered = history(delivery_db, original[0])
    assert [turn["id"] for turn in delivered["turns"]] == [original[1]]
    assert delivered["messages"][-1]["content"] == "Continued"

@pytest.mark.parametrize("conflict", [
    "wal-result", "checkpoint-result", "duplicate-receipt", "arguments", "tool-name",
    "call-id", "conversation", "turn", "later-model-turn",
])
def test_recovery_refuses_conflicting_domain_receipts_without_a_reread_or_model_call(delivery_db, conflict):
    pending, call = _request("pending"), _request("subject")
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(call, pending)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, call, pending)
    _event(delivery_db, original, 1, call, ToolWalEventKind.RUNNING)
    logical_call = RecoveryCall(str(original[0]), str(original[1]), 1, "subject", "prometheus_query", {"query": "up"})
    other_result = {"status": "success", "samples": [[10, 0]]}
    frontier_messages = messages
    domain = _FixtureDomainReceiptStore(delivery_db)
    if conflict == "wal-result":
        _event(delivery_db, original, 1, call, ToolWalEventKind.END, other_result)
    elif conflict == "checkpoint-result":
        frontier_messages = [*messages, {
            "role": "tool", "tool_call_id": "subject", "content": json.dumps(other_result),
        }]
    elif conflict == "duplicate-receipt":
        domain.commit(ToolReceipt(logical_call, "completed", other_result))
    else:
        mismatch = {
            "arguments": {"arguments": {"query": "down"}}, "tool-name": {"tool_name": "loki_query_logs"},
            "call-id": {"call_id": "different"}, "conversation": {"conversation_id": str(uuid4())},
            "turn": {"turn_id": str(uuid4())}, "later-model-turn": {"model_turn": 2},
        }[conflict]
        logical_call = replace(logical_call, **mismatch)
    domain.commit(ToolReceipt(logical_call, "completed", {"status": "success", "samples": [[10, 1]]}))
    replacement = _replace_owner(delivery_db, original)
    before = history(delivery_db, original[0])

    async def forbidden(*args):
        pytest.fail("a conflicting receipt allowed a reread or a model call")

    result, _ = _recover(
        delivery_db, replacement, forbidden, fixture_proof=(1, frontier_messages), domain=domain,
        replay_read_only={"prometheus_query": forbidden},
    )

    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_unproven"
    after = history(delivery_db, original[0])
    assert after["messages"] == before["messages"]
    assert [turn["id"] for turn in after["turns"]] == [original[1]]
    failed = after["turns"][0]
    assert failed["status"] == "failed" and failed["error_code"] == "turn_recovery_unproven"
    assert failed["assistant_message_id"] is None and failed["investigation_id"] is None

@pytest.mark.parametrize("terminal_status", ["completed", "cancelled"])
def test_recovered_report_cannot_change_a_terminal_selected_investigation(delivery_db, terminal_status):
    conversation, _, origin = _seed_turn(delivery_db)
    investigation = deliver_turn(
        delivery_db, conversation, origin, [],
        AgentRunResult(AgentRunStatus.HANDOFF, report="Need more evidence"),
    )
    selected = running_investigation_context(delivery_db, conversation)
    assert selected is not None and selected == investigation

    # The recovery caller carries the earlier selection, not a fresh selection
    # at delivery time. Terminalize it without creating two active Turns.
    if terminal_status == "completed":
        _, _, final_turn = _seed_turn(delivery_db, conversation)
        assert deliver_turn(
            delivery_db, conversation, final_turn, [],
            AgentRunResult(AgentRunStatus.REPORT, report="Original report"),
            selected_investigation_id=selected,
        ) == selected
    else:
        assert cancel(delivery_db, selected)["status"] == "cancelled"
    terminal_view = investigation_view(delivery_db, selected)
    assert terminal_view["status"] == terminal_status
    assert terminal_view["report"] == ("Original report" if terminal_status == "completed" else None)

    call = _request("query")
    messages = [{"role": "user", "content": "why is the service down?"}, _assistant(call)]
    original = _claimed_turn(delivery_db, messages, conversation_id=conversation)
    saved = {"status": "success", "sample": 41}
    _start(delivery_db, original, 1, call)
    _event(delivery_db, original, 1, call, ToolWalEventKind.END, saved)
    replacement = _replace_owner(delivery_db, original)
    before = history(delivery_db, conversation)

    async def model(messages, tools):
        assert messages[-1]["tool_call_id"] == "query"
        assert json.loads(messages[-1]["content"]) == saved
        return _response()

    result, _ = _recover(
        delivery_db, replacement, model, fixture_proof=(1, messages), selected_investigation_id=selected,
    )
    assert result.status is AgentRunStatus.REPORT and result.model_turn == 2

    # A report was produced, but ordinary Turn delivery must reject it.
    after = history(delivery_db, conversation)
    assert after["messages"] == before["messages"]
    assert after["active_investigation"] == before["active_investigation"]
    assert len(after["turns"]) == len(before["turns"])
    recovered = after["turns"][-1]
    assert recovered["id"] == original[1]
    assert recovered["status"] == "failed" and recovered["error_code"] == "investigation_context_stale"
    assert recovered["investigation_id"] is None and recovered["assistant_message_id"] is None
    assert investigation_view(delivery_db, selected) == terminal_view

@pytest.mark.parametrize("missing_start", ["all", "interior", "trailing"])
def test_postgres_does_not_resume_a_wal_prefix_or_checkpoint_without_frontier_proof(delivery_db, missing_start):
    first, missed, later = _request("first"), _request("missed"), _request("later")
    conversation, _, older_turn = _seed_turn(delivery_db)
    prior = [{"role": "user", "content": "Earlier question"}, {"role": "assistant", "content": "Earlier answer"}]
    deliver_turn(delivery_db, conversation, older_turn, prior, AgentRunResult(AgentRunStatus.NONE, report="Earlier answer"))
    plausible = [{"role": "user", "content": "Inspect the service"}, _assistant(first)]
    original = _claimed_turn(delivery_db, plausible, conversation_id=conversation)
    if missing_start != "all":
        _start(delivery_db, original, 1, first)
        _event(delivery_db, original, 1, first, ToolWalEventKind.END, {"status": "success", "sample": 41})
    if missing_start == "interior":
        _start(delivery_db, original, 3, later)
    if missing_start == "trailing":
        # Precisely reproduce the best-effort missing Start window: existing
        # batch 1 remains intact even though batch 2 ran without a durable row.
        with delivery_db.connection() as conn:
            conn.execute("CREATE FUNCTION reject_start() RETURNS trigger LANGUAGE plpgsql AS $$ "
                         "BEGIN RAISE EXCEPTION 'fixture Start loss'; END $$")
            conn.execute("CREATE TRIGGER reject_start BEFORE INSERT ON investigation_tool_calls "
                         "FOR EACH ROW WHEN (NEW.model_turn = 2) EXECUTE FUNCTION reject_start()")
        observations = []

        async def original_observation(call):
            observations.append(call.call_id)
            return {"status": "success"}

        asyncio.run(execute_batch(
            [ToolCall(missed["id"], missed["function"]["name"], {"query": "up"})], original_observation,
            wal=lambda event: record_tool_wal(delivery_db, event),
            wal_identity=ToolWalIdentity(str(original[0]), str(original[1]), 2, "", str(original[3])),
        ))
        assert observations == ["missed"]

    replacement = _replace_owner(delivery_db, original)
    snapshot = asyncio.run(PostgresTurnRecovery(delivery_db, *replacement).load())
    assert snapshot.session_checkpoint == prior
    assert snapshot.turn_checkpoint == plausible
    assert [receipt.call.model_turn for receipt in snapshot.wal] == {"all": [], "interior": [1, 3], "trailing": [1]}[missing_start]
    assert snapshot.frontier is None

    async def forbidden(*args):
        pytest.fail("model or replay admitted despite missing frontier proof")

    result, _ = _recover(delivery_db, replacement, forbidden, replay_read_only={"prometheus_query": forbidden})
    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_unproven"
    assert _row(delivery_db, "SELECT status,error_code,model_turn,turn_checkpoint FROM turns WHERE id=%s", (original[1],)) == {
        "status": "failed", "error_code": "turn_recovery_unproven", "model_turn": 1, "turn_checkpoint": plausible,
    }
    assert _row(delivery_db, "SELECT count(*) AS n FROM investigations")["n"] == 0

@pytest.mark.parametrize("replay_needed", [False, True])
def test_owner_replacement_after_snapshot_prevents_model_or_replay_and_delivery(delivery_db, replay_needed):
    call = _request("query")
    messages = [{"role": "user", "content": "Inspect the service"}, _assistant(call)]
    original = _claimed_turn(delivery_db, messages)
    _start(delivery_db, original, 1, call)
    if not replay_needed:
        _event(delivery_db, original, 1, call, ToolWalEventKind.END, {"status": "success"})
    replacement = _replace_owner(delivery_db, original)
    postgres = PostgresTurnRecovery(delivery_db, *replacement)
    repository = PostgresConversationRepository(delivery_db, *replacement)
    latest = None

    class ReplacedAfterLoad(_FixtureRecoverySource):
        async def load(self):
            snapshot = await super().load()
            nonlocal latest
            latest = _replace_owner(delivery_db, replacement)
            return snapshot

    async def forbidden(*args):
        pytest.fail("stale caller reached external work or delivery")

    run = AgentRunInput([], forbidden, conversation_id=str(original[0]))
    turn_input = TurnInput(run, forbidden, turn_id=str(original[1]), worker_run_id=str(replacement[3]))
    result = asyncio.run(recover_turn(
        turn_input, ReplacedAfterLoad(postgres, 1, messages), replay_read_only={"prometheus_query": forbidden},
    ))
    assert result.status is AgentRunStatus.FAILED and result.error_code == "turn_recovery_owner_lost"

    # The normal delivery seam also rejects an explicit write from the stale claim.
    asyncio.run(repository.deliver(
        [], AgentRunResult(AgentRunStatus.FAILED, error_code="stale"), summary=None, sensitive_processed=False,
    ))
    assert _row(delivery_db, "SELECT status,worker_run_id,error_code,turn_checkpoint FROM turns WHERE id=%s", (original[1],)) == {
        "status": "running", "worker_run_id": latest[3], "error_code": None, "turn_checkpoint": messages,
    }
