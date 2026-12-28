from __future__ import annotations

import asyncio

from faultlens.harness import Checkpoint, TurnInput, recover_turn
from faultlens.recovery import (
    UNKNOWN_PROBE_MESSAGE,
    RecoveryCall,
    RecoveryDecision,
    checkpoint_tool_calls,
    reconcile_call,
)
from faultlens.react_loop import AgentRunInput, AgentRunStatus


def test_recovery_reuses_saved_result_by_logical_call_identity() -> None:
    call = RecoveryCall("c1", "lookup", {"query": "up"}, readonly=True)
    decision = reconcile_call(
        call,
        wal_states={"c1": "running"},
        domain_results={("lookup", '{"query":"up"}'): {"status": "success", "value": 1}},
    )
    assert decision.action is RecoveryDecision.REUSE
    assert decision.result == {"status": "success", "value": 1}


def test_recovery_rereads_uncertain_read_only_call_once() -> None:
    call = RecoveryCall("c1", "lookup", {"query": "up"}, readonly=True)
    decision = reconcile_call(call, wal_states={"c1": "running"}, rereads_used=0)
    assert decision.action is RecoveryDecision.REREAD
    assert reconcile_call(call, wal_states={"c1": "running"}, rereads_used=1).action is RecoveryDecision.UNKNOWN



def test_checkpoint_recovery_extracts_latest_batch_and_distinguishes_read_only_tools() -> None:
    messages = [{"role": "assistant", "tool_calls": [{
        "id": "query", "function": {"name": "prometheus_query", "arguments": '{"query":"up"}'},
    }, {"id": "probe", "function": {"name": "tcp_tls_check", "arguments": "{}"}}]}]
    decisions = __import__("faultlens.recovery", fromlist=["reconcile_checkpoint"]).reconcile_checkpoint(
        messages, readonly_tools={"prometheus_query"}, probe_tools={"tcp_tls_check"},
    )
    assert [call.call_id for call, _ in decisions] == ["query", "probe"]
    assert decisions[0][1].action is RecoveryDecision.REREAD
    assert decisions[1][1].result["message"] == UNKNOWN_PROBE_MESSAGE


def test_recover_turn_loads_checkpoint_once_and_delivers_through_normal_gate() -> None:
    loads = 0
    delivered = []
    executed = []

    async def load() -> Checkpoint:
        nonlocal loads
        loads += 1
        return Checkpoint("session-1", "turn-1", [{"role": "user", "content": "continue"}], 1)

    async def model(messages, tools):
        assert messages == [{"role": "user", "content": "continue"}, {"role": "tool", "tool_call_id": "c1", "content": '{"status": "success"}'}]
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "continued"}}]}

    async def execute(call):
        executed.append(call)
        return {"status": "success"}

    async def deliver(messages, result):
        delivered.append((messages, result))

    result = asyncio.run(recover_turn(
        TurnInput(AgentRunInput([], model, execute_tool=execute), deliver, turn_id="turn-1"),
        load,
        recovery_calls=[RecoveryCall("c1", "lookup", {})],
        saved_results={("lookup", "{}"): {"status": "success"}},
    ))
    assert result.status is AgentRunStatus.REPORT
    assert result.report == "continued"
    assert loads == 1
    assert executed == []
    assert delivered[0][0][-1]["content"] == "continued"
