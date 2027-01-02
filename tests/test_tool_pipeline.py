from __future__ import annotations

import asyncio
import json

import pytest

from faultlens.investigations import _lifecycle_from_messages
from faultlens.tool_pipeline import (
    AgentToolContext,
    BoundToolPipeline,
    CallState,
    ExecutionMode,
    ToolCall,
    ToolCallHooks,
    ToolHookDecision,
    ToolWalEventKind,
    ToolWalIdentity,
    execute_batch,
    execute_call,
    prepare_model_tool_batch,
    validate_arguments,
)
from faultlens.tool_registry import AgentTool, ToolRegistry, ToolSet


def test_per_call_hook_can_intercept_without_invoking_executor_and_after_hook_observes():
    seen = []
    invoked = []

    async def execute(call):
        invoked.append(call.call_id)
        return {"status": "success"}

    def hook_for(call):
        return ToolCallHooks(
            before=(lambda current: ToolHookDecision.intercept({"status": "denied", "error_code": "policy"})
                    if current.call_id == "blocked" else None),
            after=lambda current: seen.append((current.call_id, current.state, current.result)),
        )

    result = asyncio.run(execute_batch(
        [ToolCall("blocked", "lookup", {}), ToolCall("allowed", "lookup", {})], execute, hooks=hook_for,
    ))
    assert invoked == ["allowed"]
    assert result.calls[0].result == {"status": "denied", "error_code": "policy"}
    assert result.calls[0].state is CallState.COMPLETED
    assert [item[0] for item in seen] == ["blocked", "allowed"]


def test_per_call_hook_failure_is_distinct_and_does_not_run_tool():
    invoked = []

    async def execute(call):
        invoked.append(call.call_id)
        return "unexpected"

    def before(call):
        raise RuntimeError("private hook detail")

    result = asyncio.run(execute_batch(
        [ToolCall("call", "lookup", {})], execute, hooks=ToolCallHooks(before=before),
    ))
    assert invoked == []
    assert result.calls[0].state is CallState.FAILED
    assert result.calls[0].result == {"status": "failed", "error_code": "hook_failed"}


def test_after_hook_failure_preserves_tool_result(caplog):
    async def execute(call):
        return {"status": "success", "value": 1}

    def after(call):
        raise RuntimeError("private observer detail")

    result = asyncio.run(execute_batch(
        [ToolCall("call", "lookup", {})], execute, hooks=ToolCallHooks(after=after),
    ))
    assert result.calls[0].result == {"status": "success", "value": 1}
    assert result.calls[0].state is CallState.COMPLETED
    assert "private observer detail" not in caplog.text
    assert "tool after-hook failed" in caplog.text


def test_bound_selection_denies_unbound_protected_calls_even_if_registered_and_in_scope():
    def unexpected_registry_executor(*args):
        pytest.fail("a registry declaration alone must not dispatch a tool")

    async def read(call: ToolCall):
        return {"content": "scoped original"}

    async def exercise():
        registry = ToolRegistry([
            AgentTool(name, {"function": {"name": name, "parameters": {"type": "object"}}},
                      unexpected_registry_executor)
            for name in ("read_context_message", "http_health_check", "tcp_tls_check", "outside_scope")
        ])
        pipeline = BoundToolPipeline(
            registry, ToolSet("test", frozenset({"read_context_message", "http_health_check", "tcp_tls_check"})),
            {"read_context_message": read, "outside_scope": read},
        )
        assert [schema["function"]["name"] for schema in pipeline.schemas()] == ["read_context_message"]
        for name in ("http_health_check", "tcp_tls_check", "outside_scope"):
            denied = await pipeline.execute(ToolCall("rejected", name, {"authorization_id": "historical"}))
            assert denied.state is CallState.FAILED
            assert denied.result == {"status": "failed", "error_code": "invalid_arguments"}
        allowed = await pipeline.execute(ToolCall("read", "read_context_message", {}))
        assert allowed.state is CallState.COMPLETED
        assert allowed.result == {"content": "scoped original"}

    asyncio.run(exercise())


@pytest.mark.parametrize("raw", ['{"broken",', '["private"]', '{"same":1,"same":2}'])
def test_bound_pipeline_rejects_unreplayable_arguments_before_a_permissive_executor(raw):
    schema = {"function": {"name": "lookup", "parameters": {"type": "object"}}}
    registry = ToolRegistry([AgentTool("lookup", schema, lambda: None, schema_validation=False)])

    async def lookup(call):
        pytest.fail("malformed arguments must not reach the executor even with deferred schema validation")

    pipeline = BoundToolPipeline(registry, ToolSet("test", frozenset({"lookup"})), {"lookup": lookup})
    calls, history = prepare_model_tool_batch([
        {"id": "call-id", "type": "function", "function": {"name": "lookup", "arguments": raw}},
    ], pipeline.execution_mode)
    rejected = asyncio.run(pipeline.execute(calls[0]))
    assert rejected.call_id == "call-id"
    assert rejected.state is CallState.FAILED
    assert rejected.result == {"status": "failed", "error_code": "invalid_arguments"}
    replay_arguments = history[0]["function"]["arguments"]
    assert replay_arguments != raw and json.loads(replay_arguments) == rejected.arguments


def test_tool_context_isolated_per_call_and_contains_only_tool_capabilities():
    seen = []
    contexts = [
        AgentToolContext(
            connections={"tempo": {"url": "https://tempo"}},
            integration_config={"timeout": 3},
            capabilities={"read_trace": True},
        ),
        AgentToolContext(
            connections={"loki": {"url": "https://loki"}},
            integration_config={"timeout": 5},
            capabilities={"query_logs": True},
        ),
    ]
    calls = [ToolCall("context-1", "lookup", {}), ToolCall("context-2", "lookup", {})]
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}, lambda: None,
    )])

    async def execute(call: ToolCall):
        seen.append(call.context)
        return {"status": "success"}

    async def exercise():
        await execute_batch(
            calls, execute, context_factory=lambda call: contexts[int(call.call_id[-1]) - 1],
            registry=registry, toolset=ToolSet("test", frozenset({"lookup"})),
        )

    asyncio.run(exercise())
    assert seen == contexts
    assert seen[0] is not seen[1]
    assert not hasattr(seen[0], "harness")
    assert not hasattr(seen[0], "messages")


def test_bad_context_for_one_tool_is_a_call_failure_not_a_missing_batch():
    events = []
    executed = []
    context = AgentToolContext({}, {}, {})

    def context_for(call):
        if call.call_id == "bad":
            raise RuntimeError("integration details")
        return context

    async def execute(call):
        assert call.context is context
        executed.append(call.call_id)
        return "ok"

    result = asyncio.run(execute_batch(
        [ToolCall("bad", "lookup", {}), ToolCall("good", "lookup", {})],
        execute, context_factory=context_for, wal=events.append,
    ))

    assert events[0].call_ids == ("bad", "good")
    assert executed == ["good"]
    assert result.calls[0].result == {"status": "failed", "error_code": "tool_execution_failed"}
    assert result.calls[1].result == "ok"


def test_tool_wal_emits_one_batch_start_then_running_and_end_per_call():
    events = []
    identity = ToolWalIdentity("conversation-1", "turn-1", 4, "unused", "worker-1")
    calls = [ToolCall("wal-2", "lookup", {"labels": ["api"]}), ToolCall("wal-1", "stats", {})]

    async def execute(call: ToolCall):
        if call.name == "lookup":
            call.arguments["labels"].append("mutated by executor")
        return {"status": "success", "call": call.call_id}

    asyncio.run(execute_batch(
        calls, execute, wal=events.append, wal_identity=identity, assistant_content="Check both sources.",
    ))

    assert [event.kind for event in events] == [
        ToolWalEventKind.START, ToolWalEventKind.RUNNING, ToolWalEventKind.END,
        ToolWalEventKind.RUNNING, ToolWalEventKind.END,
    ]
    assert events[0].assistant_content == "Check both sources."
    assert events[0].call_ids == ("wal-2", "wal-1")
    assert [(spec.call_id, spec.tool_name, spec.arguments) for spec in events[0].calls] == [
        ("wal-2", "lookup", {"labels": ["api"]}), ("wal-1", "stats", {}),
    ]
    assert [event.identity.logical_key for event in events[1:]] == [
        ("conversation-1", "turn-1", 4, "wal-2"),
        ("conversation-1", "turn-1", 4, "wal-2"),
        ("conversation-1", "turn-1", 4, "wal-1"),
        ("conversation-1", "turn-1", 4, "wal-1"),
    ]
    assert [event.state for event in events[1:]] == [
        CallState.RUNNING, CallState.COMPLETED, CallState.RUNNING, CallState.COMPLETED,
    ]
    assert events[2].result == {"status": "success", "call": "wal-2"}
    assert events[1].identity.worker_run_id == "worker-1"


@pytest.mark.parametrize("failed_event", list(ToolWalEventKind))
def test_tool_wal_recorder_failures_are_logged_and_do_not_stop_execution(caplog, failed_event):
    calls = [ToolCall("wal-failure", "lookup", {})]
    executed = []
    attempted = []

    def broken_recorder(event):
        attempted.append(event.kind)
        if event.kind is failed_event:
            raise RuntimeError("private persistence detail: secret parameter")

    async def execute(call: ToolCall):
        executed.append(call.call_id)
        return "ok"

    result = asyncio.run(execute_batch(calls, execute, wal=broken_recorder,
                                       wal_identity=ToolWalIdentity("c", "t", 1, "x")))

    assert result.calls[0].result == "ok"
    assert executed == ["wal-failure"]
    assert attempted == [ToolWalEventKind.START, ToolWalEventKind.RUNNING, ToolWalEventKind.END]
    assert caplog.text.count(f"tool WAL event persistence failed ({failed_event.value})") == 1
    assert "secret parameter" not in caplog.text


def test_tool_wal_snapshot_failure_does_not_change_or_retry_a_completed_call(caplog):
    events = []

    class Result:
        def __deepcopy__(self, memo):
            raise ValueError("result cannot be snapshotted")

    receipt = Result()
    executions = []

    async def execute(call):
        executions.append(call.call_id)
        return receipt

    result = asyncio.run(execute_batch([ToolCall("call", "lookup", {})], execute, wal=events.append))

    assert executions == ["call"]
    assert result.calls[0].state is CallState.COMPLETED
    assert result.calls[0].result is receipt
    assert [event.kind for event in events] == [ToolWalEventKind.START, ToolWalEventKind.RUNNING]
    assert caplog.text.count("tool WAL event persistence failed (end)") == 1


def test_tool_wal_identity_does_not_change_when_worker_run_changes():
    first = ToolWalIdentity("c", "t", 2, "call", "worker-a")
    second = ToolWalIdentity("c", "t", 2, "call", "worker-b")
    assert first.logical_key == second.logical_key == ("c", "t", 2, "call")
    assert first.execution_fence != second.execution_fence


def test_lifecycle_records_snapshot_nested_call_data_at_each_boundary():
    events = []
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}},
        lambda: None,
    )])
    arguments = {"filters": {"service": "api"}}
    result = {"status": "success", "evidence": {"ids": ["evidence-1"]}}
    call = ToolCall("call-snapshot", "lookup", arguments)

    async def execute(_: ToolCall):
        arguments["filters"]["service"] = "mutated-after-admission"
        result["evidence"]["ids"].append("evidence-2")
        return result

    async def exercise():
        await execute_call(
            call, registry, ToolSet("test", frozenset({"lookup"})),
            execute, record=events.append,
        )

    asyncio.run(exercise())

    assert events[0].arguments == {"filters": {"service": "api"}}
    assert events[-1].result == {"status": "success", "evidence": {"ids": ["evidence-1", "evidence-2"]}}
    assert events[-1].result is not result


def test_cancelled_execution_records_unknown_without_failure_envelope():
    events = []
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}},
        lambda: None,
    )])
    call = ToolCall("call-cancelled", "lookup", {})

    async def cancel(_: ToolCall):
        raise asyncio.CancelledError

    async def exercise():
        with pytest.raises(asyncio.CancelledError):
            await execute_call(
                call, registry, ToolSet("test", frozenset({"lookup"})),
                cancel, record=events.append,
            )

    asyncio.run(exercise())

    assert call.state is CallState.UNKNOWN
    assert call.result is None
    assert [event.state for event in events] == [CallState.PENDING, CallState.RUNNING, CallState.UNKNOWN]


def test_deferred_settlement_keeps_call_running_until_domain_boundary_settles_it():
    events = []
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}},
        lambda: None,
    )])
    call = ToolCall("call-deferred-contract", "lookup", {})

    async def exercise():
        await execute_call(
            call, registry, ToolSet("test", frozenset({"lookup"})),
            lambda _: asyncio.sleep(0, result={"status": "success"}),
            record=events.append, defer_settlement=True,
        )

    asyncio.run(exercise())

    assert call.state is CallState.RUNNING
    assert call.result == {"status": "success"}
    assert [event.state for event in events] == [CallState.PENDING, CallState.RUNNING, CallState.RUNNING]


def test_pipeline_validates_schema_before_executor_and_emits_lifecycle():
    events = []
    invoked = []
    schema = {"type": "function", "function": {"name": "lookup", "parameters": {
        "type": "object", "properties": {"count": {"type": "integer"}},
        "required": ["count"], "additionalProperties": False,
    }}}
    registry = ToolRegistry([AgentTool("lookup", schema, lambda **kwargs: invoked.append(kwargs))])
    toolset = ToolSet("test", frozenset({"lookup"}))
    call = ToolCall("call-1", "lookup", {})

    async def exercise():
        await execute_call(call, registry, toolset, lambda c: asyncio.sleep(0), record=events.append)

    asyncio.run(exercise())

    assert call.state is CallState.FAILED
    assert call.result == {"status": "failed", "error_code": "invalid_arguments"}
    assert [event.state for event in events] == [CallState.PENDING, CallState.FAILED]
    assert invoked == []


def test_pipeline_runs_valid_call_and_keeps_exception_private():
    events = []
    registry = ToolRegistry([AgentTool("lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}, lambda: None)])
    call = ToolCall("call-2", "lookup", {})

    async def exercise():
        await execute_call(call, registry, ToolSet("test", frozenset({"lookup"})),
                           lambda _: fail(), record=events.append)

    async def unused():
        pass

    async def fail():
        raise RuntimeError("secret provider response")

    asyncio.run(exercise())

    assert call.state is CallState.FAILED
    assert call.result == {"status": "failed", "error_code": "tool_execution_failed"}
    assert "secret" not in str(call.result)
    assert [event.state for event in events] == [CallState.PENDING, CallState.RUNNING, CallState.FAILED]


def test_pipeline_can_defer_terminal_state_until_domain_result_is_committed():
    events = []
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}, lambda: None,
    )])
    call = ToolCall("call-deferred", "lookup", {})

    async def exercise():
        await execute_call(
            call, registry, ToolSet("test", frozenset({"lookup"})),
            lambda _: asyncio.sleep(0, result={"status": "success"}),
            record=events.append, defer_settlement=True,
        )

    asyncio.run(exercise())
    assert call.state is CallState.RUNNING
    assert call.result == {"status": "success"}
    assert [event.state for event in events] == [CallState.PENDING, CallState.RUNNING, CallState.RUNNING]


def test_failed_and_completed_sibling_results_keep_distinct_lifecycle_states():
    success = {"status": "success", "evidence_ids": ["evidence-1"]}
    failure = {"status": "failed", "error_code": "source_unavailable", "evidence_ids": []}
    messages = [
        {"role": "tool", "tool_call_id": "call-ok", "content": json.dumps(success)},
        {"role": "tool", "tool_call_id": "call-fail", "content": json.dumps(failure)},
    ]
    assert _lifecycle_from_messages(messages, "call-ok") == ("completed", success)
    assert _lifecycle_from_messages(messages, "call-fail") == (
        "failed", {"status": "failed", "error_code": "source_unavailable"},
    )


def test_report_schema_admission_can_defer_business_validation_for_repair():
    schema = {"type": "function", "function": {"name": "submit_report", "parameters": {
        "type": "object", "properties": {"certainty": {"type": "string", "enum": ["conclusive", "inconclusive"]}},
        "additionalProperties": False,
    }}}
    registry = ToolRegistry([AgentTool("submit_report", schema, lambda **_: None, schema_validation=False)])
    validate_arguments(registry, ToolSet("investigation", frozenset({"submit_report"})),
                       "submit_report", {"certainty": "bad"})


def test_schema_validation_enforces_bounds_used_by_rcaeval_toolsets():
    registry = ToolRegistry([AgentTool(
        "metric", {"type": "function", "function": {"name": "metric", "parameters": {"type": "object", "properties": {
            "points": {"type": "integer", "minimum": 1, "maximum": 120},
        }, "required": ["points"], "additionalProperties": False}}}, lambda **_: None,
    )])
    toolset = ToolSet("rcaeval", frozenset({"metric"}))

    validate_arguments(registry, toolset, "metric", {"points": 120})
    for value in (0, 121, True):
        try:
            validate_arguments(registry, toolset, "metric", {"points": value})
        except ValueError:
            pass
        else:
            raise AssertionError("tool schema bounds must be enforced before execution")


def test_batch_splits_contiguous_segments_and_reassembles_model_order():
    started: list[str] = []
    active = 0
    peak = 0

    async def execute(call: ToolCall) -> str:
        nonlocal active, peak
        started.append(call.call_id)
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01 if call.call_id == "concurrent-1" else 0)
        active -= 1
        return f"result-{call.call_id}"

    calls = [
        ToolCall("serial-1", "lookup", {}, ExecutionMode.SERIAL),
        ToolCall("concurrent-1", "lookup", {}, ExecutionMode.CONCURRENT),
        ToolCall("concurrent-2", "lookup", {}, ExecutionMode.CONCURRENT),
        ToolCall("serial-2", "lookup", {}, ExecutionMode.SERIAL),
    ]
    result = asyncio.run(execute_batch(calls, execute, concurrency_limit=2))

    assert [call.call_id for call in result.calls] == ["serial-1", "concurrent-1", "concurrent-2", "serial-2"]
    assert [call.result for call in result.calls] == [
        "result-serial-1", "result-concurrent-1", "result-concurrent-2", "result-serial-2",
    ]
    assert started.index("serial-2") > started.index("concurrent-1")
    assert peak == 2


def test_batch_failure_isolated_from_completed_sibling_and_uses_safe_error_envelope():
    async def execute(call: ToolCall) -> str:
        if call.call_id == "broken":
            raise RuntimeError("provider secret")
        await asyncio.sleep(0)
        return "ok"

    calls = [
        ToolCall("broken", "lookup", {}, ExecutionMode.CONCURRENT),
        ToolCall("healthy", "lookup", {}, ExecutionMode.CONCURRENT),
    ]
    result = asyncio.run(execute_batch(calls, execute, concurrency_limit=2))

    assert result.calls[0].state is CallState.FAILED
    assert result.calls[0].result == {"status": "failed", "error_code": "tool_execution_failed"}
    assert result.calls[0].error is None
    assert result.calls[1].state is CallState.COMPLETED
    assert result.calls[1].result == "ok"


def test_batch_rejects_reserved_conditional_mode_without_running_calls():
    invoked: list[str] = []

    async def execute(call: ToolCall) -> None:
        invoked.append(call.call_id)

    calls = [ToolCall("future", "lookup", {}, ExecutionMode.CONDITIONAL)]
    try:
        asyncio.run(execute_batch(calls, execute))
    except ValueError as exc:
        assert str(exc) == "conditional execution mode is not implemented"
    else:
        raise AssertionError("conditional mode must remain reserved")
    assert invoked == []
    assert calls[0].state is CallState.PENDING


def test_domain_owned_persistence_errors_propagate_with_safe_lifecycle_result():
    events = []
    registry = ToolRegistry([AgentTool(
        "lookup", {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}},
        lambda: None,
    )])
    call = ToolCall("durable-failure", "lookup", {})

    async def fail_persistence(_: ToolCall):
        raise RuntimeError("private persistence details")

    async def exercise():
        with pytest.raises(RuntimeError, match="private persistence details"):
            await execute_call(
                call, registry, ToolSet("test", frozenset({"lookup"})), fail_persistence,
                record=events.append, defer_settlement=True, propagate_executor_errors=True,
            )

    asyncio.run(exercise())
    assert [event.state for event in events] == [CallState.PENDING, CallState.RUNNING, CallState.FAILED]
    assert events[-1].result == {"status": "failed", "error_code": "tool_execution_failed"}
