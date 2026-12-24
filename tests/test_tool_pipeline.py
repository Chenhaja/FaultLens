from __future__ import annotations

import asyncio
import json

from faultlens.investigations import _lifecycle_from_messages
from faultlens.tool_pipeline import CallState, ToolCall, execute_call, validate_arguments
from faultlens.tool_registry import AgentTool, ToolRegistry, ToolSet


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
