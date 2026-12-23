from __future__ import annotations

import asyncio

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
