import asyncio
from faultlens.tool_pipeline import CallState, ExecutionMode, ToolCall, execute_batch


def test_batch_preserves_order_and_partial_failures():
    async def executor(call):
        await asyncio.sleep(0)
        if call.name == "bad": raise RuntimeError("nope")
        return call.name
    async def run():
        return await execute_batch([
            ToolCall("1", "a", {}, ExecutionMode.CONCURRENT),
            ToolCall("2", "bad", {}, ExecutionMode.CONCURRENT),
            ToolCall("3", "c", {}, ExecutionMode.SERIAL),
        ], executor, concurrency_limit=2)
    result = asyncio.run(run())
    assert [c.call_id for c in result.calls] == ["1", "2", "3"]
    assert result.calls[0].state is CallState.COMPLETED
    assert result.calls[1].state is CallState.FAILED
    assert result.calls[2].result == "c"
