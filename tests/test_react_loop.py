from __future__ import annotations

import asyncio

import pytest

from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop
from faultlens.tool_pipeline import AgentToolContext, CallState, ToolWalEventKind


def test_tool_context_reaches_execution_and_failed_end_does_not_lose_the_in_memory_result() -> None:
    contexts = []
    events = []
    messages = []
    context = AgentToolContext({"tempo": {"url": "stub"}}, {}, {})

    async def model(history, tools):
        if not history:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": "Look for a trace.", "tool_calls": [
                    {"id": "c1", "function": {"name": "lookup", "arguments": "{}"}},
                ],
            }}]}
        assert history[-1]["role"] == "tool"
        assert history[-1]["content"] == '{"status": "denied", "error_code": "authorization_required"}'
        return {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "Trace access was denied.",
        }}]}

    async def execute(call):
        contexts.append(call["context"])
        return {"status": "denied", "error_code": "authorization_required"}

    def recorder(event):
        events.append(event)
        if event.kind is ToolWalEventKind.END:
            raise OSError("database down")

    result = asyncio.run(react_loop(AgentRunInput(
        messages, model, tools=[{"name": "lookup"}], execute_tool=execute,
        tool_context_factory=lambda _: context, tool_wal=recorder,
        conversation_id="convo", turn_id="turn", worker_run_id="worker", model_turn_start=3,
    )))

    assert contexts == [context]
    assert result.status is AgentRunStatus.REPORT
    start, running, end = events
    assert start.assistant_content == "Look for a trace."
    assert running.identity.logical_key == end.identity.logical_key == ("convo", "turn", 4, "c1")
    assert end.state is CallState.FAILED
    assert end.result == {"status": "denied", "error_code": "authorization_required"}


def test_tool_result_turn_is_report() -> None:
    async def model(messages, tools):
        if tools:
            return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}]}}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "# Root cause\\nEvidence supports it."}}]}

    async def execute(call):
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=execute)))

    assert result.status is AgentRunStatus.REPORT
    assert result.assistant_content.startswith("# Root cause")


def test_ask_user_returns_question_receipt_and_ends_the_turn() -> None:
    model_calls = 0
    pipeline_calls = []

    async def model(messages, tools):
        nonlocal model_calls
        model_calls += 1
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "content": None,
            "tool_calls": [{"id": "question-call", "function": {
                "name": "ask_user", "arguments": '{"question":"Which cluster?", "missing_information_significance":"It selects the evidence scope."}'
            }}],
        }}]}

    async def execute(call):
        pipeline_calls.append(call)
        return {
            "status": "question",
            "question_id": "question-1",
            "question": call["arguments"]["question"],
            "missing_information_significance": call["arguments"]["missing_information_significance"],
        }

    result = asyncio.run(react_loop(AgentRunInput(
        [], model, tools=[{"name": "ask_user"}], execute_tool=execute,
    )))

    assert result.status is AgentRunStatus.HANDOFF
    assert result.assistant_content == "Which cluster?"
    assert result.question_receipt == {
        "status": "question", "question_id": "question-1", "question": "Which cluster?",
        "missing_information_significance": "It selects the evidence scope.",
    }
    assert model_calls == 1
    assert [call["name"] for call in pipeline_calls] == ["ask_user"]


def test_ask_user_is_a_turn_boundary_even_when_a_running_investigation_exists() -> None:
    calls = []

    async def model(messages, tools):
        calls.append((list(messages), tools))
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": "q", "function": {
                "name": "ask_user", "arguments": '{"question":"Need one detail","missing_information_significance":"scope"}'
            }}],
        }}]}

    async def execute(call):
        return {"status": "question", "question_id": "q1", "question": "Need one detail"}

    result = asyncio.run(react_loop(AgentRunInput(
        [{"role": "user", "content": "Continue the running investigation"}], model,
        tools=[{"name": "ask_user"}], execute_tool=execute,
    )))

    assert result.status is AgentRunStatus.HANDOFF
    assert result.assistant_content == "Need one detail"
    assert len(calls) == 1
    assert calls[0][0][0]["content"] == "Continue the running investigation"


def test_react_loop_uses_at_most_30_model_turns_and_has_no_investigation_budget() -> None:
    calls = 0

    async def model(messages, tools):
        nonlocal calls
        calls += 1
        if not tools:
            return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "done"}}]}
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": f"c-{calls}", "function": {
                "name": "lookup", "arguments": "{}"
            }}],
        }}]}

    async def execute(call):
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput(
        [], model, tools=[{"name": "lookup"}], execute_tool=execute,
    )))

    assert result.status is AgentRunStatus.REPORT
    assert result.error_code is None
    assert calls == 30


def test_empty_report_gets_one_tools_disabled_handoff_request() -> None:
    calls = []

    async def model(messages, tools):
        calls.append(tools)
        content = "" if len(calls) == 1 else "Continue from the collected evidence."
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.HANDOFF
    assert result.assistant_content == "Continue from the collected evidence."
    assert calls == [None, []]



def test_no_tool_answer_is_none_result() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Hello"}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.NONE
    assert result.assistant_content == "Hello"


def test_empty_handoff_fails_without_another_retry() -> None:
    calls = 0

    async def model(messages, tools):
        nonlocal calls
        calls += 1
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": ""}}]}

    result = asyncio.run(react_loop(AgentRunInput([], model)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "handoff_failed"
    assert result.failure_message == "本轮调查未能生成可交付的报告或交接。调查尚未完成，可根据现有结果继续处理。"
    assert result.failure_notice == result.failure_message
    assert result.assistant_content == ""
    assert calls == 2


def test_failed_thirtieth_round_and_compensation_deliver_iteration_limit_notice() -> None:
    tools = [{"name": "lookup"}]
    requests = []
    executed = []

    async def model(messages, request_tools):
        requests.append(request_tools)
        if len(requests) < 30:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "tool_calls": [{"id": f"lookup-{len(requests)}", "function": {
                    "name": "lookup", "arguments": "{}",
                }}],
            }}]}
        finish, content = ("length", "partial report") if len(requests) == 30 else ("stop", "")
        return {"choices": [{"finish_reason": finish, "message": {"role": "assistant", "content": content}}]}

    async def execute(call):
        executed.append(call["id"])
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=tools, execute_tool=execute)))

    assert requests == [tools] * 29 + [[], []]
    assert len(executed) == 29
    assert (result.status, result.error_code, result.model_turn) == (AgentRunStatus.FAILED, "handoff_failed", 30)
    assert result.report == result.assistant_content == ""
    assert result.model_response is None
    assert result.failure_message == "调查已达到最大迭代次数，无法继续执行工具。当前调查尚未完成，请根据已有结果继续处理。"
    assert result.failure_notice == result.failure_message


def test_turn_cancellation_propagates_without_fabricating_result() -> None:
    async def cancelled_model(messages, tools):
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(react_loop(AgentRunInput([], cancelled_model)))


def test_tool_execution_failure_is_failed_turn_not_investigation_transition() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}]}}]}

    async def unavailable(call):
        raise OSError("tool unavailable")

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=unavailable)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "turn_execution_failed"


def test_partial_tool_batch_keeps_successful_sibling_messages_before_failing_turn() -> None:
    async def model(messages, tools):
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [
            {"id": "failed-call", "function": {"name": "lookup", "arguments": "{}"}},
            {"id": "successful-call", "function": {"name": "lookup", "arguments": "{}"}},
        ]}}]}

    async def execute(call):
        if call["id"] == "failed-call":
            raise RuntimeError("fixture failure")
        return {"status": "success", "value": "independent result"}

    messages: list[dict[str, object]] = []
    result = asyncio.run(react_loop(AgentRunInput(
        messages, model, tools=[{"name": "lookup"}], execute_tool=execute,
    )))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "turn_execution_failed"
    tool_messages = [item for item in messages if item.get("role") == "tool"]
    assert [item["tool_call_id"] for item in tool_messages] == ["failed-call", "successful-call"]
    assert '"error_code": "tool_execution_failed"' in str(tool_messages[0]["content"])
    assert '"value": "independent result"' in str(tool_messages[1]["content"])


@pytest.mark.parametrize("control_only", [False, True], ids=["investigation", "control-only"])
def test_assistant_prose_converges_with_tools_closed_on_thirtieth_model_turn(control_only: bool) -> None:
    requests = []
    executions = []

    async def model(messages, tools):
        requests.append(tools)
        if len(requests) < 30:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "tool_calls": [{"id": str(len(requests)), "function": {"name": "lookup", "arguments": "{}"}}],
            }}]}
        guidance = next(message["content"] for message in messages if message["role"] == "system")
        assert "Tools are unavailable" in guidance
        assert ("final answer" if control_only else "final investigation report") in guidance
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Final assistant text"}}]}

    async def execute(call):
        executions.append(call)
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput(
        [], model, tools=[{"name": "lookup"}], execute_tool=execute,
        non_investigative_tools=frozenset({"lookup"}) if control_only else frozenset(),
    )))

    assert result.status is (AgentRunStatus.NONE if control_only else AgentRunStatus.REPORT)
    assert result.report == "Final assistant text"
    assert result.assistant_content == result.report
    assert len(requests) == 30
    assert all(requests[index] == [{"name": "lookup"}] for index in range(29))
    assert requests[-1] == []
    assert len(executions) == 29


@pytest.mark.parametrize("finish", ["tool_calls", "function_call"])
def test_tools_returned_when_tools_are_disabled_are_protocol_errors_without_execution(finish: str) -> None:
    requested = []
    executed = []

    async def model(messages, tools):
        requested.append(tools)
        message = {"role": "assistant"}
        if finish == "tool_calls":
            message["tool_calls"] = [{"id": "bad", "function": {"name": "lookup", "arguments": "{}"}}]
        return {"choices": [{"finish_reason": finish, "message": message}]}

    async def execute(call):
        executed.append(call)

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=execute, max_model_turns=1)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "tools_returned_when_disabled"
    assert result.failure_notice is result.failure_message is None
    assert requested == [[]]
    assert executed == []


def test_truncated_final_report_gets_one_successful_handoff() -> None:
    requests = []

    async def model(messages, tools):
        requests.append(tools)
        if len(requests) == 1:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}],
            }}]}
        if len(requests) == 2:
            return {"choices": [{"finish_reason": "length", "message": {"role": "assistant", "content": "partial"}}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "handoff report"}}]}

    async def execute(call):
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=execute)))

    assert result.status is AgentRunStatus.HANDOFF
    assert result.report == "handoff report"
    assert requests == [[{"name": "lookup"}], [{"name": "lookup"}], []]


def test_unavailable_handoff_is_failed_and_never_retried() -> None:
    calls = []

    async def model(messages, tools):
        calls.append(tools)
        if len(calls) == 1:
            return {"choices": [{"finish_reason": "tool_calls", "message": {
                "role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "lookup", "arguments": "{}"}}],
            }}]}
        return {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{"id": "bad", "function": {"name": "lookup", "arguments": "{}"}}],
        }}]}

    async def execute(call):
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput([], model, tools=[{"name": "lookup"}], execute_tool=execute, max_model_turns=2)))

    assert result.status is AgentRunStatus.FAILED
    assert result.error_code == "tools_returned_when_disabled"
    assert calls == [[{"name": "lookup"}], []]
