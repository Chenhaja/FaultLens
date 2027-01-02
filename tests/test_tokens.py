"""完整请求、固定工件和 HTTP 门禁的公开边界验收。"""
from copy import deepcopy
from pathlib import Path
import os
import socket
from typing import Any

import pytest
import asyncio
import httpx
from faultlens.config import Settings
from faultlens.model import complete, ModelFailure

from faultlens.prepare_tokenizer import prepare_tokenizer
from faultlens.tokens import load_tokenizer

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(ROOT / ".local" / "deepseek-v41")))


def text_request(messages: list[dict[str, Any]], thinking: str = "disabled") -> dict[str, Any]:
    """创建纯文本最小完整请求。

    Args:
        messages: 合成历史。
        thinking: 显式模式。

    Returns:
        完整请求。
    """
    return {"model": "deepseek-flash", "messages": messages, "tools": [],
            "stream": True, "thinking": {"type": thinking}, "max_tokens": 128}


def tool_request() -> dict[str, Any]:
    """构造固定第一方离线 golden 的完整合成请求。

    Returns:
        不含真实数据和凭证的请求。
    """
    return {"model": "deepseek-flash", "stream": True, "max_tokens": 128,
            "thinking": {"type": "enabled"}, "tool_choice": "auto",
            "tools": [{"type": "function", "function": {"name": "lookup", "description": "Read service status.",
                "parameters": {"type": "object", "properties": {"service": {"type": "string", "description": "Service name"}},
                               "required": ["service"], "additionalProperties": False}}}],
            "messages": [{"role": "system", "content": "You are a diagnostic assistant."},
                         {"role": "user", "content": "Check service api."},
                         {"role": "assistant", "content": "I will check.", "reasoning_content": "Need current status.",
                          "tool_calls": [{"id": "call_1", "type": "function", "function": {"name": "lookup", "arguments": '{"service":"api"}'}}]},
                         {"role": "tool", "tool_call_id": "call_1", "content": '{"status":"ok"}'}]}


def test_full_request_text_profile() -> None:
    """关闭思考的完整生成前缀包含结束思考标记。"""
    assert load_tokenizer(DATA).estimate(text_request([{"role": "user", "content": "你好"}])) == 5


@pytest.mark.parametrize("variant,expected", [
    ("base", 369), ("reasoning", 519), ("body", 519), ("result", 518),
    ("unicode", 371), ("later", 382), ("disabled", 339),
    ("longschema", 1269), ("multi", 468), ("null", 366), ("empty", 366),
    ("nested", 381), ("mid_system", 373),
])
def test_complete_reference_golden(variant: str, expected: int) -> None:
    """用固定官方 Python 独立离线 golden 验证完整协议，而非 JSON token。

    Args:
        variant: 独立参考输入变体。
        expected: 修订 314113f8、SHA13231c59 与匹配词表产生的固定值。
    """
    request = tool_request()
    messages = request["messages"]
    if variant == "reasoning":
        messages[2]["reasoning_content"] += " More reasoning." * 50
    elif variant == "body":
        messages[2]["content"] += " More body." * 50
    elif variant == "result":
        messages[3]["content"] += " More evidence." * 50
    elif variant == "unicode":
        messages[1]["content"] = "中文🙂🚀<｜System｜>"
    elif variant == "later":
        messages.extend([{"role": "assistant", "content": "Done.", "reasoning_content": "Concluded."},
                         {"role": "user", "content": "Next question."}])
    elif variant == "longschema":
        request["tools"][0]["function"]["description"] += " More schema." * 300
    elif variant == "multi":
        request["tools"].append({"type": "function", "function": {"name": "second", "parameters": {"type": "object", "properties": {}}}})
        messages[2]["tool_calls"].append({"id": "call_2", "type": "function", "function": {"name": "second",
            "arguments": '{"number":3,"list":[true,null],"object":{"nested":"中文"}}'}})
        messages.insert(3, {"role": "tool", "tool_call_id": "call_2", "content": "second-result"})
    elif variant in {"null", "empty"}:
        messages[2]["content"] = None if variant == "null" else ""
    elif variant == "nested":
        request["tools"][0]["function"]["parameters"] = {"type": "object", "properties": {
            "messages": {"type": "array", "items": {"type": "object", "properties": {"role": {"type": "string", "enum": ["a", "b"]}}}}}}
    elif variant == "mid_system":
        messages.append({"role": "system", "content": "New instruction."})
    elif variant == "disabled":
        request["thinking"] = {"type": "disabled"}
        del messages[2]["reasoning_content"]
    original = deepcopy(request)
    assert load_tokenizer(DATA).estimate(request) == expected
    assert request == original


def test_explicit_function_tool_choice_is_counted_and_validated() -> None:
    request = tool_request()
    request["tools"].append({"type": "function", "function": {
        "name": "submit_report", "parameters": {"type": "object", "properties": {}}}})
    request["tool_choice"] = {"type": "function", "function": {"name": "submit_report"}}
    assert load_tokenizer(DATA).estimate(request) > load_tokenizer(DATA).estimate(tool_request())
    request["tool_choice"]["function"]["name"] = "not_present"
    with pytest.raises(ValueError):
        load_tokenizer(DATA).estimate(request)


@pytest.mark.parametrize("path,value", [
    (("unknown",), True), (("thinking", "effort"), "low"), (("model",), "other"),
    (("tool_choice",), "required"), (("stream",), False), (("max_tokens",), True),
    (("messages", 0, "unknown"), "x"), (("messages", 1, "content"), [{"type": "image_url"}]),
    (("messages", 2, "tool_calls", 0, "namespace"), "x"),
    (("messages", 2, "tool_calls", 0, "function", "arguments"), "{broken}"),
    (("messages", 2, "tool_calls", 0, "function", "arguments"), "[]"),
    (("messages", 2, "tool_calls", 0, "function", "arguments"), '{"x":NaN}'),
    (("messages", 2, "tool_calls", 0, "function", "arguments"), '{"x":1,"x":2}'),
    (("messages", 2, "tool_calls", 0, "function", "name"), "bad name"),
    (("messages", 3, "tool_call_id"), "orphan"),
    (("tools", 0, "extra"), True), (("tools", 0, "function", "strict"), True),
    (("tools", 0, "function", "parameters", "$ref"), "other"),
    (("thinking", "type"), "disabled"),
])
def test_unknown_or_invalid_profile_rejected(path: tuple[Any, ...], value: Any) -> None:
    """未知层级字段、非法 JSON、图片和模式混用必须明确失败。

    Args:
        path: 受控请求中待破坏的路径。
        value: 不支持的合成值。
    """
    request = tool_request()
    parent = request
    for key in path[:-1]:
        parent = parent[key]
    parent[path[-1]] = value
    with pytest.raises(ValueError, match="纯文本"):
        load_tokenizer(DATA).estimate(request)


@pytest.mark.parametrize("over", [False, True])
def test_complete_tools_exact_budget_http_gate(monkeypatch: pytest.MonkeyPatch, over: bool) -> None:
    """完整工具历史恰好预算发送一次，超一不发 HTTP 且不改输入。

    Args:
        monkeypatch: 替换唯一外部 HTTP 边界。
        over: 是否比本地估算加 reserve 少一个额度。
    """
    request = tool_request()
    original = deepcopy(request)
    settings = Settings(dsn="postgresql://localhost/test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="enabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=65536, max_input_tokens=369 + 32 - int(over),
        max_output_tokens=128, model_context_tokens=2048, token_reserve=32, token_counter=load_tokenizer(DATA),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728)
    received = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        """外部 HTTP 替身只返回模型正式产物，不执行业务工具。"""
        import json
        received.append(json.loads(http_request.content))
        chunk = {"choices": [{"index": 0, "delta": {"role": "assistant", "content": "agent-result"}, "finish_reason": "stop"}]}
        wire = ("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode()
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(wire))

    original_client = httpx.AsyncClient

    def client(**kwargs: Any) -> httpx.AsyncClient:
        """只注入外部 HTTP 替身。"""
        return original_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client)
    if over:
        with pytest.raises(ModelFailure, match="input_token_limit"):
            asyncio.run(complete(settings, request["messages"], tools=request["tools"]))
        assert received == []
    else:
        result = asyncio.run(complete(settings, request["messages"], tools=request["tools"]))
        assert result["choices"][0]["message"]["content"] == "agent-result"
        assert received == [original]
    assert request == original


@pytest.mark.parametrize("broken", [False, True])
def test_offline_prepare_whitelist_and_bad_sha(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broken: bool) -> None:
    """离线准备只写固定数据；错摘要无联网且不创建目标。

    Args:
        tmp_path: 临时目录。
        monkeypatch: 禁止任何网络连接。
        broken: 是否破坏词表摘要。
    """
    def denied(*args: Any, **kwargs: Any) -> None:
        """任何联网尝试都使测试失败。"""
        pytest.fail("离线工件路径不得联网")

    monkeypatch.setattr(socket.socket, "connect", denied)
    source = tmp_path / "source"
    source.mkdir()
    (source / "tokenizer.json").write_bytes(b"badsha" if broken else (DATA / "tokenizer.json").read_bytes())
    (source / "remote.py").write_text("raise RuntimeError('must not execute')", encoding="utf-8")
    destination = tmp_path / "prepared"
    if broken:
        with pytest.raises(ValueError, match="摘要"):
            prepare_tokenizer(destination, source)
        assert not destination.exists()
        with pytest.raises(ValueError, match="摘要"):
            load_tokenizer(source)
    else:
        prepare_tokenizer(destination, source)
        assert sorted(path.name for path in destination.iterdir()) == ["tokenizer.json"]
        assert load_tokenizer(destination).estimate(tool_request()) == 369
    with pytest.raises(ValueError, match="缺少"):
        load_tokenizer(tmp_path / "missing")


@pytest.mark.parametrize("broken", ["missing_result", "duplicate_call", "duplicate_result", "missing_reasoning", "orphan"])
def test_history_integrity_fail_fast(broken: str) -> None:
    """完整工具历史可估算，单独破坏协议关系后必须失败。

    Args:
        broken: 待破坏的协议关系。
    """
    request = tool_request()
    tokenizer = load_tokenizer(DATA)
    assert tokenizer.estimate(request) == 369

    if broken == "missing_result":
        request["messages"].pop()
    elif broken == "duplicate_call":
        request["messages"][2]["tool_calls"].append(deepcopy(request["messages"][2]["tool_calls"][0]))
    elif broken == "duplicate_result":
        request["messages"].append(deepcopy(request["messages"][3]))
    elif broken == "missing_reasoning":
        del request["messages"][2]["reasoning_content"]
    elif broken == "orphan":
        request["messages"] = [request["messages"][3]]

    with pytest.raises(ValueError, match="纯文本"):
        tokenizer.estimate(request)


def test_historical_tool_call_does_not_reenable_tool_schema() -> None:
    """当前不可用的历史工具调用仍可计量，但不会把旧工具重新加入当前 schema。"""
    from faultlens.investigations import REPORT_INSTRUCTIONS, SUBMIT_REPORT_TOOL

    request = {
        "model": "deepseek-flash", "tools": [SUBMIT_REPORT_TOOL], "tool_choice": "auto",
        "stream": True, "thinking": {"type": "disabled"}, "max_tokens": 128,
        "messages": [
            {"role": "system", "content": REPORT_INSTRUCTIONS},
            {"role": "user", "content": "服务问题"},
            {"role": "assistant", "content": None, "tool_calls": [{
                "id": "create-1", "type": "function", "function": {
                    "name": "create_investigation", "arguments": '{"question":"慢","scope":"未知"}'
                },
            }]},
            {"role": "tool", "tool_call_id": "create-1", "content": "调查已排队"},
        ],
    }
    assert load_tokenizer(DATA).estimate(request) > 0
    assert request["tools"] == [SUBMIT_REPORT_TOOL]


@pytest.mark.parametrize("variant", [
    "mixed", "null", "empty", "nonstring", "role", "missing_id", "duplicate_id",
    "bad_json", "array_json", "missing_calls", "refusal", "length", "stop_tools", "truncated", "nul",
])
def test_complete_preserves_text_with_streamed_tool_call(monkeypatch: pytest.MonkeyPatch, variant: str) -> None:
    """完整 HTTP/SSE 工具响应保留说明文本和分段调用，不将文本当作报告。"""
    import json

    request = tool_request()
    settings = Settings(dsn="postgresql://localhost/faultlens_test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="enabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=65536, max_input_tokens=4096,
        max_output_tokens=128, model_context_tokens=8192, token_reserve=32, token_counter=load_tokenizer(DATA),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728)
    expected_message = {"role": "assistant", "content": "I will check logs.", "reasoning_content": "Need status.",
        "tool_calls": [{"id": "logs-1", "type": "function", "function": {"name": "lookup", "arguments": '{"service":"api"}'}}]}
    chunks = [
        {"choices": [{"index": 0, "delta": {"role": "assistant", "content": "I will ", "reasoning_content": "Need status."}, "finish_reason": None}]},
        {"choices": [{"index": 0, "delta": {"content": "check logs.", "tool_calls": [{"index": 0, "id": "logs-1", "type": "function", "function": {"name": "look", "arguments": '{"service":'}}]}, "finish_reason": None}]},
        {"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "function": {"name": "up", "arguments": '"api"}'}}]}, "finish_reason": "tool_calls"}]},
    ]
    from faultlens.model import validate_response
    from test_conversation_http import stream_reply

    response = {"choices": [{"finish_reason": "tool_calls", "message": expected_message}]}
    call = expected_message["tool_calls"][0]
    if variant in {"null", "empty", "nonstring", "nul"}:
        expected_message["content"] = {"null": None, "empty": "", "nonstring": ["text"], "nul": "bad\x00text"}[variant]
    elif variant == "role":
        expected_message["role"] = "user"
    elif variant == "missing_id":
        del call["id"]
    elif variant == "duplicate_id":
        expected_message["tool_calls"].append(deepcopy(call))
    elif variant in {"bad_json", "array_json"}:
        call["function"]["arguments"] = "{" if variant == "bad_json" else "[]"
    elif variant == "missing_calls":
        del expected_message["tool_calls"]
    elif variant == "refusal":
        expected_message["refusal"] = "refused"
    elif variant in {"length", "stop_tools"}:
        response["choices"][0]["finish_reason"] = "length" if variant == "length" else "stop"
    valid = variant in {"mixed", "null", "empty"}
    # Validate the complete nonstream object too; complete() intentionally accepts only SSE HTTP.
    if valid or variant == "truncated":
        assert validate_response(deepcopy(response)) == response
    else:
        with pytest.raises(ModelFailure, match="invalid_model_response"):
            validate_response(deepcopy(response))
    wire = ("".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks) + "data: [DONE]\n\n").encode()
    if variant != "mixed":
        # Unlike the shared product fixture, retain invalid content types on the wire.
        delta = deepcopy(expected_message)
        if "tool_calls" in delta:
            delta["tool_calls"] = [{"index": index, **item} for index, item in enumerate(delta["tool_calls"])]
        chunk = {"choices": [{"index": 0, "delta": delta, "finish_reason": response["choices"][0]["finish_reason"]}]}
        wire = ("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode()
    if variant == "truncated":
        wire = stream_reply(response).removesuffix(b"data: [DONE]\n\n")
    received = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        received.append(json.loads(http_request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(wire))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(transport=httpx.MockTransport(handler), **kwargs))
    if valid:
        result = asyncio.run(complete(settings, request["messages"], tools=request["tools"]))
        # SSE null content is represented by an absent field; no text is discarded.
        if variant == "null":
            del expected_message["content"]
        assert result["choices"] == [{"finish_reason": "tool_calls", "message": expected_message}]
    else:
        reasons = {
            "nonstring": "message_structure", "role": "message_structure",
            "missing_id": "tool_structure", "duplicate_id": "tool_structure",
            "bad_json": "tool_arguments", "array_json": "tool_arguments",
            "missing_calls": "tool_structure", "refusal": "unsupported_delta",
            "length": "finish_reason", "stop_tools": "tool_structure",
            "truncated": "sse_framing", "nul": "unsafe_text",
        }
        with pytest.raises(ModelFailure, match="^invalid_model_response$") as failure:
            asyncio.run(complete(settings, request["messages"], tools=request["tools"]))
        assert failure.value.diagnostics["parse_reason"] == reasons[variant]
        assert failure.value.diagnostics["failure_stage"] == "sse_assembly"
    assert received == [request]


@pytest.fixture
def react_model_stub(monkeypatch: pytest.MonkeyPatch):
    """Use the real model request path with only the external SSE transport replaced."""
    import json
    from faultlens.context.report_request import project_no_tool_request
    from faultlens.llm.response import prepare_turn_response
    from faultlens.safety import SensitivePolicy

    settings = Settings(
        dsn="postgresql://localhost/faultlens_test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="disabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=65536, max_input_tokens=4096,
        max_output_tokens=128, model_context_tokens=8192, token_reserve=32, token_counter=load_tokenizer(DATA),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )
    policy = SensitivePolicy(settings)
    replies = []
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(replies.pop(0)))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(transport=httpx.MockTransport(handler), **kwargs))

    async def model(messages, tools):
        wire_messages = project_no_tool_request(messages) if tools == [] else messages
        response = await complete(settings, wire_messages, tools=tools)
        return prepare_turn_response(policy, response)[0]

    return model, requests, replies


@pytest.mark.parametrize("finish", ["stop", "tool_calls", "function_call"])
def test_final_report_with_forbidden_streamed_tool_call_never_executes_or_compensates(react_model_stub, finish: str) -> None:
    from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop
    from test_conversation_http import stream_reply

    model, requests, replies = react_model_stub
    # Legacy function_call can be signalled by the stop reason alone.
    message: dict[str, Any] = {"role": "assistant", "content": "Not a report."}
    if finish != "function_call":
        message["tool_calls"] = [{
            "id": "forbidden", "type": "function", "function": {"name": "lookup", "arguments": "{}"},
        }]
    replies.extend([
        stream_reply({"choices": [{"finish_reason": finish, "message": message}]}),
        stream_reply({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "Unexpected compensation.",
        }}]}),
    ])
    executed = []

    async def execute(call):
        executed.append(call)
        return {"status": "success"}

    result = asyncio.run(react_loop(AgentRunInput(
        [{"role": "user", "content": "Finish the investigation."}], model,
        tools=tool_request()["tools"], execute_tool=execute, model_turn_start=29,
    )))

    assert [(request["tools"], request["max_tokens"]) for request in requests] == [([], 128)]
    assert executed == []
    assert (result.status, result.error_code, result.report, result.model_turn) == (
        AgentRunStatus.FAILED, "tools_returned_when_disabled", "", 30,
    )


@pytest.mark.parametrize(("finish", "content"), [
    pytest.param("length", "The preliminary evidence suggests", id="length"),
    pytest.param("max_tokens", "The preliminary evidence suggests", id="max_tokens"),
    pytest.param("stop", "", id="empty-stop"),
])
def test_early_undeliverable_report_after_tool_work_gets_one_tools_disabled_handoff(
    react_model_stub, finish: str, content: str,
) -> None:
    import json
    from faultlens.prompt import request_context_message
    from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop
    from test_conversation_http import stream_reply

    model, requests, replies = react_model_stub
    replies.extend([
        stream_reply({"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant", "tool_calls": [{
                "id": "check-api", "type": "function", "function": {"name": "lookup", "arguments": '{"service":"api"}'},
            }],
        }}]}),
        stream_reply({"choices": [{"finish_reason": finish, "message": {
            "role": "assistant", "content": content,
        }}]}),
        stream_reply({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "The API returned 503. Check upstream health next.",
        }}]}),
    ])
    executed = []

    async def execute(call):
        executed.append(call["id"])
        return {"status": "success", "http_status": 503}

    tools = tool_request()["tools"]
    result = asyncio.run(react_loop(AgentRunInput(
        [request_context_message([]), {"role": "user", "content": "Investigate API errors."}],
        model, tools=tools, execute_tool=execute,
    )))

    assert [(request["tools"], request["max_tokens"]) for request in requests] == [(tools, 128), (tools, 128), ([], 128)]
    assert executed == ["check-api"]
    assert "brief handoff" in requests[-1]["messages"][0]["content"]
    envelope = json.loads(requests[-1]["messages"][1]["content"])
    assert envelope["items"][0]["kind"] == "turn_tool_history"
    assert json.loads(envelope["items"][0]["data"][-1]["content"])["http_status"] == 503
    assert all("preliminary evidence" not in message["content"] for message in requests[-1]["messages"])
    assert (result.status, result.report, result.model_turn) == (
        AgentRunStatus.HANDOFF, "The API returned 503. Check upstream health next.", 2,
    )


@pytest.mark.parametrize("first_reply", [
    pytest.param(b"data: not-json\n\ndata: [DONE]\n\n", id="malformed-sse"),
    pytest.param(b'data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"Unfinished"},'
                 b'"finish_reason":"length"}]}\n\ndata: [DONE]\n\n', id="truncated-ordinary-prose"),
])
def test_undeliverable_ordinary_no_tool_answer_does_not_compensate(react_model_stub, first_reply: bytes) -> None:
    from faultlens.react_loop import AgentRunInput, AgentRunStatus, react_loop

    model, requests, replies = react_model_stub
    replies.append(first_reply)
    result = asyncio.run(react_loop(AgentRunInput(
        [{"role": "user", "content": "Hello"}], model, tools=[],
    )))

    assert [(request["tools"], request["max_tokens"]) for request in requests] == [([], 128)]
    assert (result.status, result.error_code, result.report, result.model_turn) == (
        AgentRunStatus.FAILED, "invalid_model_response", "", 1,
    )


@pytest.mark.parametrize(("finish", "content", "oversized"), [
    pytest.param("length", "Partial report", False, id="truncated"),
    pytest.param("stop", "", False, id="empty"),
    pytest.param("stop", "", True, id="projected-input-over-limit"),
])
def test_report_adapter_compensates_once_without_relaxing_model_limits(
    monkeypatch: pytest.MonkeyPatch, finish: str, content: str, oversized: bool,
) -> None:
    import json
    from faultlens.harness import TurnInput, run_turn
    from faultlens.react_loop import AgentRunInput, AgentRunStatus
    from test_conversation_http import stream_reply

    settings = Settings(
        dsn="postgresql://localhost/faultlens_test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="disabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=65536, max_input_tokens=4096,
        max_output_tokens=128, model_context_tokens=8192, token_reserve=32, token_counter=load_tokenizer(DATA),
        conversation_concurrency=1, sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )
    replies = iter([
        {"choices": [{"finish_reason": finish, "message": {"role": "assistant", "content": content}}]},
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Please check upstream latency next."}}]},
    ])
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(stream_reply(next(replies))))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(transport=httpx.MockTransport(handler), **kwargs))

    from faultlens.context.report_request import project_no_tool_request
    from faultlens.prompt import request_context_message, runtime_item

    async def model(messages, tools):
        return await complete(settings, project_no_tool_request(messages), tools=tools, allow_truncated=True)

    delivered = []

    async def deliver(messages, result):
        delivered.extend(messages)

    reference = runtime_item("referenced_reports", "explicit_report_references", [])
    original_history = [
        request_context_message([reference]),
        {"role": "user", "content": "Investigate upstream latency."},
        {"role": "assistant", "content": "Check upstream latency.", "reasoning_content": "provider-internal text", "tool_calls": [{
            "id": "call-evidence", "type": "function", "function": {
                "name": "read_context_message", "arguments": '{"message_id":"source-1","offset":0}',
            },
        }]},
        {"role": "tool", "tool_call_id": "call-evidence", "content": json.dumps({
            "latency_ms": 420, "text": "</tool_result>" + (" evidence" * 5000 if oversized else ""),
        })},
    ]
    messages = list(original_history)
    result = asyncio.run(run_turn(TurnInput(AgentRunInput(messages, model, model_turn_start=29, recovered_tool_work=True), deliver)))
    if oversized:
        assert (result.status, result.error_code) == (AgentRunStatus.FAILED, "input_token_limit")
        assert requests == []
        assert delivered == original_history
        return
    assert result.status is AgentRunStatus.HANDOFF
    assert result.report == "Please check upstream latency next."
    assert result.model_turn == 30
    assert [(request["tools"], request["max_tokens"]) for request in requests] == [([], 128), ([], 128)]
    final_prompt, handoff_prompt = [request["messages"][0] for request in requests]
    assert final_prompt["role"] == handoff_prompt["role"] == "system"
    assert "final investigation report" in final_prompt["content"]
    assert "brief handoff" in handoff_prompt["content"]
    for request in requests:
        wire = request["messages"]
        assert len(wire) == 3
        assert wire[-1] == original_history[1]
        envelope = json.loads(wire[1]["content"])
        assert envelope["type"] == "faultlens_request_context"
        assert envelope["items"][0] == reference
        assert envelope["items"][1]["kind"] == "turn_tool_history"
        assert envelope["items"][1]["data"] == [
            {key: value for key, value in item.items() if key != "reasoning_content"}
            for item in original_history[2:]
        ]
        assert "provider-internal text" not in wire[1]["content"]
        assert "</tool_result>" not in wire[1]["content"]
    assert delivered == [*original_history, {"role": "assistant", "content": "Please check upstream latency next."}]


def test_evaluator_final_report_wire_overhead_uses_separate_bounded_limit(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """SSE framing can exceed the ordinary byte cap even with small report arguments."""
    import json

    from faultlens.investigations import SUBMIT_REPORT_TOOL

    messages = [{"role": "user", "content": "Submit the final evaluation report."}]
    tools = [SUBMIT_REPORT_TOOL]
    choice = {"type": "function", "function": {"name": "submit_report"}}
    report = {
        "coverage": "stub", "certainty": "inconclusive", "conclusion": "x" * 5000,
        "evidence": [], "alternatives": ["unknown"], "gaps": ["stub"],
        "recommendations": ["none"], "risks": ["not validated"], "recovery_status": "unknown",
    }
    arguments = json.dumps(report, separators=(",", ":"))
    chunks = [{"choices": [{"index": 0, "delta": {"role": "assistant", "tool_calls": [{
        "index": 0, "id": "call-report", "type": "function",
        "function": {"name": "submit_report", "arguments": ""},
    }]}, "finish_reason": None}]}]
    chunks.extend({"choices": [{"index": 0, "delta": {"tool_calls": [{
        "index": 0, "function": {"arguments": char},
    }]}, "finish_reason": None}]} for char in arguments)
    chunks.append({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})
    wire = ("".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks)
            + "data: [DONE]\n\n").encode()
    oversized_wire = ("data: " + json.dumps({"choices": [{"index": 0, "delta": {
        "reasoning_content": "x" * 4_200_000}, "finish_reason": None}]}) + "\n\n"
        + wire.decode()).encode()
    assert len(arguments.encode()) < 32768 < len(wire) < 4_194_304 < len(oversized_wire)
    settings = Settings(
        dsn="postgresql://localhost/faultlens_test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="disabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=32768, max_input_tokens=8192,
        max_output_tokens=4096, model_context_tokens=16384, token_reserve=32,
        token_counter=load_tokenizer(DATA), conversation_concurrency=1,
        sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )

    responses = [wire, wire, oversized_wire]

    def handler(request: httpx.Request) -> httpx.Response:
        payload = responses.pop(0)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(payload))

    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(
        transport=httpx.MockTransport(handler), **kwargs))
    with pytest.raises(ModelFailure, match="^response_limit$"):
        asyncio.run(complete(settings, messages, tools=tools))
    result = asyncio.run(complete(settings, messages, tools=tools, tool_choice=choice,
                                  evaluator_budget_final=True))
    parsed = json.loads(result["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"])
    assert parsed == report
    with pytest.raises(ModelFailure, match="^response_limit$"):
        asyncio.run(complete(settings, messages, tools=tools, tool_choice=choice,
                             evaluator_budget_final=True))
    final_failure = [record for record in caplog.records
                     if getattr(record, "error_code", None) == "response_limit"][-1]
    assert final_failure.response_bytes_observed > final_failure.response_limit_bytes == 4_194_304
    assert "x" * 5000 not in final_failure.getMessage()
    with pytest.raises(ModelFailure, match="^invalid_model_request$"):
        asyncio.run(complete(settings, messages, tools=tools, evaluator_budget_final=True))


@pytest.mark.parametrize("repeat,capture_is_complete", [(2000, True), (200000, False)])
def test_response_limit_can_capture_bounded_raw_body_only_when_opted_in(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    repeat: int, capture_is_complete: bool,
) -> None:
    import json

    settings = Settings(
        dsn="postgresql://localhost/faultlens_test", auth_user="test", auth_password="test",
        model_url="https://model.invalid/chat/completions", model_name="deepseek-flash", model_key="test-only",
        thinking="disabled", allow_egress=True, origins=("http://localhost",), model_timeout=10,
        max_input=16384, max_context=65536, max_response=32768, max_input_tokens=8192,
        max_output_tokens=128, model_context_tokens=16384, token_reserve=32,
        token_counter=load_tokenizer(DATA), conversation_concurrency=1,
        sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
        evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
        report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
    )
    body = b"data: " + b"SYNTHETIC_PRIVATE_RESPONSE" * repeat
    capture = tmp_path / "response.sse"
    original_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original_client(
        transport=httpx.MockTransport(lambda request: httpx.Response(
            200, headers={"content-type": "text/event-stream"}, stream=httpx.ByteStream(body))), **kwargs))

    with pytest.raises(ModelFailure, match="^response_limit$"):
        asyncio.run(complete(settings, [{"role": "user", "content": "probe"}], response_capture_path=capture))

    assert capture.read_bytes() == body[:4 * 1024 * 1024]
    metadata = json.loads(capture.with_name(capture.name + ".json").read_text(encoding="utf-8"))
    assert metadata["captured_bytes"] == len(body[:4 * 1024 * 1024])
    assert metadata["complete"] is capture_is_complete
    assert metadata["observed_bytes"] == len(body)
    assert metadata["response_limit_bytes"] == 32768
    assert metadata["capture_limit_bytes"] == 4 * 1024 * 1024
    assert metadata["http_status"] == 200
    assert "SYNTHETIC_PRIVATE_RESPONSE" not in str(metadata)
    assert "SYNTHETIC_PRIVATE_RESPONSE" not in caplog.text
    with pytest.raises(FileExistsError):
        asyncio.run(complete(settings, [{"role": "user", "content": "probe"}], response_capture_path=capture))


def test_stream_parser_preserves_agent_tool_call() -> None:
    """SSE 工具调用增量需拼装为完整、可验证的助手调用。"""
    import json
    from faultlens.model import _assemble_stream

    chunks = [
        {"choices": [{"index": 0, "delta": {"role": "assistant", "reasoning_content": "Need status."}, "finish_reason": None}]},
        {"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "lookup", "arguments": '{"service":"api"}'}}]}, "finish_reason": None}]},
        {"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]},
    ]
    wire = "".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks) + "data: [DONE]\n\n"
    result = _assemble_stream(wire.encode())
    message = result["choices"][0]["message"]
    assert result["choices"][0]["finish_reason"] == "tool_calls"
    assert message["tool_calls"][0]["function"]["name"] == "lookup"
    assert message["reasoning_content"] == "Need status."
