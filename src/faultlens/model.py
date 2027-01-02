"""单一流式 Chat Completions 客户端，完整验证后才发布正文。"""
import asyncio
import json
import logging
import os
from pathlib import Path
import time
from typing import Any

import httpx

from faultlens.config import Settings
from faultlens.tokens import TOKEN_COUNT_METHOD

logger = logging.getLogger("faultlens.model")

# Separate raw SSE ceiling for the evaluator's single budget-final report request.
EVALUATOR_FINAL_RESPONSE_BYTES = 4_194_304
RESPONSE_CAPTURE_MAX_BYTES = 4 * 1024 * 1024


def _write_response_capture(path: Path, body: bytes, *, observed_bytes: int,
                            response_limit: int, http_status: int, complete: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(body)
    metadata = json.dumps({
        "captured_bytes": len(body), "observed_bytes": observed_bytes,
        "response_limit_bytes": response_limit, "capture_limit_bytes": RESPONSE_CAPTURE_MAX_BYTES,
        "complete": complete, "http_status": http_status,
    }, ensure_ascii=False, indent=2).encode("utf-8")
    descriptor = os.open(path.with_name(path.name + ".json"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(metadata)


def _try_write_response_capture(path: Path, body: bytes, *, observed_bytes: int,
                                response_limit: int, http_status: int, complete: bool) -> None:
    """Best-effort private capture; diagnostics must remain the primary failure."""
    try:
        _write_response_capture(path, body, observed_bytes=observed_bytes,
                                response_limit=response_limit, http_status=http_status,
                                complete=complete)
    except OSError:
        logger.warning("模型原始响应捕获写入失败", extra={"event": "model_response_capture_failed"})


class ModelFailure(Exception):
    """携带固定安全错误码，不保存外部响应原文。

    Args:
        code: 固定的产品错误码。
    """

    def __init__(self, code: str, *, diagnostics: dict[str, int | str] | None = None) -> None:
        """保存公开错误码及经过调用方筛选的安全数值诊断。

        Args:
            code: 固定的产品错误码，不包含外部响应原文。
            diagnostics: 仅限错误边界允许记录的非内容诊断。
        """
        super().__init__(code)
        self.code = code
        self.diagnostics: dict[str, int | str] = {}
        for key, value in (diagnostics or {}).items():
            if key in {"response_bytes_observed", "response_limit_bytes", "response_chunks_observed"}:
                if type(value) is int and value >= 0:
                    self.diagnostics[key] = value
            elif key == "http_status" and type(value) is int and 100 <= value <= 599:
                self.diagnostics[key] = value
            elif key == "failure_stage" and value in {"sse_assembly", "response_status"}:
                self.diagnostics[key] = value
            elif key == "parse_reason" and value in {
                "sse_framing", "sse_json", "chunk_envelope", "finish_reason",
                "message_structure", "tool_structure", "tool_arguments",
                "unsupported_delta", "unsafe_text", "truncated_prose", "empty_prose",
            }:
                self.diagnostics[key] = value


def _invalid_response(reason: str) -> ModelFailure:
    """Create a content-free protocol failure with an allowlisted reason."""
    return ModelFailure("invalid_model_response", diagnostics={"parse_reason": reason})


def validate_response(
    result: Any, *, allow_truncated: bool = False, defer_tool_arguments: frozenset[str] = frozenset(),
    tools_allowed: bool = True,
) -> dict[str, Any]:
    """验证完整助手正文或结构化工具请求，保留工具调用附带的说明文本。

    Args:
        result: 外部服务 JSON 响应。

    Returns:
        已验证的完整响应。

    Raises:
        ModelFailure: 产物缺失或协议不受支持。
    """
    if not isinstance(result, dict):
        raise _invalid_response("chunk_envelope")
    choices = result.get("choices")
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        raise _invalid_response("chunk_envelope")
    choice = choices[0]
    message = choice.get("message")
    if not tools_allowed and (choice.get("finish_reason") in ("tool_calls", "function_call") or (
        isinstance(message, dict) and (message.get("tool_calls") or message.get("function_call"))
    )):
        raise ModelFailure("tools_returned_when_disabled")
    if choice.get("finish_reason") not in ({"stop", "tool_calls"} | ({"length", "max_tokens"} if allow_truncated else set())):
        raise _invalid_response("finish_reason")
    if not isinstance(message, dict):
        raise _invalid_response("message_structure")
    content = message.get("content")
    calls = message.get("tool_calls")
    if message.get("role") != "assistant":
        raise _invalid_response("message_structure")
    empty_prose = False
    envelope = result
    if choice.get("finish_reason") == "stop":
        if calls:
            raise _invalid_response("tool_structure")
        if content is not None and not isinstance(content, str):
            raise _invalid_response("message_structure")
        empty_prose = content is None or not content.strip()
    elif choice.get("finish_reason") == "tool_calls":
        if content is not None and not isinstance(content, str):
            raise _invalid_response("message_structure")
        if not isinstance(calls, list) or not calls:
            raise _invalid_response("tool_structure")
        identifiers: set[str] = set()
        checked_calls: list[dict[str, Any]] = []
        for call in calls:
            if not isinstance(call, dict) or call.get("type") != "function" or not isinstance(call.get("id"), str) or not call["id"] or call["id"] in identifiers:
                raise _invalid_response("tool_structure")
            identifiers.add(call["id"])
            function = call.get("function")
            if not isinstance(function, dict) or not isinstance(function.get("name"), str) or not function["name"] or not isinstance(function.get("arguments"), str):
                raise _invalid_response("tool_structure")
            if function["name"] in defer_tool_arguments:
                # Validate every other field in the original envelope. Leave this
                # text for the caller's sensitive processing and per-call parser.
                checked_calls.append({**call, "function": {**function, "arguments": ""}})
                continue
            checked_calls.append(call)
            try:
                arguments = json.loads(function["arguments"])
            except ValueError:
                raise _invalid_response("tool_arguments") from None
            if not isinstance(arguments, dict):
                raise _invalid_response("tool_arguments")
        if defer_tool_arguments:
            envelope = {**result, "choices": [{**choice, "message": {**message, "tool_calls": checked_calls}}]}
    if message.get("function_call") or message.get("refusal"):
        raise _invalid_response("unsupported_delta")

    def check_text(value: Any, depth: int = 0) -> None:
        """提前拒绝 PostgreSQL JSONB 无法保存的文本和过深对象。"""
        if depth > 32 or (isinstance(value, str) and "\x00" in value):
            raise _invalid_response("unsafe_text")
        if isinstance(value, dict):
            for key, child in value.items():
                check_text(key, depth + 1)
                check_text(child, depth + 1)
        elif isinstance(value, list):
            for child in value:
                check_text(child, depth + 1)

    try:
        check_text(envelope)
        json.dumps(envelope, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, UnicodeError, RecursionError):
        raise _invalid_response("unsafe_text") from None
    if empty_prose:
        raise _invalid_response("empty_prose")
    return result


async def complete(settings: Settings, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None = None, tool_choice: str | dict[str, Any] | None = None, evaluator_budget_final: bool = False, response_capture_path: Path | None = None, allow_truncated: bool = False, defer_tool_arguments: frozenset[str] = frozenset()) -> dict[str, Any]:
    """向唯一配置的外部模型请求完整正式回答。

    Args:
        settings: 已校验部署配置。
        messages: 已允许外发的正式上下文。
        tools: 受控纯文本 function 定义；无工具时使用空列表。

    Returns:
        完整模型响应。

    Raises:
        ModelFailure: 外部调用失败、超限或完整产物校验不通过。
    """
    started = time.monotonic()
    logger.info("模型调用开始", extra={"event": "model_started", "message_count": len(messages)})
    if evaluator_budget_final and (
        tools is None or len(tools) != 1
        or tools[0].get("function", {}).get("name") != "submit_report"
        or tool_choice != {"type": "function", "function": {"name": "submit_report"}}
    ):
        raise ModelFailure("invalid_model_request")
    try:
        result = await _request(settings, messages, tools if tools is not None else [], tool_choice=tool_choice,
                                response_limit=EVALUATOR_FINAL_RESPONSE_BYTES if evaluator_budget_final else None,
                                response_capture_path=response_capture_path, allow_truncated=allow_truncated,
                                defer_tool_arguments=defer_tool_arguments)
    except ModelFailure as exc:
        logger.warning("模型调用失败，不自动重试", exc_info=True, extra={
            "event": "model_failed", "error_code": exc.code,
            "duration_ms": round((time.monotonic()-started)*1000), **exc.diagnostics,
        })
        raise
    except Exception:
        logger.exception("模型调用发生非预期故障", extra={"event": "model_failed", "error_code": "internal_error"})
        raise
    # A deferred argument can contain an unpaired surrogate. Count the decoded
    # response safely without logging or modifying the text that policy sees.
    output_bytes = len(json.dumps(result, ensure_ascii=False).encode("utf-8", errors="surrogatepass"))
    logger.info("模型完整响应校验完成", extra={"event": "model_completed", "count": 1, "duration_ms": round((time.monotonic()-started)*1000), "output_bytes": output_bytes})
    return result


def _assemble_stream(
    raw: bytes, *, allow_truncated: bool = False, tools_allowed: bool = True,
    defer_tool_arguments: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """还原有界 SSE 完整响应，拒绝截断及不支持的增量协议。"""
    result: dict[str, Any] = {}
    message: dict[str, Any] = {}
    tool_calls: dict[int, dict[str, Any]] = {}
    finish: str | None = None
    done = False
    reason = "sse_framing"
    try:
        blocks = raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n").split("\n\n")
        if blocks[-1].strip():
            raise ValueError
        for block in blocks[:-1]:
            data = "\n".join(line[5:].removeprefix(" ") for line in block.split("\n") if line.startswith("data:"))
            if not data:
                continue
            reason = "sse_framing"
            if done:
                raise ValueError
            if data == "[DONE]":
                done = True
                continue
            reason = "sse_json"
            chunk = json.loads(data)
            reason = "chunk_envelope"
            if not isinstance(chunk, dict) or "error" in chunk:
                raise ValueError
            for key, value in chunk.items():
                if key not in {"choices", "object"}:
                    if key in {"id", "model", "created"} and key in result and result[key] != value:
                        raise ValueError
                    result[key] = value
            if "object" in chunk:
                if chunk["object"] != "chat.completion.chunk":
                    raise ValueError
                result["object"] = "chat.completion"
            choices = chunk.get("choices")
            if not isinstance(choices, list) or len(choices) > 1:
                raise ValueError
            if not choices:
                continue
            choice = choices[0]
            if not isinstance(choice, dict) or choice.get("index") != 0 or finish is not None:
                raise ValueError
            delta = choice.get("delta")
            # Preserve a disabled-tool violation before generic protocol validation can mask it.
            if not tools_allowed and (choice.get("finish_reason") in ("tool_calls", "function_call") or (
                isinstance(delta, dict) and (delta.get("tool_calls") or delta.get("function_call"))
            )):
                raise ModelFailure("tools_returned_when_disabled")
            if not isinstance(delta, dict):
                raise ValueError
            for key, value in delta.items():
                reason = "tool_structure" if key == "tool_calls" else "message_structure"
                if key == "tool_calls":
                    if not isinstance(value, list):
                        raise ValueError
                    for part in value:
                        if not isinstance(part, dict) or not isinstance(part.get("index"), int) or isinstance(part.get("index"), bool) or part["index"] < 0:
                            raise ValueError
                        index = part["index"]
                        target = tool_calls.setdefault(index, {"id": None, "type": None, "function": {"name": "", "arguments": ""}})
                        for field in ("id", "type"):
                            if field in part:
                                if target[field] is not None or not isinstance(part[field], str):
                                    raise ValueError
                                target[field] = part[field]
                        function = part.get("function", {})
                        if not isinstance(function, dict):
                            raise ValueError
                        for field in ("name", "arguments"):
                            if field in function:
                                if not isinstance(function[field], str):
                                    raise ValueError
                                target["function"][field] += function[field]
                elif key in {"function_call", "refusal"}:
                    if value:
                        raise _invalid_response("unsupported_delta")
                elif key == "role":
                    if value != "assistant":
                        raise ValueError
                    message[key] = value
                elif key in {"content", "reasoning_content"}:
                    if value is not None:
                        if not isinstance(value, str):
                            raise ValueError
                        message[key] = message.get(key, "") + value
                else:
                    raise ValueError
            if choice.get("finish_reason") is not None:
                finish = choice["finish_reason"]
        if not done:
            raise _invalid_response("sse_framing")
        if finish in ("length", "max_tokens") and not tool_calls and message.get("role") == "assistant":
            # A truncated prose response is only a valid result for callers that
            # explicitly opted into it.  ReAct callers can then apply their own
            # convergence/handoff policy to the returned finish reason.
            if not allow_truncated:
                # The cap may be exhausted before visible prose starts (e.g. on
                # reasoning). Classify the truncation without returning any text.
                validate_response({**result, "choices": [{"finish_reason": finish, "message": message}]},
                                  allow_truncated=True)
                raise _invalid_response("truncated_prose")
        if finish not in {"stop", "tool_calls"} and not (
            allow_truncated and finish in {"length", "max_tokens"} and not tool_calls
        ):
            raise _invalid_response("finish_reason")
        if finish == "tool_calls":
            if not tool_calls or sorted(tool_calls) != list(range(len(tool_calls))):
                raise _invalid_response("tool_structure")
            message["tool_calls"] = [tool_calls[index] for index in range(len(tool_calls))]
        elif tool_calls:
            raise _invalid_response("tool_structure")
        result["choices"] = [{"finish_reason": finish, "message": message}]
        return validate_response(result, allow_truncated=allow_truncated, defer_tool_arguments=defer_tool_arguments)
    except (ValueError, UnicodeError, TypeError, KeyError, RecursionError):
        raise _invalid_response(reason) from None


def build_request_payload(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]], *, tool_choice: str | dict[str, Any] | None = None) -> dict[str, Any]:
    """Build the exact request shape used for budgeting and transport."""
    payload = {"model": settings.model_name, "messages": messages, "tools": tools, "stream": True, "thinking": {"type": settings.thinking}, "max_tokens": settings.max_output_tokens}
    if tools:
        payload["tool_choice"] = tool_choice if tool_choice is not None else "auto"
    return payload


async def _request(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]], *, tool_choice: str | dict[str, Any] | None = None, response_limit: int | None = None, response_capture_path: Path | None = None, allow_truncated: bool = False, defer_tool_arguments: frozenset[str] = frozenset()) -> dict[str, Any]:
    """执行一次受本地 token、字节限额和总 deadline 保护的外部 HTTP 调用。"""
    if not settings.allow_egress:
        raise ModelFailure("egress_denied")
    payload = build_request_payload(settings, messages, tools, tool_choice=tool_choice)
    try:
        estimated_input_tokens = settings.token_counter.estimate(payload)
    except ValueError as exc:
        raise ModelFailure("invalid_model_request") from exc
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > settings.max_context:
        raise ModelFailure("context_limit")
    logger.info("完成本地输入估算，非供应商账单计量", extra={
        "event": "model_input_estimated", "estimated_input_tokens": estimated_input_tokens,
        "token_count_method": TOKEN_COUNT_METHOD, "token_reserve": settings.token_reserve,
        "max_input_tokens": settings.max_input_tokens, "max_output_tokens": settings.max_output_tokens,
        "model_context_tokens": settings.model_context_tokens,
    })
    if estimated_input_tokens + settings.token_reserve > settings.max_input_tokens:
        raise ModelFailure("input_token_limit")
    max_response = response_limit if response_limit is not None else settings.max_response
    async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=settings.model_timeout) as client:
        try:
            async with asyncio.timeout(settings.model_timeout):
                async with client.stream("POST", settings.model_url,
                    headers={"Authorization": "Bearer " + settings.model_key, "Accept-Encoding": "identity", "Content-Type": "application/json"},
                    content=encoded) as response:
                    response.raise_for_status()
                    media_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                    if media_type != "text/event-stream":
                        raise ModelFailure("invalid_model_response")
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise ModelFailure("invalid_model_response")
                    buffer = bytearray()
                    chunks = 0
                    capture_buffer: bytearray | None = None
                    observed_bytes = 0
                    capture_complete = True
                    async for chunk in response.aiter_raw():
                        chunks += 1
                        observed_bytes += len(chunk)
                        if capture_buffer is None and len(buffer) + len(chunk) <= max_response:
                            buffer.extend(chunk)
                            continue
                        if response_capture_path is None:
                            raise ModelFailure("response_limit", diagnostics={
                                "response_bytes_observed": len(buffer) + len(chunk),
                                "response_limit_bytes": max_response,
                                "response_chunks_observed": chunks,
                            })
                        if capture_buffer is None:
                            capture_buffer = bytearray(buffer)
                            buffer.clear()
                        remaining = RESPONSE_CAPTURE_MAX_BYTES - len(capture_buffer)
                        if remaining > 0:
                            capture_buffer.extend(chunk[:remaining])
                        if len(chunk) > remaining or len(capture_buffer) >= RESPONSE_CAPTURE_MAX_BYTES:
                            capture_complete = False
                            break
                    if capture_buffer is not None:
                        if response_capture_path is None:
                            raise AssertionError("capture buffer requires an opted-in destination")
                        _write_response_capture(
                            response_capture_path, bytes(capture_buffer),
                            observed_bytes=observed_bytes, response_limit=max_response,
                            http_status=response.status_code, complete=capture_complete,
                        )
                        raise ModelFailure("response_limit", diagnostics={
                            "response_bytes_observed": observed_bytes,
                            "response_limit_bytes": max_response,
                            "response_chunks_observed": chunks,
                        })
                    try:
                        return _assemble_stream(
                            bytes(buffer), allow_truncated=allow_truncated, tools_allowed=bool(tools),
                            defer_tool_arguments=defer_tool_arguments,
                        )
                    except ModelFailure as exc:
                        if response_capture_path is not None:
                            captured = bytes(buffer[:RESPONSE_CAPTURE_MAX_BYTES])
                            _try_write_response_capture(
                                response_capture_path, captured, observed_bytes=len(buffer),
                                response_limit=max_response, http_status=response.status_code,
                                complete=len(buffer) <= RESPONSE_CAPTURE_MAX_BYTES,
                            )
                        raise ModelFailure(exc.code, diagnostics={
                            "response_bytes_observed": len(buffer),
                            "response_chunks_observed": chunks,
                            "failure_stage": "sse_assembly",
                            **exc.diagnostics,
                        }) from exc
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise ModelFailure("model_timeout") from exc
        except httpx.HTTPStatusError as exc:
            raise ModelFailure("model_http_error", diagnostics={
                "http_status": exc.response.status_code, "failure_stage": "response_status",
            }) from exc
        except httpx.HTTPError as exc:
            raise ModelFailure("model_http_error") from exc