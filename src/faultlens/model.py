"""单一流式 Chat Completions 客户端，完整验证后才发布正文。"""
import asyncio
import json
import logging
import time
from typing import Any

import httpx

from faultlens.config import Settings
from faultlens.tokens import TOKEN_COUNT_METHOD

logger = logging.getLogger("faultlens.model")


class ModelFailure(Exception):
    """携带固定安全错误码，不保存外部响应原文。

    Args:
        code: 固定的产品错误码。
    """

    def __init__(self, code: str) -> None:
        """保存可向页面公开的错误码。

        Args:
            code: 固定的产品错误码，不包含外部响应原文。
        """
        super().__init__(code)
        self.code = code


def validate_response(result: Any) -> dict[str, Any]:
    """验证完整助手正文或结构化工具请求，保留工具调用附带的说明文本。

    Args:
        result: 外部服务 JSON 响应。

    Returns:
        已验证的完整响应。

    Raises:
        ModelFailure: 产物缺失或协议不受支持。
    """
    if not isinstance(result, dict):
        raise ModelFailure("invalid_model_response")
    choices = result.get("choices")
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        raise ModelFailure("invalid_model_response")
    choice = choices[0]
    message = choice.get("message")
    if choice.get("finish_reason") not in {"stop", "tool_calls"} or not isinstance(message, dict):
        raise ModelFailure("invalid_model_response")
    content = message.get("content")
    calls = message.get("tool_calls")
    if message.get("role") != "assistant":
        raise ModelFailure("invalid_model_response")
    if choice.get("finish_reason") == "stop":
        if not isinstance(content, str) or not content.strip() or calls:
            raise ModelFailure("invalid_model_response")
    elif choice.get("finish_reason") == "tool_calls":
        if (content is not None and not isinstance(content, str)) or not isinstance(calls, list) or not calls:
            raise ModelFailure("invalid_model_response")
        identifiers: set[str] = set()
        for call in calls:
            if not isinstance(call, dict) or call.get("type") != "function" or not isinstance(call.get("id"), str) or not call["id"] or call["id"] in identifiers:
                raise ModelFailure("invalid_model_response")
            identifiers.add(call["id"])
            function = call.get("function")
            if not isinstance(function, dict) or not isinstance(function.get("name"), str) or not function["name"] or not isinstance(function.get("arguments"), str):
                raise ModelFailure("invalid_model_response")
            try:
                arguments = json.loads(function["arguments"])
            except ValueError as exc:
                raise ModelFailure("invalid_model_response") from exc
            if not isinstance(arguments, dict):
                raise ModelFailure("invalid_model_response")
    if message.get("function_call") or message.get("refusal"):
        raise ModelFailure("invalid_model_response")

    def check_text(value: Any, depth: int = 0) -> None:
        """提前拒绝 PostgreSQL JSONB 无法保存的文本和过深对象。"""
        if depth > 32 or (isinstance(value, str) and "\x00" in value):
            raise ModelFailure("invalid_model_response")
        if isinstance(value, dict):
            for key, child in value.items():
                check_text(key, depth + 1)
                check_text(child, depth + 1)
        elif isinstance(value, list):
            for child in value:
                check_text(child, depth + 1)

    try:
        check_text(result)
        json.dumps(result, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ModelFailure("invalid_model_response") from exc
    return result


async def complete(settings: Settings, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None = None, tool_choice: str | dict[str, Any] | None = None) -> dict[str, Any]:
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
    try:
        result = await _request(settings, messages, tools if tools is not None else [], tool_choice=tool_choice)
    except ModelFailure as exc:
        logger.warning("模型调用失败，不自动重试", exc_info=True, extra={"event": "model_failed", "error_code": exc.code, "duration_ms": round((time.monotonic()-started)*1000)})
        raise
    except Exception:
        logger.exception("模型调用发生非预期故障", extra={"event": "model_failed", "error_code": "internal_error"})
        raise
    logger.info("模型完整响应校验完成", extra={"event": "model_completed", "count": 1, "duration_ms": round((time.monotonic()-started)*1000), "output_bytes": len(json.dumps(result, ensure_ascii=False).encode())})
    return result


def _assemble_stream(raw: bytes) -> dict[str, Any]:
    """还原有界 SSE 完整响应，拒绝截断及不支持的增量协议。"""
    result: dict[str, Any] = {}
    message: dict[str, Any] = {}
    tool_calls: dict[int, dict[str, Any]] = {}
    finish: str | None = None
    done = False
    try:
        blocks = raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n").split("\n\n")
        if blocks[-1].strip():
            raise ValueError
        for block in blocks[:-1]:
            data = "\n".join(line[5:].removeprefix(" ") for line in block.split("\n") if line.startswith("data:"))
            if not data:
                continue
            if done:
                raise ValueError
            if data == "[DONE]":
                done = True
                continue
            chunk = json.loads(data)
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
            if not isinstance(delta, dict):
                raise ValueError
            for key, value in delta.items():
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
                        raise ValueError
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
        if not done or finish not in {"stop", "tool_calls"}:
            raise ValueError
        if finish == "tool_calls":
            if not tool_calls or sorted(tool_calls) != list(range(len(tool_calls))):
                raise ValueError
            message["tool_calls"] = [tool_calls[index] for index in range(len(tool_calls))]
        elif tool_calls:
            raise ValueError
        result["choices"] = [{"finish_reason": finish, "message": message}]
        return validate_response(result)
    except (ValueError, UnicodeError, TypeError, KeyError, RecursionError) as exc:
        raise ModelFailure("invalid_model_response") from exc


async def _request(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]], *, tool_choice: str | dict[str, Any] | None = None) -> dict[str, Any]:
    """执行一次受本地 token、字节限额和总 deadline 保护的外部 HTTP 调用。"""
    if not settings.allow_egress:
        raise ModelFailure("egress_denied")
    payload = {"model": settings.model_name, "messages": messages, "tools": tools, "stream": True, "thinking": {"type": settings.thinking}, "max_tokens": settings.max_output_tokens}
    if tools:
        payload["tool_choice"] = tool_choice if tool_choice is not None else "auto"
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
                    async for chunk in response.aiter_raw():
                        if len(buffer) + len(chunk) > settings.max_response:
                            raise ModelFailure("response_limit")
                        buffer.extend(chunk)
                    return _assemble_stream(bytes(buffer))
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise ModelFailure("model_timeout") from exc
        except httpx.HTTPError as exc:
            raise ModelFailure("model_http_error") from exc