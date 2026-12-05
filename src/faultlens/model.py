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
    """拒绝不完整、非正式或含工具请求的模型产物。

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
    if choice.get("finish_reason") != "stop" or not isinstance(message, dict):
        raise ModelFailure("invalid_model_response")
    content = message.get("content")
    if message.get("role") != "assistant" or not isinstance(content, str) or not content.strip():
        raise ModelFailure("invalid_model_response")
    if message.get("tool_calls") or message.get("function_call") or message.get("refusal"):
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


async def complete(settings: Settings, messages: list[dict[str, str]]) -> dict[str, Any]:
    """向唯一配置的外部模型请求完整正式回答。

    Args:
        settings: 已校验部署配置。
        messages: 已允许外发的正式上下文。

    Returns:
        完整模型响应。

    Raises:
        ModelFailure: 外部调用失败、超限或完整产物校验不通过。
    """
    started = time.monotonic()
    logger.info("模型调用开始", extra={"event": "model_started", "input_bytes": sum(len(message["content"].encode()) for message in messages)})
    try:
        result = await _request(settings, messages)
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
                if key in {"tool_calls", "function_call", "refusal"}:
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
        if not done or finish != "stop":
            raise ValueError
        result["choices"] = [{"finish_reason": finish, "message": message}]
        return validate_response(result)
    except (ValueError, UnicodeError, TypeError, KeyError, RecursionError) as exc:
        raise ModelFailure("invalid_model_response") from exc


async def _request(settings: Settings, messages: list[dict[str, str]]) -> dict[str, Any]:
    """执行一次受本地 token、字节限额和总 deadline 保护的外部 HTTP 调用。"""
    if not settings.allow_egress:
        raise ModelFailure("egress_denied")
    payload = {"model": settings.model_name, "messages": messages, "stream": True, "thinking": {"type": settings.thinking}, "max_tokens": settings.max_output_tokens}
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > settings.max_context:
        raise ModelFailure("context_limit")
    estimated_input_tokens = settings.token_counter.estimate(messages)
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
