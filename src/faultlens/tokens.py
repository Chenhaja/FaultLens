"""固定 V4.1 纯文本协议的本地输入估算，不代表供应商 usage 或硬上界。"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from copy import deepcopy
from pathlib import Path
from typing import Any

from tokenizers import Tokenizer

REFERENCE_REVISION = "314113f8a7dadb388215396ba5fbee2c610a04d6"
REFERENCE_SHA256 = "13231c592e958fb39e2af6001dae69d90e7a36b265702b9b390236fb387599e2"
FILE_SHA256 = {"tokenizer.json": "c90dfa01249db1be4245780a052ede752e1361c612ac6d08e2bdada7d599476b"}
TOKEN_COUNT_METHOD = "estimated_deepseek_v41_text_tools_reference_v1"


def validate_data(name: str, data: bytes) -> None:
    """验证固定数据白名单，不执行工件代码。

    Args:
        name: 允许的数据文件名。
        data: 原始文件字节。

    Raises:
        ValueError: 名称或摘要不匹配。
    """
    if name not in FILE_SHA256 or hashlib.sha256(data).hexdigest() != FILE_SHA256[name]:
        raise ValueError("官方 V4.1 tokenizer JSON 摘要不匹配")


# 以下文本模板和纯文本序列化语义改编自 DeepSeek 固定修订的 encoding/encoding.py。
# https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/blob/
# 314113f8a7dadb388215396ba5fbee2c610a04d6/encoding/encoding.py
# 原始文件 SHA256 见 REFERENCE_SHA256；仅取纯文本语义，无 IO、动态执行或远程框架。
# MIT License
# Copyright (c) 2023 DeepSeek
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
TOOLS_TEMPLATE = '''## Tools

You have access to a set of tools to help answer the user's question. You can invoke tools by writing a "<｜DSML｜ calls>" block like the following:

<｜DSML｜ calls>
<｜DSML｜ invoke name="$TOOL_NAME">
<｜DSML｜ parameter name="$PARAMETER_NAME" string="true|false">$PARAMETER_VALUE</｜DSML｜ parameter>
...
</｜DSML｜ invoke>
<｜DSML｜ invoke name="$TOOL_NAME2">
...
</｜DSML｜ invoke>
</｜DSML｜ calls>

String parameters should be specified as is and set `string="true"`. For all other types (numbers, booleans, arrays, objects), pass the value in JSON format and set `string="false"`.

If thinking_mode is enabled (triggered by <think>), you MUST output your complete reasoning inside <think>...</think> BEFORE any tool calls or final response.

Otherwise, output directly after </think> with tool calls or final response.

### Available Tool Schemas

{tool_schemas}

You MUST strictly follow the above defined tool name and parameter schemas to invoke tool calls.
'''
EFFORT = "Reasoning Effort: 75 (range 1-100, the higher the value, the more thorough the reasoning)\n\n"


def _json(value: Any) -> str:
    """采用参考实现的 Unicode 与默认空格格式，拒绝非标准数字。"""
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def _invalid() -> None:
    """只暴露固定错误，不回显敏感请求。"""
    raise ValueError("请求不符合固定 V4.1 纯文本 tools profile")


def _fields(value: Any, required: set[str], optional: set[str] | None = None) -> None:
    """验证协议对象字段白名单，属性名数据另行处理。"""
    if not isinstance(value, dict) or not required <= value.keys() or value.keys() - required - (optional or set()):
        _invalid()


def supports_text_only_content(text: str) -> bool:
    """Whether text avoids the reserved multimodal markers of this profile."""
    return not any(marker in text for marker in ("<image>", "</image>", "<｜deepseek_image｜>"))


def _text(value: Any) -> None:
    """协议正文只能是字符串，不接受图片或内容块。"""
    if not isinstance(value, str):
        _invalid()


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """拒绝 arguments 中重复 JSON key，避免解析悄悄覆盖原始产物。"""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            _invalid()
        result[key] = value
    return result


def decode_history_tool_arguments(raw: str) -> dict[str, Any]:
    """Decode arguments that can be represented in the V4.1 tool history."""
    arguments = json.loads(raw, object_pairs_hook=_pairs)
    if not isinstance(arguments, dict):
        raise ValueError("Tool arguments must be an object")
    _json(arguments)  # Reject NaN and Infinity without rewriting the wire value.
    if any(not key or any(character in key for character in '\"<>\n\r') for key in arguments):
        _invalid()
    return arguments


def _schema(schema: Any, depth: int = 0) -> None:
    """只接受本票需要的有限嵌套 JSON Schema 子集。"""
    if depth > 32:
        _invalid()
    _fields(schema, {"type"}, {"description", "properties", "required", "additionalProperties", "items", "enum", "minimum", "maximum", "maxLength"})
    kind = schema["type"]
    if not isinstance(kind, str) or kind not in {"object", "array", "string", "number", "integer", "boolean", "null"}:
        _invalid()
    for bound in ("minimum", "maximum"):
        if bound in schema and (kind not in {"integer", "number"} or type(schema[bound]) not in {int, float}):
            _invalid()
    if "maxLength" in schema and (kind != "string" or type(schema["maxLength"]) is not int or schema["maxLength"] < 0):
        _invalid()
    if "description" in schema:
        _text(schema["description"])
    if "enum" in schema and (not isinstance(schema["enum"], list) or not schema["enum"]):
        _invalid()
    object_fields = {"properties", "required", "additionalProperties"} & schema.keys()
    if object_fields and kind != "object":
        _invalid()
    if kind == "object":
        properties = schema.get("properties", {})
        if not isinstance(properties, dict) or any(not isinstance(key, str) or not key for key in properties):
            _invalid()
        for child in properties.values():
            _schema(child, depth + 1)
        required = schema.get("required", [])
        if not isinstance(required, list) or any(not isinstance(key, str) or key not in properties for key in required) or len(set(required)) != len(required):
            _invalid()
        if "additionalProperties" in schema and not isinstance(schema["additionalProperties"], bool):
            _invalid()
    if "items" in schema:
        if kind != "array":
            _invalid()
        _schema(schema["items"], depth + 1)
    elif kind == "array":
        _invalid()


def _validate(request: Any) -> None:
    """完整验证控制字段、文本、schema、JSON arguments 和历史 ID 配对。"""
    _fields(request, {"model", "messages", "tools", "thinking", "stream", "max_tokens"}, {"tool_choice"})
    if request["model"] != "deepseek-flash" or request["stream"] is not True:
        _invalid()
    if type(request["max_tokens"]) is not int or not 1 <= request["max_tokens"] <= 393216:
        _invalid()
    _fields(request["thinking"], {"type"})
    mode = request["thinking"]["type"]
    if mode not in ("enabled", "disabled"):
        _invalid()
    tools = request["tools"]
    tool_choice = request.get("tool_choice")
    if not isinstance(tools, list):
        _invalid()
    if "tool_choice" in request:
        if not tools:
            _invalid()
        if tool_choice != "auto":
            _fields(tool_choice, {"type", "function"})
            _fields(tool_choice["function"], {"name"})
            if tool_choice["type"] != "function" or not isinstance(tool_choice["function"]["name"], str):
                _invalid()
    names: set[str] = set()
    for tool in tools:
        _fields(tool, {"type", "function"})
        if tool["type"] != "function":
            _invalid()
        function = tool["function"]
        _fields(function, {"name", "parameters"}, {"description"})
        name = function["name"]
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,63}", name) or name in names:
            _invalid()
        names.add(name)
        if "description" in function:
            _text(function["description"])
        _schema(function["parameters"])
        if function["parameters"]["type"] != "object":
            _invalid()
    if "tool_choice" in request and tool_choice != "auto" and tool_choice["function"]["name"] not in names:
        _invalid()
    messages = request["messages"]
    if not isinstance(messages, list) or not messages:
        _invalid()
    seen: set[str] = set()
    pending: set[str] = set()
    for message in messages:
        _fields(message, {"role", "content"}, {"reasoning_content", "tool_calls", "tool_call_id"})
        role = message["role"]
        if role not in ("system", "user", "assistant", "tool"):
            _invalid()
        if pending and role != "tool":
            _invalid()
        if role == "assistant":
            _fields(message, {"role", "content"}, {"reasoning_content", "tool_calls"})
            calls = message.get("tool_calls", [])
            if not isinstance(calls, list) or (message["content"] is None and not calls):
                _invalid()
            if message["content"] is not None:
                _text(message["content"])
            if "reasoning_content" in message:
                _text(message["reasoning_content"])
                if not tools or mode != "enabled":
                    _invalid()
            if tools and mode == "enabled" and "reasoning_content" not in message:
                _invalid()
            if calls and not tools:
                _invalid()
            for call in calls:
                _fields(call, {"id", "type", "function"})
                call_id = call["id"]
                if not isinstance(call_id, str) or not call_id or call_id in seen or call["type"] != "function":
                    _invalid()
                seen.add(call_id)
                pending.add(call_id)
                function = call["function"]
                _fields(function, {"name", "arguments"})
                if not isinstance(function["name"], str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,63}", function["name"]):
                    _invalid()
                _text(function["arguments"])
                decode_history_tool_arguments(function["arguments"])
        elif role == "tool":
            _fields(message, {"role", "content", "tool_call_id"})
            _text(message["content"])
            call_id = message["tool_call_id"]
            if not isinstance(call_id, str) or call_id not in pending:
                _invalid()
            pending.remove(call_id)
        else:
            _fields(message, {"role", "content"})
            _text(message["content"])
    if pending or messages[-1]["role"] not in ("user", "tool", "system") or (len(messages) == 1 and messages[0]["role"] == "system"):
        _invalid()
    encoded = _json(request)
    encoded.encode("utf-8")
    if not supports_text_only_content(encoded):
        _invalid()


def _render(request: dict[str, Any]) -> str:
    """将已验证纯文本请求映射到固定第一方完整文本编码语义。"""
    messages = deepcopy(request["messages"])
    tools = request["tools"]
    thinking = request["thinking"]["type"] == "enabled"
    if tools:
        if messages[0]["role"] != "system":
            messages.insert(0, {"role": "system", "content": ""})
        messages[0]["content"] += "\n\n" + TOOLS_TEMPLATE.format(
            tool_schemas="\n".join(_json(tool["function"]) for tool in tools))
    # 连续 user 与工具结果按参考实现合并；ID 仅用于关联和排序，不是 prompt 文本。
    merged: list[dict[str, Any]] = []
    call_order: list[str] = []
    for message in messages:
        role = message["role"]
        if role == "assistant":
            call_order = [call["id"] for call in message.get("tool_calls", [])]
        if role in {"user", "tool"}:
            block = ("text", message["content"], "") if role == "user" else ("tool", message["content"], message["tool_call_id"])
            if not merged or merged[-1]["role"] != "user":
                merged.append({"role": "user", "blocks": [], "order": call_order})
            merged[-1]["blocks"].append(block)
        else:
            merged.append(message)
    last_user = max((i for i, m in enumerate(merged) if (m["role"] == "system" and i > 0)
                     or (m["role"] == "user" and any(b[0] == "text" for b in m["blocks"]))), default=-1)
    prompt = "<｜begin▁of▁sentence｜>"
    for i, message in enumerate(merged):
        role = message["role"]
        if i == 0 and (thinking or role == "system"):
            prompt += "<｜System｜>"
        if i == 0 and thinking:
            prompt += EFFORT
        if role == "system":
            prompt += ("<｜System｜>" if i else "") + message["content"]
        elif role == "user":
            blocks = message["blocks"]
            ordered = sorted((b for b in blocks if b[0] == "tool"), key=lambda b: message["order"].index(b[2]))
            results = iter(ordered)
            parts = []
            for block in blocks:
                if block[0] == "tool":
                    block = next(results)
                    parts.append("<tool_result>" + block[1] + "</tool_result>")
                else:
                    parts.append(block[1])
            prompt += "<｜User｜>" + "\n\n".join(parts)
        else:
            if thinking and (tools or i > last_user):
                prompt += message.get("reasoning_content", "") + "</think>"
            prompt += message["content"] or ""
            calls = []
            for call in message.get("tool_calls", []):
                function = call["function"]
                args = json.loads(function["arguments"])
                parameters = []
                for key, value in args.items():
                    is_string = isinstance(value, str)
                    parameters.append(f'<｜DSML｜ parameter name="{key}" string="{"true" if is_string else "false"}">'
                                      + (value if is_string else _json(value)) + '</｜DSML｜ parameter>')
                calls.append(f'<｜DSML｜ invoke name="{function["name"]}">\n' + "\n".join(parameters) + '\n</｜DSML｜ invoke>')
            if calls:
                prompt += "\n\n<｜DSML｜ calls>\n" + "\n".join(calls) + "\n</｜DSML｜ calls>"
            prompt += "<｜end▁of▁sentence｜>"
        if (i + 1 == len(merged) or merged[i + 1]["role"] == "assistant") and (role == "user" or (role == "system" and i > 0)):
            prompt += "<｜Assistant｜>" + ("<think>" if thinking and (tools or i >= last_user) else "</think>")
    return prompt


@dataclass(frozen=True)
class InputTokenCounter:
    """保存固定词表，只接受受控完整请求。

    Args:
        tokenizer: 已校验摘要的 V4.1 分词器。
    """

    tokenizer: Tokenizer

    def count_tool_body(self, content: str) -> int:
        """Count just the archive body, without provider framing or reserve."""
        return len(self.tokenizer.encode(content, add_special_tokens=False).ids)

    def estimate_tool_content(self, content: str) -> int:
        """单结果只计正文与工具标签；完整请求仍须独立校验。"""
        return len(self.tokenizer.encode(f"<tool_result>{content}</tool_result>", add_special_tokens=False).ids)

    def estimate(self, request: dict[str, Any]) -> int:
        """计量完整请求映射的参考 prompt，不包含显式 reserve。

        Args:
            request: 与待发送 HTTP 相同的受控完整请求。

        Returns:
            本地协议估算，不是供应商实际 usage 或硬上界。

        Raises:
            ValueError: 请求不属于受控纯文本 profile。
        """
        try:
            _validate(request)
            text = _render(request)
        except (ValueError, TypeError, RecursionError, UnicodeError):
            raise ValueError("请求不符合固定 V4.1 纯文本 tools profile") from None
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)


def load_tokenizer(path: str | Path) -> InputTokenCounter:
    """只加载本地固定数据，不下载、不导入工件内 Python。

    Args:
        path: 显式准备的数据目录。

    Returns:
        固定版本本地估算器。

    Raises:
        ValueError: 工件缺失、错摘要或不能加载。
    """
    try:
        data = (Path(path) / "tokenizer.json").read_bytes()
    except OSError:
        raise ValueError("FAULTLENS_TOKENIZER_PATH 缺少可读官方 JSON") from None
    validate_data("tokenizer.json", data)
    return InputTokenCounter(Tokenizer.from_str(data.decode("utf-8")))
