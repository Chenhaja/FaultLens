"""固定官方 V4 JSON 与模板的本地输入估算，不代表供应商账单。"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

from jinja2 import StrictUndefined, Template
from jinja2.sandbox import ImmutableSandboxedEnvironment
from tokenizers import Tokenizer

TOKENIZER_URL = "https://cdn.deepseek.com/api-docs/deepseek_v4_tokenizer.zip"
ARCHIVE_SHA256 = "e7310d1dafe0a86d8a5629fe78a7c763760f651db9b8682718a1781dcd6fe495"
FILE_SHA256 = {
    "tokenizer.json": "89085f12ef79460ac5f66d1119325ddfc694b4ab209d80bbd81d35f081dc9614",
    "tokenizer_config.json": "841f8cf146e3f0ad1082594a31f68ecf7608c20467ef355081333d85bbaeb1cb",
}
TOKEN_COUNT_METHOD = "estimated_deepseek_v4_text_chat_template_v1"


def validate_data(name: str, data: bytes) -> None:
    """验证允许的官方 JSON 文件摘要，不执行工件内代码。

    Args:
        name: 固定 JSON 工件名称。
        data: 文件原始字节。

    Raises:
        ValueError: 名称或摘要不匹配。
    """
    if name not in FILE_SHA256 or hashlib.sha256(data).hexdigest() != FILE_SHA256[name]:
        raise ValueError("官方 tokenizer JSON 摘要不匹配")


@dataclass(frozen=True)
class InputTokenCounter:
    """保存已验证的本地分词器及沙箱模板，只支持纯文本消息。

    Args:
        tokenizer: 从固定摘要 JSON 加载的分词器。
        template: 从固定摘要配置加载的官方聊天模板。
        bos_token: 官方句首标记。
    """

    tokenizer: Tokenizer
    template: Template
    bos_token: str

    def estimate(self, messages: list[dict[str, str]]) -> int:
        """按官方文本模板包装完整历史和生成提示，再估算输入 token。

        Args:
            messages: 仅含 system/user/assistant role 与文本 content 的消息。

        Returns:
            本地估算 token 数，不含显式协议预留，不保证与账单一致。

        Raises:
            ValueError: 输入不是当前支持的纯文本协议。
        """
        if not messages or any(
            set(message) != {"role", "content"}
            or message["role"] not in {"system", "user", "assistant"}
            or not isinstance(message["content"], str)
            for message in messages
        ):
            raise ValueError("token 估算仅支持 role/content 纯文本消息")
        text = self.template.render(messages=messages, bos_token=self.bos_token, add_generation_prompt=True)
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)


def load_tokenizer(path: str | Path) -> InputTokenCounter:
    """只从显式本地目录读取并验证官方 JSON，正常运行绝不联网。

    Args:
        path: 包含两个官方 JSON 文件的目录。

    Returns:
        固定版本本地输入估算器。

    Raises:
        ValueError: 工件缺失、摘要错误或不能加载。
    """
    try:
        files = {name: (Path(path) / name).read_bytes() for name in FILE_SHA256}
    except OSError:
        raise ValueError("FAULTLENS_TOKENIZER_PATH 缺少可读官方 JSON") from None
    for name, data in files.items():
        validate_data(name, data)
    # 解析经过校验的同一份字节，避免校验后重开文件造成摘要与加载内容不一致。
    try:
        tokenizer = Tokenizer.from_str(files["tokenizer.json"].decode("utf-8"))
        config = json.loads(files["tokenizer_config.json"])
        environment = ImmutableSandboxedEnvironment(undefined=StrictUndefined, trim_blocks=True, lstrip_blocks=True)
        template = environment.from_string(config["chat_template"])
        return InputTokenCounter(tokenizer, template, config["bos_token"]["content"])
    except Exception:
        raise ValueError("官方 tokenizer JSON 加载失败") from None
