"""仅为官方工件加载与纯 token 协议补充窄测试，业务验收仍走 HTTP。"""
from pathlib import Path
from typing import Any

import httpx
import pytest

from faultlens import prepare_tokenizer as preparation
from faultlens.tokens import load_tokenizer

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / ".local" / "deepseek-v4"


@pytest.mark.parametrize("messages,expected", [
    ([{"role": "user", "content": "你好"}], 4),
    ([{"role": "user", "content": "Hello world"}], 5),
    ([{"role": "user", "content": "🙂🚀"}], 7),
    ([{"role": "user", "content": "第一问"}, {"role": "assistant", "content": "模型审计回答"}, {"role": "user", "content": "第二问"}], 13),
])
def test_official_text_token_literals(messages: list[dict[str, str]], expected: int) -> None:
    """用独立固定数字校验完整文本模板及生成提示，不用实现自算预期。

    Args:
        messages: 固定纯文本角色消息。
        expected: 从独立包装字面量得到的固定 token 数。
    """
    assert load_tokenizer(DATA).estimate(messages) == expected


@pytest.mark.parametrize("messages", [
    [], [{"role": "tool", "content": "工具内容"}],
    [{"role": "user", "content": "文本", "other": "不支持"}],
    [{"role": "user"}],
])
def test_unsupported_text_protocol_fails(messages: list[dict[str, str]]) -> None:
    """不支持的消息形式明确失败，不回退到字节估算。

    Args:
        messages: 当前协议不支持的消息列表。
    """
    with pytest.raises(ValueError, match="纯文本"):
        load_tokenizer(DATA).estimate(messages)


def test_literal_template_keeps_system_roles_and_generation_prompt() -> None:
    """独立文本字面量验证系统消息合并、助手结束标记和生成提示。"""
    counter = load_tokenizer(DATA)
    messages = [
        {"role": "system", "content": "系统一"}, {"role": "system", "content": "系统二"},
        {"role": "user", "content": "Hello world"}, {"role": "assistant", "content": "你好"},
        {"role": "user", "content": "🙂🚀"},
    ]
    assert counter.template.render(messages=messages, bos_token=counter.bos_token, add_generation_prompt=True) == (
        "<｜begin▁of▁sentence｜>系统一\n\n系统二<｜User｜>Hello world"
        "<｜Assistant｜>你好<｜end▁of▁sentence｜><｜User｜>🙂🚀<｜Assistant｜>"
    )


@pytest.mark.parametrize("maximum,error", [(128 * 1024 * 1024, "摘要"), (4, "准备限额")])
def test_preparation_rejects_untrusted_archive_without_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, maximum: int, error: str,
) -> None:
    """准备命令遇到错摘要或过大下载立即失败，不写任何工件。

    Args:
        tmp_path: 本用例的隔离目录。
        monkeypatch: 仅用于替换工件下载边界。
        maximum: 本用例的下载体积限额。
        error: 应明确暴露的校验失败原因。
    """
    original_client = httpx.Client
    transport = httpx.MockTransport(lambda request: httpx.Response(200, content=b"untrusted archive"))

    def local_client(**kwargs: Any) -> httpx.Client:
        """只替换工件下载边界，不连接公网。"""
        return original_client(transport=transport, **kwargs)

    monkeypatch.setattr(preparation.httpx, "Client", local_client)
    monkeypatch.setattr(preparation, "MAX_ARCHIVE_BYTES", maximum)
    destination = tmp_path / "not-created"
    with pytest.raises(ValueError, match=error):
        preparation.prepare_tokenizer(destination)
    assert not destination.exists()
