"""Render server-authored Turn input notes only in the model view."""
from collections.abc import Mapping
from typing import Any


RETRY_CONTINUATION = "Retry the original user input associated with this attempt."

_INTERRUPTED = (
    "[处理附注：之前一轮因执行进程退出而中断，未交付回答，且不会自动继续。"
    "未确认的工具调用结果未知；不能据此断定已执行、未执行或成功。]"
)


def render_input_note(user_content: str, note: Mapping[str, Any] | None) -> str:
    """Keep note text stable across cold and hot rendering and preserve user text."""
    if not note or note.get("kind") != "interrupted_turn":
        return user_content
    return f"{_INTERRUPTED}\n\n{user_content}" if user_content else _INTERRUPTED
