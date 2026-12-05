"""API 与 Worker 共用唯一任务定义，不共享进程连接。"""
from __future__ import annotations

from typing import Any

import procrastinate
from procrastinate.tasks import Task

from faultlens.config import Settings


def create_queue(settings: Settings, execute: Any = None) -> tuple[procrastinate.App, Task[Any, Any, Any]]:
    """注册唯一普通会话任务及显式禁止重试。

    Args:
        settings: 部署配置。
        execute: 仅 Worker 进程提供的实际执行函数。

    Returns:
        原生队列应用与任务定义。
    """
    app = procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=settings.dsn))

    @app.task(name="faultlens.answer", queue="conversations", retry=False)
    async def answer(turn_id: str) -> None:
        """将已持久化处理交给 Worker 执行。

        Args:
            turn_id: 已在接收事务保存的处理标识。

        Raises:
            RuntimeError: API 进程错误执行任务。
        """
        if execute is None:
            raise RuntimeError("HTTP 进程禁止执行模型任务")
        await execute(turn_id)

    return app, answer
