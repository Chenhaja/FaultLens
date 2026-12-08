"""API 与 Worker 共用唯一任务定义，不共享进程连接。"""
from __future__ import annotations

from typing import Any

import procrastinate
from procrastinate.tasks import Task

from faultlens.config import Settings


def create_queue(settings: Settings, execute: Any = None, execute_investigation: Any = None) -> tuple[procrastinate.App, Task[Any, Any, Any], Task[Any, Any, Any]]:
    """注册会话及独立调查任务，均显式禁止队列自动重试。

    Args:
        settings: 部署配置。
        execute: 仅 Worker 提供的会话执行函数。
        execute_investigation: 仅 Worker 提供的调查执行函数。

    Returns:
        原生队列应用、会话任务与调查任务。
    """
    app = procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=settings.dsn))

    @app.task(name="faultlens.answer", queue="conversations", retry=False, pass_context=True)
    async def answer(context: procrastinate.JobContext, turn_id: str) -> None:
        """将持久会话任务交给 Worker 执行。"""
        if execute is None:
            raise RuntimeError("HTTP 进程禁止执行模型任务")
        await execute(turn_id, context.job.id)

    @app.task(name="faultlens.investigate", queue="investigations", retry=False, pass_context=True)
    async def investigate(context: procrastinate.JobContext, investigation_id: str) -> None:
        """将持久调查任务交给 Worker 执行。"""
        if execute_investigation is None:
            raise RuntimeError("HTTP 进程禁止执行调查任务")
        await execute_investigation(investigation_id, context.job.id)

    return app, answer, investigate
