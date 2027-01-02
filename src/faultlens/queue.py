"""API 与 Worker 共用唯一任务定义，不共享进程连接。"""
from __future__ import annotations

from typing import Any

import procrastinate
from procrastinate.tasks import Task

from faultlens.config import Settings


def create_conversation_queue(settings: Settings, execute: Any = None) -> tuple[procrastinate.App, Task[Any, Any, Any]]:
    """Register the only production task, without automatic retries."""
    app = procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=settings.dsn))

    @app.task(name="faultlens.answer", queue="conversations", retry=False, pass_context=True)
    async def answer(context: procrastinate.JobContext, turn_id: str) -> None:
        """将持久会话任务交给 Worker 执行。"""
        if execute is None:
            raise RuntimeError("HTTP 进程禁止执行模型任务")
        await execute(turn_id, context.job.id)

    return app, answer


def create_queue(settings: Settings, execute: Any = None, execute_investigation: Any = None) -> tuple[procrastinate.App, Task[Any, Any, Any], Task[Any, Any, Any]]:
    """Also register the independent evaluator task under its existing name."""
    app, answer = create_conversation_queue(settings, execute)

    @app.task(name="faultlens.investigate", queue="investigations", retry=False, pass_context=True)
    async def investigate(context: procrastinate.JobContext, investigation_id: str) -> None:
        """Dispatch only to an explicitly supplied evaluator callback."""
        if execute_investigation is None:
            raise RuntimeError("独立调查任务仅由 RCAEval Worker 执行")
        await execute_investigation(investigation_id, context.job.id)

    return app, answer, investigate
