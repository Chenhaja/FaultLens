"""只记录固定字段及安全堆栈的 JSON Lines 日志。"""
from contextvars import ContextVar
from datetime import datetime, timezone
import json
import logging
import sys
import traceback
from typing import Any

request_id: ContextVar[str | None] = ContextVar("request_id", default=None)


class SafeJsonFormatter(logging.Formatter):
    """输出固定结构，第三方异常不回显响应、SQL 参数或凭证。"""

    def format(self, record: logging.LogRecord) -> str:
        """将记录转换为不含原始异常文本的 JSON。

        Args:
            record: 日志记录。

        Returns:
            单行结构化日志。
        """
        owned = record.name.startswith("faultlens")
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(), "level": record.levelname,
            "service": "faultlens", "environment": "deployment", "logger": record.name,
            "event": getattr(record, "event", "dependency_event"),
            "message": record.getMessage() if owned else "依赖组件事件（不记录原文）",
            "request_id": request_id.get(),
        }
        for key in ("worker_run_id", "attempt_id", "job_id", "exit_code", "turn_id", "method", "path", "status_code", "duration_ms", "input_bytes", "output_bytes", "count", "error_code", "sensitive_count", "estimated_input_tokens", "token_count_method", "token_reserve", "max_input_tokens", "max_output_tokens", "model_context_tokens", "investigation_id", "model_round", "report_id", "sensitive_processed"):
            if hasattr(record, key):
                payload[key] = getattr(record, key)
        if record.exc_info and record.exc_info[0]:
            payload["exception_type"] = record.exc_info[0].__name__
            payload["stack"] = [{"file": frame.filename, "line": frame.lineno, "function": frame.name} for frame in traceback.extract_tb(record.exc_info[2])]
        return json.dumps(payload, ensure_ascii=False)


def configure_logging() -> None:
    """统一当前进程的日志输出，不启用请求原文日志。"""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(SafeJsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "httpx", "httpcore", "procrastinate", "psycopg.pool"):
        logger = logging.getLogger(name)
        logger.handlers = []
        logger.propagate = True
