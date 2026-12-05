"""从部署环境读取显式配置，禁止隐式模型兜底。"""
from __future__ import annotations

from dataclasses import dataclass, field
import os
import math
import json
import re
from urllib.parse import urlsplit

import psycopg
from psycopg.conninfo import conninfo_to_dict


@dataclass(frozen=True)
class Settings:
    """保存经过校验的部署配置，秘密不参与对象展示。

    Args:
        dsn: PostgreSQL 连接配置。
        auth_user: Basic 用户名。
        auth_password: Basic 密码。
        model_url: 完整 Chat Completions 地址。
        model_name: 显式模型名。
        model_key: 外部模型凭证。
        thinking: 显式思考模式。
        allow_egress: 部署方的外发许可。
        origin: 唯一允许的页面来源。
        model_timeout: 单次模型总 deadline 秒数。
        max_input: 单条用户正文的 UTF-8 字节上限。
        max_context: 完整模型请求的 UTF-8 字节上限。
        max_response: 模型 HTTP 响应体字节上限。
        conversation_concurrency: 单个 Worker 内的会话处理并发。
        sensitive_fields: 需遮蔽的字段名称。
        sensitive_patterns: 部署者批准的敏感文本正则。
        sensitive_secrets: 额外已知秘密，仅通过部署 secret 注入。
    """

    dsn: str = field(repr=False)
    auth_user: str = field(repr=False)
    auth_password: str = field(repr=False)
    model_url: str = field(repr=False)
    model_name: str
    model_key: str = field(repr=False)
    thinking: str
    allow_egress: bool
    origin: str
    model_timeout: float
    max_input: int
    max_context: int
    max_response: int
    conversation_concurrency: int
    sensitive_fields: tuple[str, ...] = field(repr=False)
    sensitive_patterns: tuple[str, ...] = field(repr=False)
    sensitive_secrets: tuple[str, ...] = field(repr=False)

    @classmethod
    def load(cls) -> Settings:
        """读取必需配置，缺失或不支持时立即失败。

        Returns:
            验证后的配置对象。

        Raises:
            ValueError: 必需项缺失或取值不受支持。
        """
        def required(name: str) -> str:
            """只报告字段名，不在异常中包含配置值。"""
            value = os.environ.get("FAULTLENS_" + name, "")
            if not value.strip():
                raise ValueError("缺少配置 FAULTLENS_" + name)
            return value

        thinking = required("MODEL_THINKING")
        if thinking not in {"enabled", "disabled"}:
            raise ValueError("不支持 FAULTLENS_MODEL_THINKING")
        permission = required("MODEL_ALLOW_EGRESS")
        if permission not in {"true", "false"}:
            raise ValueError("不支持 FAULTLENS_MODEL_ALLOW_EGRESS")
        url, origin = required("MODEL_URL"), required("PUBLIC_ORIGIN")
        for name, value in (("MODEL_URL", url), ("PUBLIC_ORIGIN", origin)):
            try:
                parts = urlsplit(value)
                port = parts.port
            except ValueError:
                raise ValueError("不支持 FAULTLENS_" + name) from None
            if port is not None and not 1 <= port <= 65535:
                raise ValueError("不支持 FAULTLENS_" + name)
            if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
                raise ValueError("不支持 FAULTLENS_" + name)
            if parts.scheme == "http" and parts.hostname not in {"localhost", "127.0.0.1", "::1"}:
                raise ValueError("非回环服务必须使用 HTTPS")
            if name == "PUBLIC_ORIGIN" and parts.path:
                raise ValueError("PUBLIC_ORIGIN 不能包含路径")
        try:
            timeout = float(os.environ.get("FAULTLENS_MODEL_TIMEOUT_SECONDS", "60"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_MODEL_TIMEOUT_SECONDS") from None
        if not math.isfinite(timeout) or not 0 < timeout <= 600:
            raise ValueError("不支持 FAULTLENS_MODEL_TIMEOUT_SECONDS")
        def limit(name: str, default: int) -> int:
            """局部限额仅接受有限范围的正整数。"""
            try:
                value = int(os.environ.get("FAULTLENS_" + name, str(default)))
            except ValueError:
                raise ValueError("不支持 FAULTLENS_" + name) from None
            if not 1 <= value <= 16_777_216:
                raise ValueError("不支持 FAULTLENS_" + name)
            return value

        def strings(name: str, default: str) -> tuple[str, ...]:
            """校验敏感规则列表，异常不回显内容。"""
            try:
                value = json.loads(os.environ.get("FAULTLENS_" + name, default))
            except ValueError:
                raise ValueError("不支持 FAULTLENS_" + name) from None
            if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
                raise ValueError("不支持 FAULTLENS_" + name)
            return tuple(value)

        fields = strings("SENSITIVE_FIELDS", '["password","api_key","token","authorization","secret"]')
        patterns = strings("SENSITIVE_PATTERNS", "[]")
        for pattern in patterns:
            try:
                compiled = re.compile(pattern)
            except re.error:
                raise ValueError("不支持 FAULTLENS_SENSITIVE_PATTERNS") from None
            if compiled.search(""):
                raise ValueError("敏感模式不能匹配空文本")
        dsn = required("DATABASE_DSN")
        try:
            conninfo_to_dict(dsn)
        except psycopg.Error:
            raise ValueError("不支持 FAULTLENS_DATABASE_DSN") from None
        concurrency = limit("CONVERSATION_CONCURRENCY", 1)
        if concurrency > 4:
            raise ValueError("会话执行并发必须为 1 到 4")
        return cls(dsn, required("AUTH_USER"), required("AUTH_PASSWORD"), url,
                   required("MODEL_NAME"), required("MODEL_API_KEY"), thinking, permission == "true", origin, timeout,
                   limit("MAX_INPUT_BYTES", 16384), limit("MAX_CONTEXT_BYTES", 65536), limit("MAX_RESPONSE_BYTES", 262144),
                   concurrency, fields, patterns, strings("SENSITIVE_SECRETS", "[]"))
