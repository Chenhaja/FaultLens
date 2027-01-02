"""从部署环境读取显式配置，禁止隐式模型兜底。"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import os
import math
import json
import re
from urllib.parse import urlsplit

import psycopg
from psycopg.conninfo import conninfo_to_dict

from faultlens.tokens import InputTokenCounter, load_tokenizer


DEFAULT_EVIDENCE_RETENTION_SECONDS = 2_592_000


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
        origins: 不可变的精确页面来源白名单。
        model_timeout: 单次模型总 deadline 秒数。
        max_input: 单条用户正文的 UTF-8 字节上限。
        max_context: 完整模型请求的 UTF-8 字节上限。
        max_response: 模型 HTTP 响应体字节上限。
        max_input_tokens: 含协议预留的完整输入估算上限，必须显式设置。
        max_output_tokens: 请求允许生成的最大 token 数，必须显式设置。
        model_context_tokens: 部署显式声明的上下文容量，不读取工件内窗口默认值。
        token_reserve: 正整数协议预留，已计入输入限额而非额外占用上下文。
        token_counter: 从 FAULTLENS_TOKENIZER_PATH 加载并校验的本地估算器。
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
    origins: tuple[str, ...]
    model_timeout: float
    max_input: int
    max_context: int
    max_response: int
    max_input_tokens: int
    max_output_tokens: int
    model_context_tokens: int
    token_reserve: int
    token_counter: InputTokenCounter = field(repr=False)
    conversation_concurrency: int
    sensitive_fields: tuple[str, ...] = field(repr=False)
    sensitive_patterns: tuple[str, ...] = field(repr=False)
    sensitive_secrets: tuple[str, ...] = field(repr=False)
    evidence_retention_seconds: int
    evidence_retention_max_bytes: int
    report_retention_seconds: int
    report_retention_max_bytes: int
    prometheus_url: str | None = field(default=None, repr=False)
    prometheus_username: str | None = field(default=None, repr=False)
    prometheus_password: str | None = field(default=None, repr=False)
    prometheus_bearer_token: str | None = field(default=None, repr=False)
    prometheus_timeout: float = 10.0
    prometheus_max_response: int = 1_000_000
    prometheus_max_points: int = 2000
    loki_url: str | None = field(default=None, repr=False)
    loki_username: str | None = field(default=None, repr=False)
    loki_password: str | None = field(default=None, repr=False)
    loki_bearer_token: str | None = field(default=None, repr=False)
    loki_timeout: float = 10.0
    loki_max_response: int = 1_000_000
    loki_max_entries: int = 1000
    loki_max_points: int = 2000
    allow_insecure_monitoring_http: bool = False
    tempo_url: str | None = field(default=None, repr=False)
    tempo_username: str | None = field(default=None, repr=False)
    tempo_password: str | None = field(default=None, repr=False)
    tempo_bearer_token: str | None = field(default=None, repr=False)
    tempo_timeout: float = 10.0
    tempo_max_response: int = 1_000_000
    tempo_max_traces: int = 100

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None) -> Settings:
        """读取必需配置，缺失或不支持时立即失败。

        Args:
            env: 显式部署环境；未提供时读取当前进程环境。

        Returns:
            验证后的配置对象。

        Raises:
            ValueError: 必需项缺失或取值不受支持。
        """
        env = os.environ if env is None else env

        def required(name: str) -> str:
            """只报告字段名，不在异常中包含配置值。"""
            value = env.get("FAULTLENS_" + name, "")
            if not value.strip():
                raise ValueError("缺少配置 FAULTLENS_" + name)
            return value

        thinking = required("MODEL_THINKING")
        if thinking not in {"enabled", "disabled"}:
            raise ValueError("不支持 FAULTLENS_MODEL_THINKING")
        permission = required("MODEL_ALLOW_EGRESS")
        if permission not in {"true", "false"}:
            raise ValueError("不支持 FAULTLENS_MODEL_ALLOW_EGRESS")
        url = required("MODEL_URL")
        try:
            origins_value = json.loads(required("PUBLIC_ORIGINS"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_PUBLIC_ORIGINS") from None
        if (not isinstance(origins_value, list) or not origins_value
                or not all(isinstance(item, str) and item for item in origins_value)
                or len(set(origins_value)) != len(origins_value)):
            raise ValueError("不支持 FAULTLENS_PUBLIC_ORIGINS")
        origins = tuple(origins_value)
        for name, value in (("MODEL_URL", url),):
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
        for origin in origins:
            try:
                parts = urlsplit(origin)
                port = parts.port
            except ValueError:
                raise ValueError("不支持 FAULTLENS_PUBLIC_ORIGINS") from None
            if (origin != origin.strip() or any(char.isspace() or ord(char) < 0x21 for char in origin)
                    or "\\" in origin or "?" in origin or "#" in origin
                    or parts.scheme not in {"http", "https"} or not parts.hostname
                    or parts.username is not None or parts.password is not None
                    or parts.path or parts.query or parts.fragment or parts.netloc.endswith(":")
                    or (port is not None and not 1 <= port <= 65535)):
                raise ValueError("不支持 FAULTLENS_PUBLIC_ORIGINS")
        try:
            timeout = float(env.get("FAULTLENS_MODEL_TIMEOUT_SECONDS", "60"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_MODEL_TIMEOUT_SECONDS") from None
        if not math.isfinite(timeout) or not 0 < timeout <= 600:
            raise ValueError("不支持 FAULTLENS_MODEL_TIMEOUT_SECONDS")
        def limit(name: str, default: int) -> int:
            """局部限额仅接受有限范围的正整数。"""
            try:
                value = int(env.get("FAULTLENS_" + name, str(default)))
            except ValueError:
                raise ValueError("不支持 FAULTLENS_" + name) from None
            if not 1 <= value <= 16_777_216:
                raise ValueError("不支持 FAULTLENS_" + name)
            return value

        def retention_limit(name: str, default: int, maximum: int) -> int:
            """保留期限与总容量接受有界正整数。"""
            try:
                value = int(env.get("FAULTLENS_" + name, str(default)))
            except ValueError:
                raise ValueError("不支持 FAULTLENS_" + name) from None
            if not 1 <= value <= maximum:
                raise ValueError("不支持 FAULTLENS_" + name)
            return value

        def token_limit(name: str) -> int:
            """部署 token 限额必须显式设置为正整数。"""
            value = required(name)
            if not re.fullmatch(r"[0-9]+", value) or len(value) > 8:
                raise ValueError("不支持 FAULTLENS_" + name)
            parsed = int(value)
            if not 1 <= parsed <= 16_777_216:
                raise ValueError("不支持 FAULTLENS_" + name)
            return parsed

        def strings(name: str, default: str) -> tuple[str, ...]:
            """校验敏感规则列表，异常不回显内容。"""
            try:
                value = json.loads(env.get("FAULTLENS_" + name, default))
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
        model_name = required("MODEL_NAME")
        if model_name != "deepseek-flash":
            raise ValueError("FAULTLENS_MODEL_NAME 与固定 V4.1 tokenizer 不匹配")
        max_input_tokens = token_limit("MAX_INPUT_TOKENS")
        max_output_tokens = token_limit("MAX_OUTPUT_TOKENS")
        model_context_tokens = token_limit("MODEL_CONTEXT_TOKENS")
        token_reserve = token_limit("TOKEN_RESERVE")
        if max_output_tokens > 393216:
            raise ValueError("MAX_OUTPUT_TOKENS 超出固定 profile 支持的协议上限")
        # 官方窗口标为 1M；本地保守限制为十进制一百万，不猜测其精确换算。
        if model_context_tokens > 1_000_000:
            raise ValueError("MODEL_CONTEXT_TOKENS 超出固定 profile 的本地支持容量")
        # 预留属于输入预算，避免在上下文容量校验中重复计入。
        if token_reserve >= max_input_tokens:
            raise ValueError("FAULTLENS_TOKEN_RESERVE 必须小于 MAX_INPUT_TOKENS")
        if max_input_tokens + max_output_tokens > model_context_tokens:
            raise ValueError("MAX_INPUT_TOKENS 与 MAX_OUTPUT_TOKENS 之和不能超过 MODEL_CONTEXT_TOKENS")
        token_counter = load_tokenizer(required("TOKENIZER_PATH"))
        prometheus_url = env.get("FAULTLENS_PROMETHEUS_URL", "").strip() or None
        insecure_monitoring_http = env.get("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", "false")
        if insecure_monitoring_http not in {"true", "false"}:
            raise ValueError("不支持 FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP")
        allow_insecure_monitoring_http = insecure_monitoring_http == "true"
        prometheus_username = env.get("FAULTLENS_PROMETHEUS_USERNAME", "").strip() or None
        prometheus_password = env.get("FAULTLENS_PROMETHEUS_PASSWORD", "") or None
        prometheus_bearer_token = env.get("FAULTLENS_PROMETHEUS_BEARER_TOKEN", "") or None
        if prometheus_url is not None:
            try:
                prometheus_parts = urlsplit(prometheus_url)
                prometheus_port = prometheus_parts.port
            except ValueError:
                raise ValueError("不支持 FAULTLENS_PROMETHEUS_URL") from None
            if (prometheus_parts.scheme not in {"http", "https"} or not prometheus_parts.hostname
                    or prometheus_parts.username or prometheus_parts.password or prometheus_parts.query
                    or prometheus_parts.fragment or prometheus_parts.path not in {"", "/"}
                    or (prometheus_parts.scheme == "http" and not (
                        prometheus_parts.hostname in {"localhost", "127.0.0.1", "::1"}
                        or (allow_insecure_monitoring_http and prometheus_parts.hostname == "prometheus")
                    ))):
                raise ValueError("不支持 FAULTLENS_PROMETHEUS_URL")
            if prometheus_port is not None and not 1 <= prometheus_port <= 65535:
                raise ValueError("不支持 FAULTLENS_PROMETHEUS_URL")
            if (prometheus_username is None) != (prometheus_password is None):
                raise ValueError("Prometheus 用户名密码必须同时配置")
            if prometheus_bearer_token is not None and not prometheus_bearer_token.strip():
                raise ValueError("不支持 FAULTLENS_PROMETHEUS_BEARER_TOKEN")
        elif any(value is not None for value in (prometheus_username, prometheus_password, prometheus_bearer_token)):
            raise ValueError("Prometheus 认证不能脱离 URL 配置")
        try:
            prometheus_timeout = float(env.get("FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS", "10"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS") from None
        if not math.isfinite(prometheus_timeout) or not 0 < prometheus_timeout <= 60:
            raise ValueError("不支持 FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS")
        prometheus_max_response = limit("PROMETHEUS_MAX_RESPONSE_BYTES", 1_000_000)
        if prometheus_max_response < 256:
            raise ValueError("FAULTLENS_PROMETHEUS_MAX_RESPONSE_BYTES 必须至少为 256")
        prometheus_max_points = limit("PROMETHEUS_MAX_POINTS", 2000)
        if prometheus_max_points < 2:
            raise ValueError("不支持 FAULTLENS_PROMETHEUS_MAX_POINTS")
        loki_url = env.get("FAULTLENS_LOKI_URL", "").strip() or None
        loki_username = env.get("FAULTLENS_LOKI_USERNAME", "").strip() or None
        loki_password = env.get("FAULTLENS_LOKI_PASSWORD", "") or None
        loki_bearer_token = env.get("FAULTLENS_LOKI_BEARER_TOKEN", "") or None
        if loki_url is not None:
            try:
                loki_parts = urlsplit(loki_url)
                loki_port = loki_parts.port
            except ValueError:
                raise ValueError("不支持 FAULTLENS_LOKI_URL") from None
            if (loki_parts.scheme not in {"http", "https"} or not loki_parts.hostname
                    or loki_parts.username or loki_parts.password or loki_parts.query
                    or loki_parts.fragment or loki_parts.path not in {"", "/"}
                    or (loki_parts.scheme == "http" and not (
                        loki_parts.hostname in {"localhost", "127.0.0.1", "::1"}
                        or (allow_insecure_monitoring_http and loki_parts.hostname == "loki")
                    ))):
                raise ValueError("不支持 FAULTLENS_LOKI_URL")
            if loki_port is not None and not 1 <= loki_port <= 65535:
                raise ValueError("不支持 FAULTLENS_LOKI_URL")
            if (loki_username is None) != (loki_password is None):
                raise ValueError("Loki 用户名密码必须同时配置")
            if loki_bearer_token is not None and not loki_bearer_token.strip():
                raise ValueError("不支持 FAULTLENS_LOKI_BEARER_TOKEN")
        elif any(value is not None for value in (loki_username, loki_password, loki_bearer_token)):
            raise ValueError("Loki 认证不能脱离 URL 配置")
        try:
            loki_timeout = float(env.get("FAULTLENS_LOKI_TIMEOUT_SECONDS", "10"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_LOKI_TIMEOUT_SECONDS") from None
        if not math.isfinite(loki_timeout) or not 0 < loki_timeout <= 60:
            raise ValueError("不支持 FAULTLENS_LOKI_TIMEOUT_SECONDS")
        loki_max_response = limit("LOKI_MAX_RESPONSE_BYTES", 1_000_000)
        if loki_max_response < 256:
            raise ValueError("FAULTLENS_LOKI_MAX_RESPONSE_BYTES 必须至少为 256")
        loki_max_entries = limit("LOKI_MAX_ENTRIES", 1000)
        loki_max_points = limit("LOKI_MAX_POINTS", 2000)
        if loki_max_points < 2:
            raise ValueError("不支持 FAULTLENS_LOKI_MAX_POINTS")
        tempo_url = env.get("FAULTLENS_TEMPO_URL", "").strip() or None
        tempo_username = env.get("FAULTLENS_TEMPO_USERNAME", "").strip() or None
        tempo_password = env.get("FAULTLENS_TEMPO_PASSWORD", "") or None
        tempo_bearer_token = env.get("FAULTLENS_TEMPO_BEARER_TOKEN", "") or None
        if tempo_url is not None:
            try:
                tempo_parts = urlsplit(tempo_url)
                tempo_port = tempo_parts.port
            except ValueError:
                raise ValueError("不支持 FAULTLENS_TEMPO_URL") from None
            if (tempo_parts.scheme not in {"http", "https"} or not tempo_parts.hostname
                    or tempo_parts.username or tempo_parts.password or tempo_parts.query
                    or tempo_parts.fragment or tempo_parts.path not in {"", "/"}
                    or (tempo_parts.scheme == "http" and not (
                        tempo_parts.hostname in {"localhost", "127.0.0.1", "::1"}
                        or (allow_insecure_monitoring_http and tempo_parts.hostname == "tempo")
                    ))):
                raise ValueError("不支持 FAULTLENS_TEMPO_URL")
            if tempo_port is not None and not 1 <= tempo_port <= 65535:
                raise ValueError("不支持 FAULTLENS_TEMPO_URL")
            if (tempo_username is None) != (tempo_password is None):
                raise ValueError("Tempo 用户名密码必须同时配置")
            if tempo_bearer_token is not None and not tempo_bearer_token.strip():
                raise ValueError("不支持 FAULTLENS_TEMPO_BEARER_TOKEN")
        elif any(value is not None for value in (tempo_username, tempo_password, tempo_bearer_token)):
            raise ValueError("Tempo 认证不能脱离 URL 配置")
        try:
            tempo_timeout = float(env.get("FAULTLENS_TEMPO_TIMEOUT_SECONDS", "10"))
        except ValueError:
            raise ValueError("不支持 FAULTLENS_TEMPO_TIMEOUT_SECONDS") from None
        if not math.isfinite(tempo_timeout) or not 0 < tempo_timeout <= 60:
            raise ValueError("不支持 FAULTLENS_TEMPO_TIMEOUT_SECONDS")
        tempo_max_response = limit("TEMPO_MAX_RESPONSE_BYTES", 1_000_000)
        if tempo_max_response < 256:
            raise ValueError("FAULTLENS_TEMPO_MAX_RESPONSE_BYTES 必须至少为 256")
        tempo_max_traces = limit("TEMPO_MAX_TRACES", 100)
        evidence_retention_seconds = retention_limit("EVIDENCE_RETENTION_SECONDS", DEFAULT_EVIDENCE_RETENTION_SECONDS, 315_360_000)
        evidence_retention_max_bytes = retention_limit("EVIDENCE_RETENTION_MAX_BYTES", 536_870_912, 1_099_511_627_776)
        report_retention_seconds = retention_limit("REPORT_RETENTION_SECONDS", 31_536_000, 315_360_000)
        report_retention_max_bytes = retention_limit("REPORT_RETENTION_MAX_BYTES", 134_217_728, 1_099_511_627_776)
        return cls(dsn, required("AUTH_USER"), required("AUTH_PASSWORD"), url,
                   model_name, required("MODEL_API_KEY"), thinking, permission == "true", origins, timeout,
                   limit("MAX_INPUT_BYTES", 16384), limit("MAX_CONTEXT_BYTES", 65536), limit("MAX_RESPONSE_BYTES", 262144),
                   max_input_tokens, max_output_tokens, model_context_tokens, token_reserve, token_counter,
                   concurrency, fields, patterns, strings("SENSITIVE_SECRETS", "[]"),
                   evidence_retention_seconds, evidence_retention_max_bytes, report_retention_seconds, report_retention_max_bytes,
                   prometheus_url,
                   prometheus_username, prometheus_password, prometheus_bearer_token, prometheus_timeout,
                   prometheus_max_response, prometheus_max_points, loki_url,
                   loki_username, loki_password, loki_bearer_token, loki_timeout,
                   loki_max_response, loki_max_entries, loki_max_points, allow_insecure_monitoring_http,
                   tempo_url, tempo_username, tempo_password, tempo_bearer_token, tempo_timeout,
                   tempo_max_response, tempo_max_traces)
