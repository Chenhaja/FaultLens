"""部署端明确规则驱动的敏感处理，不承诺识别任意秘密。"""
from __future__ import annotations

import json
import logging
import re
from typing import Any

from psycopg.conninfo import conninfo_to_dict

from faultlens.config import Settings

MASK = "[REDACTED]"
logger = logging.getLogger("faultlens.safety")


class SensitiveFailure(ValueError):
    """内容无法按配置安全处理时拒绝持久化或外发。"""


class SensitivePolicy:
    """对正式文本和完整模型对象执行同一套可审计处理。

    Args:
        settings: 包含已知秘密和运维规则的配置。
    """

    def __init__(self, settings: Settings) -> None:
        """编译可信部署规则并收集显式配置中的已知秘密。

        Args:
            settings: 已校验的连接凭证与敏感处理规则。
        """
        database_password = str(conninfo_to_dict(settings.dsn).get("password", ""))
        # Source credentials must not survive an upstream echo in observation
        # data or a model response. Username can legitimately be a label.
        source_secrets = (getattr(settings, "prometheus_password", None),
                          getattr(settings, "prometheus_bearer_token", None),
                          getattr(settings, "loki_password", None),
                          getattr(settings, "loki_bearer_token", None),
                          getattr(settings, "tempo_password", None),
                          getattr(settings, "tempo_bearer_token", None))
        self.secrets = sorted({value for value in (settings.auth_password, settings.model_key, database_password,
                                                   *source_secrets, *settings.sensitive_secrets) if value},
                              key=len, reverse=True)
        self.fields = {value.casefold() for value in settings.sensitive_fields}
        self.patterns = [re.compile(pattern) for pattern in settings.sensitive_patterns]
        self.field_pattern = re.compile(r'(?i)(?<![\w])(?:' + "|".join(re.escape(value) for value in self.fields) + r''')["']?\s*[:=]\s*[^\r\n]*''') if self.fields else None

    def process(self, value: Any) -> tuple[Any, int]:
        """处理允许留存的内容并记录处理事实与数量。

        Args:
            value: 输入文本或模型完整响应。

        Returns:
            已处理内容与替换计数。

        Raises:
            SensitiveFailure: 深度或字段表示无法安全处理。
        """
        count = 0

        def walk(item: Any, depth: int = 0) -> Any:
            """递归处理 JSON 字段及嵌套的正式文本。"""
            nonlocal count
            if depth > 32:
                raise SensitiveFailure("内容嵌套过深")
            if isinstance(item, dict):
                result = {}
                for key, child in item.items():
                    safe_key = walk(key, depth + 1)
                    if key.casefold() in self.fields:
                        result[safe_key] = MASK
                        count += 1
                    else:
                        result[safe_key] = walk(child, depth + 1)
                return result
            if isinstance(item, list):
                return [walk(child, depth + 1) for child in item]
            if not isinstance(item, str):
                return item
            text = item
            if text.lstrip().startswith(("{", "[")):
                try:
                    nested = json.loads(text)
                except (ValueError, RecursionError):
                    if self.field_pattern and self.field_pattern.search(text):
                        raise SensitiveFailure("敏感字段不是受支持的 JSON") from None
                else:
                    if isinstance(nested, (dict, list)):
                        before = count
                        safe = walk(nested, depth + 1)
                        return json.dumps(safe, ensure_ascii=False) if count != before else text
            for secret in self.secrets:
                count += text.count(secret)
                text = text.replace(secret, MASK)
            for pattern in self.patterns:
                text, n = pattern.subn(MASK, text)
                count += n
            if self.field_pattern:
                text, n = self.field_pattern.subn(MASK, text)
                count += n
            return text

        try:
            result = walk(value)
        except RecursionError:
            raise SensitiveFailure("内容嵌套过深") from None
        if count:
            logger.info("已按部署规则处理敏感内容", extra={"event": "sensitive_processed", "count": count})
        return result, count
