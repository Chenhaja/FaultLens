"""受控 Loki HTTP API adapter；地址与凭证只来自部署配置。"""
from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
import json
import math
import time
from typing import Any, cast
from urllib.parse import urlsplit

import httpx


class LokiFailure(RuntimeError):
    """Loki 查询或响应未满足受控协议。"""

    def __init__(self, code: str, *, retryable: bool = False) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable


class LokiAdapter:
    """访问一个部署配置的 Loki API，并落实单次资源边界。"""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 10,
        max_response_bytes: int = 1_000_000,
        max_entries: int = 1000,
        max_points: int = 2000,
        username: str | None = None,
        password: str | None = None,
        bearer_token: str | None = None,
        allow_egress: bool = True,
        allow_insecure_monitoring_http: bool = False,
        transport: httpx.BaseTransport | None = None,
        admit: Callable[[], None] | None = None,
    ) -> None:
        parts = urlsplit(base_url)
        if (
            parts.scheme not in {"http", "https"}
            or not parts.hostname
            or parts.username
            or parts.password
            or parts.query
            or parts.fragment
            or parts.path not in {"", "/"}
            or (parts.scheme == "http" and parts.hostname not in {"localhost", "127.0.0.1", "::1"} and not (allow_insecure_monitoring_http and parts.hostname == "loki") and not (transport is not None and parts.hostname.endswith(".test")))
        ):
            raise ValueError("Loki 地址不受支持")
        if (username is not None) != (password is not None) or (bearer_token is not None and not bearer_token.strip()):
            raise ValueError("Loki 认证配置不完整")
        if not 0 < timeout_seconds <= 60 or max_response_bytes < 256 or not 1 <= max_entries <= 10000 or max_points < 2:
            raise ValueError("Loki 限额无效")
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes
        self.max_entries = max_entries
        self.max_points = max_points
        self.auth = (username, password) if username is not None and password is not None else None
        self.headers = {"Authorization": "Bearer " + bearer_token} if bearer_token else {}
        self.allow_egress = allow_egress
        self.transport = transport
        self.admit = admit

    def _request(self, endpoint: str, params: dict[str, str] | list[tuple[str, str]]) -> dict[str, Any]:
        if not self.allow_egress:
            raise LokiFailure("egress_denied")
        started = time.monotonic()
        try:
            with httpx.Client(trust_env=False, follow_redirects=False, timeout=self.timeout_seconds, transport=self.transport) as client:
                # The Turn admission transaction must exit before network I/O.
                if self.admit is not None:
                    self.admit()
                with client.stream("GET", self.base_url + "/loki/api/v1/" + endpoint, params=cast(Any, params), headers=self.headers, auth=self.auth) as response:
                    if response.status_code in {401, 403}:
                        raise LokiFailure("loki_unauthorized")
                    response.raise_for_status()
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise LokiFailure("invalid_response_encoding")
                    body = bytearray()
                    if response.is_stream_consumed:
                        body.extend(response.content)
                    else:
                        for chunk in response.iter_raw():
                            if len(body) + len(chunk) > self.max_response_bytes:
                                raise LokiFailure("response_limit")
                            body.extend(chunk)
                    if len(body) > self.max_response_bytes:
                        raise LokiFailure("response_limit")
        except LokiFailure:
            raise
        except (httpx.HTTPError, TimeoutError) as exc:
            raise LokiFailure("loki_http_error", retryable=isinstance(exc, (
                httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError,
                httpx.ConnectTimeout, httpx.ReadTimeout,
            ))) from exc
        try:
            value = json.loads(body)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise LokiFailure("invalid_response") from exc
        if not isinstance(value, dict) or value.get("status") != "success" or "data" not in value:
            raise LokiFailure("loki_query_failed")
        data = value["data"]
        if not isinstance(data, (dict, list)):
            raise LokiFailure("invalid_response")
        return {
            "status": "success",
            "data": data,
            "warnings": self._strings(value.get("warnings", [])),
            "infos": self._strings(value.get("infos", [])),
            "duration_ms": round((time.monotonic() - started) * 1000, 3),
        }

    @staticmethod
    def _strings(value: Any) -> list[str]:
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            raise LokiFailure("invalid_response")
        return value

    @staticmethod
    def _logql(query: str) -> str:
        if not isinstance(query, str) or not query.strip() or len(query.encode("utf-8")) > 4096 or "\x00" in query or "http://" in query or "https://" in query:
            raise LokiFailure("invalid_logql")
        return query.strip()

    @staticmethod
    def _timestamp(value: datetime) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise LokiFailure("timezone_required")
        timestamp = value.timestamp() * 1_000_000_000
        if not math.isfinite(timestamp):
            raise LokiFailure("invalid_range")
        return str(int(timestamp))

    @classmethod
    def _range_params(cls, start: datetime, end: datetime) -> dict[str, str]:
        if start.tzinfo is None or end.tzinfo is None or end <= start:
            raise LokiFailure("invalid_range")
        return {"start": cls._timestamp(start), "end": cls._timestamp(end)}

    def labels(self, *, start: datetime | None = None, end: datetime | None = None) -> dict[str, Any]:
        if (start is None) != (end is None):
            raise LokiFailure("invalid_range")
        params = {} if start is None else self._range_params(start, end)  # type: ignore[arg-type]
        return self._request("labels", params)

    def label_values(self, label: str, *, start: datetime | None = None, end: datetime | None = None) -> dict[str, Any]:
        if not isinstance(label, str) or not label or not label.replace("_", "a").isalnum() or not label[0].isalpha():
            raise LokiFailure("invalid_label")
        if (start is None) != (end is None):
            raise LokiFailure("invalid_range")
        params = {} if start is None else self._range_params(start, end)  # type: ignore[arg-type]
        return self._request("label/" + label + "/values", params)

    def query_logs(self, query: str, start: datetime, end: datetime, *, limit: int = 1000, direction: str = "backward") -> dict[str, Any]:
        if isinstance(limit, bool) or not 1 <= limit <= self.max_entries or direction not in {"forward", "backward"}:
            raise LokiFailure("query_limit")
        params = {"query": self._logql(query), **self._range_params(start, end), "limit": str(limit), "direction": direction}
        result = self._request("query_range", params)
        data = result["data"]
        streams = data.get("result", []) if isinstance(data, dict) and data.get("resultType") == "streams" else []
        entry_count = sum(len(stream.get("values", [])) for stream in streams if isinstance(stream, dict) and isinstance(stream.get("values"), list))
        result["entry_count"] = entry_count
        result["truncated"] = entry_count >= limit
        return result

    @classmethod
    def stats_params(cls, query: str, start: datetime, end: datetime) -> dict[str, str]:
        return {"query": cls._logql(query), **cls._range_params(start, end)}

    def query_stats(self, query: str, start: datetime, end: datetime) -> dict[str, Any]:
        return self._request("index/stats", self.stats_params(query, start, end))
