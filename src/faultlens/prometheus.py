"""受控 Prometheus HTTP API adapter；URL 与凭证只来自部署配置。"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import time
from typing import Any, cast
from urllib.parse import urlsplit

import httpx


class PrometheusFailure(RuntimeError):
    """Prometheus 查询或响应未满足受控协议。"""

    def __init__(self, code: str, *, retryable: bool = False) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def read_with_transport_retry(read: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """Opt in to one retry; each adapter request runs its own admission."""
    try:
        return read()
    except PrometheusFailure as exc:
        if not exc.retryable:
            raise
    return read()


class PrometheusAdapter:
    """访问一个部署配置的 Prometheus API，并落实单次资源边界。"""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 10,
        max_response_bytes: int = 1_000_000,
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
            or (parts.scheme == "http" and parts.hostname not in {"localhost", "127.0.0.1", "::1"} and not (allow_insecure_monitoring_http and parts.hostname == "prometheus") and not (transport is not None and parts.hostname.endswith(".test")))
        ):
            raise ValueError("Prometheus 地址不受支持")
        if (username is not None) != (password is not None) or (bearer_token is not None and not bearer_token.strip()):
            raise ValueError("Prometheus 认证配置不完整")
        if not 0 < timeout_seconds <= 60 or max_response_bytes < 256 or max_points < 2:
            raise ValueError("Prometheus 限额无效")
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes
        self.max_points = max_points
        self.auth = (username, password) if username is not None and password is not None else None
        self.headers = {"Authorization": "Bearer " + bearer_token} if bearer_token else {}
        self.allow_egress = allow_egress
        self.transport = transport
        self.admit = admit

    def _request(self, endpoint: str, params: dict[str, str] | list[tuple[str, str]]) -> dict[str, Any]:
        if not self.allow_egress:
            raise PrometheusFailure("egress_denied")
        try:
            with httpx.Client(trust_env=False, follow_redirects=False, timeout=self.timeout_seconds, transport=self.transport) as client:
                # Called in the dispatch thread, after local validation. The
                # short authorization transaction must exit before HTTP starts.
                if self.admit is not None:
                    self.admit()
                started = time.monotonic()
                with client.stream("GET", self.base_url + "/api/v1/" + endpoint, params=cast(Any, params), headers={**self.headers, "Accept-Encoding": "identity"}, auth=self.auth) as response:
                    response.raise_for_status()
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise PrometheusFailure("invalid_response_encoding")
                    body = bytearray()
                    if response.is_stream_consumed:
                        body.extend(response.content)
                    else:
                        for chunk in response.iter_raw():
                            if len(body) + len(chunk) > self.max_response_bytes:
                                raise PrometheusFailure("response_limit")
                            body.extend(chunk)
                    if len(body) > self.max_response_bytes:
                        raise PrometheusFailure("response_limit")
        except PrometheusFailure:
            raise
        except (httpx.HTTPError, TimeoutError) as exc:
            raise PrometheusFailure("prometheus_http_error", retryable=isinstance(exc, (
                httpx.ConnectTimeout, httpx.ReadTimeout, httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError,
            ))) from exc
        try:
            value = json.loads(body)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise PrometheusFailure("invalid_response") from exc
        if not isinstance(value, dict) or value.get("status") != "success" or "data" not in value:
            raise PrometheusFailure("prometheus_query_failed")
        data = value["data"]
        if not isinstance(data, (dict, list)):
            raise PrometheusFailure("invalid_response")
        return {"status": "success", "data": data, "warnings": self._strings(value.get("warnings", [])), "infos": self._strings(value.get("infos", [])), "duration_ms": round((time.monotonic() - started) * 1000, 3)}

    @staticmethod
    def _strings(value: Any) -> list[str]:
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            raise PrometheusFailure("invalid_response")
        return value

    @staticmethod
    def _promql(query: str) -> str:
        if not isinstance(query, str) or not query.strip() or len(query.encode("utf-8")) > 2048 or ";" in query or "\x00" in query:
            raise PrometheusFailure("invalid_promql")
        return query.strip()

    def query(self, query: str, at: datetime | None = None) -> dict[str, Any]:
        params: dict[str, str] = {"query": self._promql(query)}
        if at is not None:
            params["time"] = self._timestamp(at)
        return self._request("query", params)

    def query_range(self, query: str, start: datetime, end: datetime, step: timedelta) -> dict[str, Any]:
        seconds = (end - start).total_seconds()
        step_seconds = step.total_seconds()
        if seconds <= 0 or not math.isfinite(seconds) or step_seconds <= 0 or not math.isfinite(step_seconds):
            raise PrometheusFailure("invalid_range")
        if math.ceil(seconds / step_seconds) + 1 > self.max_points:
            raise PrometheusFailure("query_point_limit")
        return self._request("query_range", {"query": self._promql(query), "start": self._timestamp(start), "end": self._timestamp(end), "step": self._duration(step_seconds)})

    def label_names(self, *, start: datetime | None = None, end: datetime | None = None) -> dict[str, Any]:
        return self._request("labels", self._time_params(start, end))

    def label_values(self, label: str, *, start: datetime | None = None, end: datetime | None = None) -> dict[str, Any]:
        if not label or not label.replace("_", "a").isalnum() or not label[0].isalpha():
            raise PrometheusFailure("invalid_label")
        return self._request("label/" + label + "/values", self._time_params(start, end))

    def series(self, match: list[str], *, start: datetime | None = None, end: datetime | None = None) -> dict[str, Any]:
        if not match or len(match) > 10:
            raise PrometheusFailure("invalid_discovery_match")
        params = list(self._time_params(start, end).items())
        params.extend(("match[]", self._promql(item)) for item in match)
        return self._request("series", params)

    @staticmethod
    def _time_params(start: datetime | None, end: datetime | None) -> dict[str, str]:
        if (start is None) != (end is None):
            raise PrometheusFailure("invalid_range")
        return {} if start is None or end is None else {"start": PrometheusAdapter._timestamp(start), "end": PrometheusAdapter._timestamp(end)}

    @staticmethod
    def _timestamp(value: datetime) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise PrometheusFailure("timezone_required")
        timestamp = value.astimezone(timezone.utc).timestamp()
        if not math.isfinite(timestamp):
            raise PrometheusFailure("invalid_range")
        return format(timestamp, ".3f")

    @staticmethod
    def _duration(value: float) -> str:
        if not math.isfinite(value) or value <= 0:
            raise PrometheusFailure("invalid_range")
        return format(value, "g") + "s"


@dataclass(frozen=True, slots=True)
class PrometheusQuery:
    query: str
    mode: str
    start: datetime | None
    end: datetime | None
    step: timedelta | None = None

    @classmethod
    def parse(cls, arguments: dict[str, Any]) -> PrometheusQuery:
        def timestamp(value: Any) -> datetime | None:
            if value is None:
                return None
            if not isinstance(value, str) or len(value) > 64:
                raise ValueError("时间参数无效")
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError("时间参数必须带时区")
            return parsed

        query, mode = arguments.get("query"), arguments.get("mode")
        if not isinstance(query, str) or mode not in ("instant", "range"):
            raise ValueError("Prometheus 查询参数无效")
        if mode == "instant":
            at = timestamp(arguments.get("at"))
            return cls(query, mode, at, at)
        start, end = timestamp(arguments.get("start")), timestamp(arguments.get("end"))
        step = arguments.get("step_seconds")
        if start is None or end is None or type(step) not in (int, float):
            raise ValueError("区间查询参数无效")
        try:
            return cls(query, mode, start, end, timedelta(seconds=float(step)))
        except (ValueError, OverflowError) as exc:
            raise ValueError("区间查询参数无效") from exc

    def execute(self, adapter: PrometheusAdapter) -> dict[str, Any]:
        if self.mode == "instant":
            return adapter.query(self.query, at=self.start)
        assert self.start is not None and self.end is not None and self.step is not None
        return adapter.query_range(self.query, self.start, self.end, self.step)
