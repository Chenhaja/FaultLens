"""Bounded adapter for the Tempo HTTP API; returned trace content is untrusted."""
from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
import json
import math
import re
import time
from typing import Any, cast
from urllib.parse import quote, urlsplit

import httpx


class TempoFailure(RuntimeError):
    """A Tempo call failed or returned an unsupported response."""

    def __init__(self, code: str, *, retryable: bool = False) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable


MAX_SEARCH_TRACES = 1000


def _timestamp(value: datetime, *, round_up: bool = False) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise TempoFailure("timezone_required")
    timestamp = value.timestamp()
    if not math.isfinite(timestamp):
        raise TempoFailure("invalid_range")
    # Tempo accepts integer seconds; round outward to preserve edge traces.
    return str(math.ceil(timestamp) if round_up else math.floor(timestamp))


def search_parameters(traceql: str, start: datetime, end: datetime, *, limit: int, max_traces: int) -> dict[str, str]:
    """Validate and encode a search's actual wire scope without admitting I/O."""
    if not isinstance(traceql, str) or not traceql.strip() or len(traceql.encode("utf-8")) > 4096 or "\x00" in traceql:
        raise TempoFailure("invalid_traceql")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= max_traces:
        raise TempoFailure("trace_limit")
    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise TempoFailure("invalid_range")
    return {"query": traceql.strip(), "start": _timestamp(start), "end": _timestamp(end, round_up=True),
            "limit": str(limit)}


def validate_trace_id(trace_id: str) -> None:
    # This includes the standard 32-hex-digit form as well as Tempo's legacy IDs.
    if not isinstance(trace_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", trace_id):
        raise TempoFailure("invalid_trace_id")


class TempoAdapter:
    """Perform bounded metadata discovery, TraceQL search, and trace lookup."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 10,
        max_response_bytes: int = 1_000_000,
        max_traces: int = 100,
        username: str | None = None,
        password: str | None = None,
        bearer_token: str | None = None,
        allow_egress: bool = True,
        allow_insecure_monitoring_http: bool = False,
        transport: httpx.BaseTransport | None = None,
        admit: Callable[[], None] | None = None,
    ) -> None:
        parts = urlsplit(base_url)
        if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password
                or parts.query or parts.fragment or (parts.path not in {"", "/"})
                or (parts.scheme == "http" and parts.hostname not in {"localhost", "127.0.0.1", "::1"}
                    and not (allow_insecure_monitoring_http and parts.hostname == "tempo")
                    and not (transport is not None and parts.hostname.endswith(".test")))):
            raise ValueError("Tempo 地址不受支持")
        if (username is not None) != (password is not None) or (bearer_token is not None and not bearer_token.strip()):
            raise ValueError("Tempo 认证配置不完整")
        if (not math.isfinite(timeout_seconds) or not 0 < timeout_seconds <= 60
                or max_response_bytes < 256 or not 1 <= max_traces <= MAX_SEARCH_TRACES):
            raise ValueError("Tempo 限额无效")
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes
        self.max_traces = max_traces
        self.auth = (username, password) if username is not None and password is not None else None
        self.headers = {"Authorization": "Bearer " + bearer_token} if bearer_token else {}
        self.allow_egress = allow_egress
        self.transport = transport
        self.admit = admit

    def _request(self, endpoint: str, params: dict[str, str] | None = None) -> dict[str, Any]:
        if not self.allow_egress:
            raise TempoFailure("egress_denied")
        started = time.monotonic()
        try:
            with httpx.Client(trust_env=False, follow_redirects=False, timeout=self.timeout_seconds, transport=self.transport) as client:
                # The short Turn admission transaction exits before network I/O.
                if self.admit is not None:
                    self.admit()
                with client.stream("GET", self.base_url + endpoint, params=params, headers=self.headers, auth=self.auth) as response:
                    partial_response = response.status_code == 206
                    if response.status_code in {401, 403}:
                        raise TempoFailure("tempo_unauthorized")
                    response.raise_for_status()
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise TempoFailure("invalid_response_encoding")
                    body = bytearray()
                    if response.is_stream_consumed:
                        body.extend(response.content)
                    else:
                        for chunk in response.iter_raw():
                            if len(body) + len(chunk) > self.max_response_bytes:
                                raise TempoFailure("response_limit")
                            body.extend(chunk)
                    if len(body) > self.max_response_bytes:
                        raise TempoFailure("response_limit")
        except TempoFailure:
            raise
        except httpx.TimeoutException as exc:
            raise TempoFailure("tempo_timeout", retryable=isinstance(exc, (httpx.ConnectTimeout, httpx.ReadTimeout))) from exc
        except httpx.HTTPStatusError as exc:
            raise TempoFailure("tempo_unavailable") from exc
        except (httpx.HTTPError, TimeoutError) as exc:
            raise TempoFailure("tempo_http_error", retryable=isinstance(
                exc, (httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError),
            )) from exc
        try:
            payload = json.loads(body)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise TempoFailure("invalid_response") from exc
        if not isinstance(payload, dict):
            raise TempoFailure("invalid_response")
        result = {"status": "success", "data": payload, "source": self.base_url,
                  "warnings": ["tempo_partial_response"] if partial_response else [],
                  "completeness": "partial" if partial_response else "complete",
                  "duration_ms": round((time.monotonic() - started) * 1000, 3)}
        return result

    def tags(self, *, scope: str | None = None) -> dict[str, Any]:
        params = {"scope": scope} if scope else None
        return self._request("/api/search/tags", params)

    def tag_values(self, tag: str, *, scope: str | None = None) -> dict[str, Any]:
        if not isinstance(tag, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]{0,254}", tag):
            raise TempoFailure("invalid_attribute")
        params = {"scope": scope} if scope else None
        return self._request("/api/search/tag/" + quote(tag, safe="") + "/values", params)

    def search(self, traceql: str, start: datetime, end: datetime, *, limit: int = 20) -> dict[str, Any]:
        params = search_parameters(traceql, start, end, limit=limit, max_traces=self.max_traces)
        result = self._request("/api/search", params)
        result["search_range"] = {"start": params["start"], "end": params["end"], "rounding": "floor_start_ceil_end"}
        if start.microsecond or end.microsecond:
            result["warnings"].append("tempo_search_range_rounded_outward_to_seconds")
        data = result["data"]
        traces = data.get("traces") if isinstance(data, dict) else None
        if not isinstance(traces, list):
            raise TempoFailure("invalid_response")
        if len(traces) >= limit:
            result["data"]["traces"] = traces[:limit]
            result["completeness"] = "truncated"
            result["warnings"].append("tempo_search_limit_reached_completeness_not_guaranteed")
        elif not traces and result["completeness"] == "complete":
            result["completeness"] = "no_match"
        return result

    def trace(self, trace_id: str) -> dict[str, Any]:
        validate_trace_id(trace_id)
        result = self._request("/api/traces/" + quote(trace_id, safe=""))
        data = result["data"]
        batches = data.get("batches") if isinstance(data, dict) else None
        if not isinstance(batches, list):
            raise TempoFailure("invalid_response")
        return result

    def __repr__(self) -> str:
        return f"TempoAdapter(base_url={self.base_url!r})"
