from __future__ import annotations

from datetime import datetime, timedelta, timezone

import httpx
import pytest

from faultlens.loki import LokiAdapter, LokiFailure


def test_loki_logs_labels_and_stats_use_standard_bounded_api() -> None:
    seen: list[httpx.Request] = []
    now = datetime.now(timezone.utc).replace(microsecond=0)

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path.endswith("/labels"):
            return httpx.Response(200, json={"status": "success", "data": ["app", "level"]})
        if request.url.path.endswith("/label/app/values"):
            return httpx.Response(200, json={"status": "success", "data": ["api"]})
        if request.url.path.endswith("/query_range"):
            return httpx.Response(200, json={"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"app": "api"}, "values": [["1700000000000000000", "timeout"]]}]}, "warnings": ["ingester unavailable"]})
        return httpx.Response(200, json={"status": "success", "data": {"streams": 1, "entries": 1}})

    adapter = LokiAdapter("https://loki.example", timeout_seconds=2, max_response_bytes=4096, max_entries=10, max_points=20, transport=httpx.MockTransport(handler))
    assert adapter.labels(start=now - timedelta(minutes=1), end=now)["data"] == ["app", "level"]
    assert adapter.label_values("app")["data"] == ["api"]
    logs = adapter.query_logs('{app="api"}', now - timedelta(minutes=1), now, limit=2)
    assert logs["data"]["resultType"] == "streams"
    assert logs["warnings"] == ["ingester unavailable"]
    stats = adapter.query_stats('{app="api"}', now - timedelta(minutes=1), now)
    assert stats["data"]["entries"] == 1
    assert seen[2].url.params["limit"] == "2"
    assert seen[2].url.params["query"] == '{app="api"}'


def test_loki_log_result_at_limit_is_explicitly_truncated() -> None:
    now = datetime.now(timezone.utc).replace(microsecond=0)
    payload = {"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"app": "api"}, "values": [["1", "a"], ["2", "b"]]}]}, "warnings": []}
    adapter = LokiAdapter("http://127.0.0.1:3100", max_entries=2, transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)))

    result = adapter.query_logs('{app="api"}', now - timedelta(minutes=1), now, limit=2)

    assert result["data"]["resultType"] == "streams"
    assert result["truncated"] is True
    assert result["entry_count"] == 2


def test_loki_auth_is_not_in_url_and_invalid_queries_are_rejected() -> None:
    seen: list[httpx.Request] = []
    adapter = LokiAdapter("https://loki.example", username="operator", password="secret", transport=httpx.MockTransport(lambda request: (seen.append(request), httpx.Response(200, json={"status": "success", "data": []}))[1]))
    adapter.labels()
    assert not seen[0].url.username and not seen[0].url.password
    assert seen[0].headers["Authorization"].startswith("Basic ")
    with pytest.raises(LokiFailure, match="invalid_logql"):
        adapter.query_logs("http://169.254.169.254", datetime.now(timezone.utc), datetime.now(timezone.utc), limit=1)


def test_compose_http_loki_adapter_requires_explicit_exact_host_opt_in() -> None:
    with pytest.raises(ValueError):
        LokiAdapter("http://loki:3100")
    LokiAdapter("http://loki:3100", allow_insecure_monitoring_http=True)
    with pytest.raises(ValueError):
        LokiAdapter("http://attacker.example", allow_insecure_monitoring_http=True)


def test_loki_egress_response_limit_and_status_are_visible() -> None:
    denied = LokiAdapter("http://127.0.0.1:3100", allow_egress=False)
    with pytest.raises(LokiFailure, match="egress_denied"):
        denied.labels()
    oversized = LokiAdapter("http://127.0.0.1:3100", max_response_bytes=256, transport=httpx.MockTransport(lambda request: httpx.Response(200, content=b"{" + b"x" * 300)))
    with pytest.raises(LokiFailure, match="response_limit"):
        oversized.labels()
    failed = LokiAdapter("http://127.0.0.1:3100", transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"status": "error", "error": "forbidden"})))
    with pytest.raises(LokiFailure, match="loki_query_failed"):
        failed.labels()
