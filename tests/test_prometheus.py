from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json

import httpx
import pytest

from faultlens.prometheus import PrometheusAdapter, PrometheusFailure


def test_internal_plain_http_is_narrowly_opt_in() -> None:
    with pytest.raises(ValueError):
        PrometheusAdapter("http://prometheus:9090")
    PrometheusAdapter("http://prometheus:9090", allow_insecure_monitoring_http=True)
    with pytest.raises(ValueError):
        PrometheusAdapter("http://attacker.example", allow_insecure_monitoring_http=True)


    seen: list[httpx.Request] = []
    now = datetime.now(timezone.utc).replace(microsecond=0)

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        assert request.url.path == "/api/v1/query_range"
        assert request.url.params["query"] == 'up{job="api"}'
        assert request.url.params["step"] == "15s"
        return httpx.Response(200, stream=httpx.ByteStream(json.dumps({
            "status": "success", "warnings": ["partial response"],
            "data": {"resultType": "matrix", "result": [{"metric": {"job": "api"}, "values": [[now.timestamp(), "1"]]}]},
        }).encode()))

    adapter = PrometheusAdapter("http://127.0.0.1:9090", timeout_seconds=2, max_response_bytes=4096, transport=httpx.MockTransport(handler))
    result = adapter.query_range('up{job="api"}', now - timedelta(minutes=1), now, timedelta(seconds=15))
    assert len(seen) == 1
    assert result["warnings"] == ["partial response"]
    assert result["data"]["resultType"] == "matrix"


def test_series_preserves_all_match_selectors_and_auth_is_not_in_url() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"status": "success", "data": []})

    adapter = PrometheusAdapter("https://prometheus.example", username="operator", password="secret", transport=httpx.MockTransport(handler))
    adapter.series(['up{job="api"}', 'process_cpu_seconds_total{job="api"}'])
    assert seen[0].url.params.get_list("match[]") == ['up{job="api"}', 'process_cpu_seconds_total{job="api"}']
    assert not seen[0].url.username and not seen[0].url.password
    assert seen[0].headers["Authorization"].startswith("Basic ")


def test_query_rejects_unbounded_or_non_expression_input() -> None:
    adapter = PrometheusAdapter("http://127.0.0.1:9090")
    with pytest.raises(PrometheusFailure):
        adapter.query("up; http://169.254.169.254/latest/meta-data")
    with pytest.raises(PrometheusFailure):
        adapter.query_range("up", datetime.now(timezone.utc), datetime.now(timezone.utc) - timedelta(seconds=1), timedelta(seconds=1))


def test_http_error_and_invalid_envelope_fail_visibly() -> None:
    adapter = PrometheusAdapter("http://127.0.0.1:9090", transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"status": "error", "error": "invalid query"})))
    with pytest.raises(PrometheusFailure):
        adapter.query("up")


def test_egress_and_response_limits_fail_without_empty_data_mapping() -> None:
    denied = PrometheusAdapter("http://127.0.0.1:9090", allow_egress=False)
    with pytest.raises(PrometheusFailure, match="egress_denied"):
        denied.query("up")
    oversized = PrometheusAdapter("http://127.0.0.1:9090", max_response_bytes=256, transport=httpx.MockTransport(lambda request: httpx.Response(200, content=b"{" + b"x" * 300)))
    with pytest.raises(PrometheusFailure, match="response_limit"):
        oversized.query("up")
