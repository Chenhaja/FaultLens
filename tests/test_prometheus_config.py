from __future__ import annotations

import os

import pytest

from faultlens.config import Settings


def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    values = {
        "DATABASE_DSN": "host=localhost dbname=faultlens_test user=postgres",
        "AUTH_USER": "operator", "AUTH_PASSWORD": "test-only", "MODEL_URL": "https://model.example/v1/chat/completions",
        "MODEL_NAME": "deepseek-flash", "MODEL_API_KEY": "test-only", "MODEL_THINKING": "disabled",
        "MODEL_ALLOW_EGRESS": "true", "PUBLIC_ORIGINS": '["http://localhost:8000"]', "MAX_INPUT_TOKENS": "1024",
        "MAX_OUTPUT_TOKENS": "128", "MODEL_CONTEXT_TOKENS": "2048", "TOKEN_RESERVE": "32",
        "TOKENIZER_PATH": os.environ["FAULTLENS_TEST_TOKENIZER_PATH"],
    }
    for name, value in values.items():
        monkeypatch.setenv("FAULTLENS_" + name, value)


def test_public_origins_are_exact_immutable_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_PUBLIC_ORIGINS", '["https://preview.example","http://preview.example"]')
    configured = Settings.load()
    assert configured.origins == ("https://preview.example", "http://preview.example")
    assert isinstance(configured.origins, tuple)


@pytest.mark.parametrize("value", [
    "{", "{}", "null", "[]", '[""]', '[1]', '["https://a.example","https://a.example"]',
    '["ftp://a.example"]', '["https:///missing-host"]', '["https://user@a.example"]', '["https://@a.example"]',
    '["https://a.example/path"]', '["https://a.example?query"]', '["https://a.example?"]', '["https://a.example#fragment"]', '["https://a.example#"]',
    '["https://a .example"]', '["https://a.example:99999"]', '["https://a.example:bad"]',
])
def test_public_origins_reject_invalid_values(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_PUBLIC_ORIGINS", value)
    with pytest.raises(ValueError, match="PUBLIC_ORIGINS"):
        Settings.load()


def test_public_origins_have_no_legacy_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.delenv("FAULTLENS_PUBLIC_ORIGINS")
    monkeypatch.setenv("FAULTLENS_PUBLIC_ORIGIN", "http://localhost:8000")
    with pytest.raises(ValueError, match="PUBLIC_ORIGINS"):
        Settings.load()


def test_internal_http_requires_exact_monitoring_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_URL", "http://prometheus:9090")
    monkeypatch.delenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", raising=False)
    with pytest.raises(ValueError, match="PROMETHEUS_URL"):
        Settings.load()

    monkeypatch.setenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", "true")
    configured = Settings.load()
    assert configured.prometheus_url == "http://prometheus:9090"

    monkeypatch.setenv("FAULTLENS_PROMETHEUS_URL", "http://attacker.example")
    with pytest.raises(ValueError, match="PROMETHEUS_URL"):
        Settings.load()

    monkeypatch.setenv("FAULTLENS_MODEL_URL", "http://model.example/v1/chat/completions")
    with pytest.raises(ValueError, match="HTTPS"):
        Settings.load()


def test_monitoring_http_opt_in_requires_exact_boolean(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", "yes")
    with pytest.raises(ValueError, match="ALLOW_INSECURE_MONITORING_HTTP"):
        Settings.load()



def test_prometheus_configuration_is_optional_and_credentials_are_server_side(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.delenv("FAULTLENS_PROMETHEUS_URL", raising=False)
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_URL", "https://prometheus.example")
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_USERNAME", "operator")
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_PASSWORD", "prom-secret")
    configured = Settings.load()
    assert configured.prometheus_url == "https://prometheus.example"
    assert configured.prometheus_password == "prom-secret"
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_URL", "https://user:secret@prometheus.example")
    with pytest.raises(ValueError, match="PROMETHEUS_URL"):
        Settings.load()


def test_prometheus_http_egress_and_bounds_are_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_URL", "https://prometheus.example")
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS", "3")
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_MAX_RESPONSE_BYTES", "4096")
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_MAX_POINTS", "100")
    configured = Settings.load()
    assert (configured.prometheus_timeout, configured.prometheus_max_response, configured.prometheus_max_points) == (3, 4096, 100)
    monkeypatch.setenv("FAULTLENS_PROMETHEUS_MAX_RESPONSE_BYTES", "255")
    with pytest.raises(ValueError, match="PROMETHEUS_MAX_RESPONSE_BYTES"):
        Settings.load()
