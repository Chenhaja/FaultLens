from __future__ import annotations

import os

import pytest

from faultlens.config import Settings

from test_prometheus_config import _env


def test_loki_configuration_is_optional_and_credentials_are_server_side(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULTLENS_TEST_TOKENIZER_PATH", os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"))
    _env(monkeypatch)
    monkeypatch.delenv("FAULTLENS_LOKI_URL", raising=False)
    assert Settings.load().loki_url is None
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "https://loki.example")
    monkeypatch.setenv("FAULTLENS_LOKI_USERNAME", "operator")
    monkeypatch.setenv("FAULTLENS_LOKI_PASSWORD", "loki-secret")
    configured = Settings.load()
    assert configured.loki_url == "https://loki.example"
    assert configured.loki_password == "loki-secret"
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "https://user:secret@loki.example")
    with pytest.raises(ValueError, match="LOKI_URL"):
        Settings.load()


def test_loki_compose_http_is_exact_opt_in_and_does_not_relax_model_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULTLENS_TEST_TOKENIZER_PATH", os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"))
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "http://loki:3100")
    monkeypatch.delenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", raising=False)
    with pytest.raises(ValueError, match="LOKI_URL"):
        Settings.load()

    monkeypatch.setenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", "true")
    assert Settings.load().loki_url == "http://loki:3100"
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "http://attacker.example")
    with pytest.raises(ValueError, match="LOKI_URL"):
        Settings.load()
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "http://loki:3100")
    monkeypatch.setenv("FAULTLENS_MODEL_URL", "http://model.example/v1/chat/completions")
    with pytest.raises(ValueError, match="HTTPS"):
        Settings.load()
    monkeypatch.setenv("FAULTLENS_MODEL_URL", "https://model.example/v1/chat/completions")
    monkeypatch.setenv("FAULTLENS_ALLOW_INSECURE_MONITORING_HTTP", "yes")
    with pytest.raises(ValueError, match="ALLOW_INSECURE_MONITORING_HTTP"):
        Settings.load()


def test_loki_bounds_are_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULTLENS_TEST_TOKENIZER_PATH", os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"))
    _env(monkeypatch)
    monkeypatch.setenv("FAULTLENS_LOKI_URL", "https://loki.example")
    monkeypatch.setenv("FAULTLENS_LOKI_TIMEOUT_SECONDS", "3")
    monkeypatch.setenv("FAULTLENS_LOKI_MAX_RESPONSE_BYTES", "4096")
    monkeypatch.setenv("FAULTLENS_LOKI_MAX_ENTRIES", "100")
    monkeypatch.setenv("FAULTLENS_LOKI_MAX_POINTS", "200")
    configured = Settings.load()
    assert (configured.loki_timeout, configured.loki_max_response, configured.loki_max_entries, configured.loki_max_points) == (3, 4096, 100, 200)
    monkeypatch.setenv("FAULTLENS_LOKI_MAX_ENTRIES", "0")
    with pytest.raises(ValueError, match="LOKI_MAX_ENTRIES"):
        Settings.load()
