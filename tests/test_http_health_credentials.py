from __future__ import annotations

import json

import pytest

from faultlens.http_health_credentials import authorization_for
from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec


def make_spec(*, scheme: str = "https", host: str = "service.test", port: int = 443) -> HttpHealthSpec:
    return HttpHealthSpec.create(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme=scheme, host=host, port=port,
        path="/ready", parameters=(), execution_view="worker",
        credential_ref="readiness",
    )


def test_deployment_credential_is_injected_only_for_its_exact_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULTLENS_HTTP_HEALTH_CREDENTIALS", json.dumps([
        {"ref": "readiness", "scheme": "https", "host": "service.test", "port": 443,
         "type": "bearer", "token": "deployment-secret-canary"},
    ]))

    assert authorization_for(make_spec()) == "Bearer deployment-secret-canary"
    assert "deployment-secret-canary" not in repr(make_spec())
    with pytest.raises(HttpHealthFailure, match="credential_scope_mismatch"):
        authorization_for(make_spec(host="other.test"))
    with pytest.raises(HttpHealthFailure, match="credential_scope_mismatch"):
        authorization_for(make_spec(port=444))
    with pytest.raises(HttpHealthFailure, match="credential_requires_https"):
        authorization_for(make_spec(scheme="http", port=80))


def test_unknown_and_malformed_deployment_credentials_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULTLENS_HTTP_HEALTH_CREDENTIALS", "[]")
    with pytest.raises(HttpHealthFailure, match="credential_reference_unavailable"):
        authorization_for(make_spec())
    monkeypatch.setenv("FAULTLENS_HTTP_HEALTH_CREDENTIALS", "not-json")
    with pytest.raises(HttpHealthFailure, match="credential_registry_invalid"):
        authorization_for(make_spec())


def test_transport_never_sends_reference_without_resolved_authorization() -> None:
    from faultlens.http_health_transport import request

    with pytest.raises(HttpHealthFailure, match="credential_reference_unavailable"):
        request(make_spec(), resolver=lambda *_: pytest.fail("DNS must not run without a resolved credential"))
