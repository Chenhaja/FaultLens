from __future__ import annotations

import sys
from pathlib import Path
from uuid import uuid4

import pytest
import httpx
import json

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app


def test_origin_allowlist_is_exact_and_preserves_safe_method_behavior(app: Harness) -> None:
    origin = app.origin
    secure_origin = origin.replace("http://", "https://", 1)
    app.env["FAULTLENS_PUBLIC_ORIGINS"] = json.dumps([origin, secure_origin])
    app.start()
    accepted = app.client.get("/", headers={"Origin": origin})
    assert accepted.status_code != 403
    secure = app.client.get("/", headers={"Origin": secure_origin})
    assert secure.status_code != 403
    rejected = app.client.get("/", headers={"Origin": origin + ".attacker.example"})
    assert rejected.status_code == 403
    wrong_scheme = app.client.get("/", headers={"Origin": origin.replace("http://", "ftp://", 1)})
    assert wrong_scheme.status_code == 403
    with httpx.Client(base_url=app.origin, auth=("test-user", "test-password-secret")) as no_origin:
        safe_without_origin = no_origin.get("/")
        assert safe_without_origin.status_code != 403
        unsafe_without_origin = no_origin.post("/api/conversations")
        assert unsafe_without_origin.status_code == 403
    unauthenticated = httpx.get(app.origin + "/", headers={"Origin": "https://unlisted.example"})
    assert unauthenticated.status_code == 401


def test_http_health_approval_is_durable_immutable_and_investigation_scoped(app: Harness) -> None:
    app.start()
    created = app.client.post("/api/investigations", json={"question": "HTTP health approval", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    identifier = created.json()["id"]
    body = {
        "purpose": "Check readiness endpoint", "safety_confirmed": True,
        "method": "GET", "scheme": "https", "host": "health.example.test",
        "port": 443, "path": "/ready", "parameters": [["z", "2"], ["a", "1"]],
        "credential_ref": None,
    }
    response = app.client.post(f"/api/investigations/{identifier}/http-health-authorizations", json=body)
    assert response.status_code == 201, response.text
    approval = response.json()
    assert approval["spec"]["parameters"] == [["a", "1"], ["z", "2"]]
    fingerprint = approval["fingerprint"]
    assert approval["spec"]["fingerprint"] == fingerprint

    listed = app.client.get(f"/api/investigations/{identifier}/http-health-authorizations")
    assert listed.status_code == 200
    assert listed.json()["authorizations"] == [approval]

    revoked = app.client.delete(f"/api/investigations/{identifier}/http-health-authorizations/{approval['id']}")
    assert revoked.status_code == 204
    listed_again = app.client.get(f"/api/investigations/{identifier}/http-health-authorizations").json()["authorizations"]
    assert listed_again[0]["spec"] == approval["spec"]
    assert listed_again[0]["fingerprint"] == fingerprint
    assert listed_again[0]["revoked_at"] is not None
    assert app.client.get(f"/api/investigations/{uuid4()}/http-health-authorizations").json() == {"authorizations": []}
    assert app.calls == []
    with httpx.Client(base_url=app.origin) as unauthenticated:
        response = unauthenticated.get(f"/api/investigations/{identifier}/http-health-authorizations")
        assert response.status_code == 401


def test_http_health_approval_accepts_only_deployment_scoped_credential_reference(
    app: Harness,
) -> None:
    secret = "deployment-secret-canary"
    app.env["FAULTLENS_HTTP_HEALTH_CREDENTIALS"] = json.dumps([
        {"ref": "readiness", "scheme": "https", "host": "health.example.test", "port": 443,
         "type": "bearer", "token": secret},
    ])
    app.start()
    created = app.client.post("/api/investigations", json={"question": "HTTP health approval", "submission_id": str(uuid4())})
    identifier = created.json()["id"]
    body = {
        "purpose": "Check readiness endpoint", "safety_confirmed": True,
        "method": "GET", "scheme": "https", "host": "health.example.test",
        "port": 443, "path": "/ready", "parameters": [],
        "credential_ref": "readiness",
    }
    accepted = app.client.post(f"/api/investigations/{identifier}/http-health-authorizations", json=body)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["spec"]["credential_ref"] == "readiness"
    assert secret not in accepted.text
    body["host"] = "other.example.test"
    rejected = app.client.post(f"/api/investigations/{identifier}/http-health-authorizations", json=body)
    assert rejected.status_code == 422
    assert rejected.json()["detail"] == "credential_scope_mismatch"
    assert app.calls == []


@pytest.mark.parametrize("override", [
    {"safety_confirmed": False}, {"method": "POST"}, {"path": "/ready?full=true"},
    {"host": "127.0.0.1"}, {"parameters": [["x", "{{free-value}}"]]},
])
def test_http_health_approval_rejects_unsafe_or_unbound_spec(app: Harness, override: dict[str, object]) -> None:
    app.start()
    created = app.client.post("/api/investigations", json={"question": "HTTP health approval", "submission_id": str(uuid4())})
    identifier = created.json()["id"]
    body: dict[str, object] = {
        "purpose": "Check readiness endpoint", "safety_confirmed": True,
        "method": "GET", "scheme": "https", "host": "health.example.test",
        "port": 443, "path": "/ready", "parameters": [], "credential_ref": None,
    }
    body.update(override)
    response = app.client.post(f"/api/investigations/{identifier}/http-health-authorizations", json=body)
    assert response.status_code == 422, response.text
    assert app.client.get(f"/api/investigations/{identifier}/http-health-authorizations").json() == {"authorizations": []}
    assert app.calls == []
