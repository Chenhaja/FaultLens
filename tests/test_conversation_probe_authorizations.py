"""Operator approval acceptance through the in-process API and isolated PostgreSQL."""
from __future__ import annotations

import json
import os
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import make_conninfo

from faultlens import migrate
from faultlens.api import create_app
from faultlens.config import Settings
from test_conversation_http import Harness, app

ORIGIN = "http://testserver"
OPERATOR = ("test-operator", "test-operator-password")


@pytest.fixture
def approval_api(monkeypatch):
    dsn = os.environ.get("FAULTLENS_INVESTIGATION_VIEW_DSN")
    if not dsn:
        pytest.skip("Set FAULTLENS_INVESTIGATION_VIEW_DSN to an isolated local test database")
    schema = "probe_approvals_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            settings = Settings(
                dsn=make_conninfo(dsn, options=f"-c search_path={schema}"),
                auth_user=OPERATOR[0], auth_password=OPERATOR[1],
                model_url="https://model.invalid/chat/completions", model_name="unused", model_key="unused",
                thinking="disabled", allow_egress=False, origins=(ORIGIN,), model_timeout=5,
                max_input=2048, max_context=16384, max_response=4096, max_input_tokens=4096,
                max_output_tokens=128, model_context_tokens=4224, token_reserve=32,
                token_counter=SimpleNamespace(), conversation_concurrency=1,
                sensitive_fields=(), sensitive_patterns=(), sensitive_secrets=(),
                evidence_retention_seconds=2_592_000, evidence_retention_max_bytes=536_870_912,
                report_retention_seconds=31_536_000, report_retention_max_bytes=134_217_728,
            )
            monkeypatch.setattr(Settings, "load", lambda: settings)
            migrate.main()
            yield lambda: TestClient(create_app(), base_url=ORIGIN, headers={"Origin": ORIGIN})
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _create_conversation(client: TestClient) -> str:
    created = client.post("/api/conversations")
    assert created.status_code == 201, created.text
    return f"/api/conversations/{created.json()['id']}"


def test_tcp_tls_approval_is_exact_conversation_scoped_and_revocable(approval_api) -> None:
    suffix = "/tcp-tls-authorizations"
    with approval_api() as client:
        client.auth = OPERATOR
        conversation = _create_conversation(client)
        other = _create_conversation(client)
        result = client.post(conversation + suffix, json={
            "host": "Svc.Example.TEST.", "port": 8443, "tls": True, "safety_confirmed": True,
        })
        assert result.status_code == 201, result.text
        approval = result.json()
        assert (approval["host"], approval["port"], approval["tls"]) == ("svc.example.test", 8443, True)
        assert approval["revoked_at"] is None
        assert client.get(other + suffix).json() == {"authorizations": []}
        member = f"{suffix}/{approval['id']}"
        assert client.delete(other + member).status_code == 404
        assert client.get(conversation + suffix).json() == {"authorizations": [approval]}
        assert client.delete(conversation + member).status_code == 204
        revoked = client.get(conversation + suffix).json()["authorizations"][0]
        assert revoked["revoked_at"] is not None
        assert revoked == {**approval, "revoked_at": revoked["revoked_at"]}
        assert client.delete(conversation + member).status_code == 204
        assert client.get(conversation + suffix).json() == {"authorizations": [revoked]}
        history = client.get(conversation).json()
        assert history["messages"] == history["turns"] == []

    with approval_api() as restarted:
        restarted.auth = OPERATOR
        assert restarted.get(conversation + suffix).json() == {"authorizations": [revoked]}


def test_http_health_approval_preserves_exact_spec_and_credential_reference(approval_api, monkeypatch) -> None:
    secret = "deployment-secret-canary"
    monkeypatch.setenv("FAULTLENS_HTTP_HEALTH_CREDENTIALS", json.dumps([
        {"ref": "readiness", "scheme": "https", "host": "health.example.test", "port": 443,
         "type": "bearer", "token": secret},
    ]))
    suffix = "/http-health-authorizations"
    body = {
        "purpose": "Check readiness endpoint", "safety_confirmed": True,
        "method": "GET", "scheme": "https", "host": "Health.Example.Test",
        "port": 443, "path": "/ready", "parameters": [["z", "2"], ["a", "1"]],
        "credential_ref": "readiness",
    }
    with approval_api() as client:
        client.auth = OPERATOR
        conversation = _create_conversation(client)
        other = _create_conversation(client)
        result = client.post(conversation + suffix, json=body)
        assert result.status_code == 201, result.text
        approval = result.json()
        assert approval["fingerprint"] == "00cdb3c3c6bca94b183d2662b515c61f7b616b875fefadb0edbe619ba211e495"
        assert approval["spec"] == {
            "purpose": "Check readiness endpoint", "method": "GET", "scheme": "https", "host": "health.example.test",
            "port": 443, "path": "/ready", "parameters": [["a", "1"], ["z", "2"]],
            "execution_view": "worker", "credential_ref": "readiness", "fingerprint": approval["fingerprint"],
        }
        assert secret not in result.text
        for override, code in (
            ({"host": "other.example.test"}, "credential_scope_mismatch"),
            ({"port": 8443}, "credential_scope_mismatch"),
            ({"scheme": "http"}, "credential_requires_https"),
            ({"credential_ref": "unknown"}, "credential_reference_unavailable"),
            ({"safety_confirmed": False}, "safety_confirmation_required"),
            ({"method": "POST"}, "unsupported_method"),
            ({"path": "/ready?different=1"}, "invalid_path"),
            ({"host": "127.0.0.1"}, "invalid_target"),
            ({"parameters": [["a", "1", "extra"]]}, "invalid_parameters"),
            ({"purpose": "unsafe\0text"}, "invalid_spec_text"),
        ):
            rejected = client.post(conversation + suffix, json=body | override)
            assert rejected.status_code == 422, rejected.text
            assert rejected.json() == {"detail": code}
        member = f"{suffix}/{approval['id']}"
        assert client.get(other + suffix).json() == {"authorizations": []}
        assert client.delete(other + member).status_code == 404
        assert client.delete(conversation + "/tcp-tls-authorizations/" + approval["id"]).status_code == 404
        listed = client.get(conversation + suffix)
        assert listed.json() == {"authorizations": [approval]}
        assert secret not in listed.text
        assert client.delete(conversation + member).status_code == 204
        after = client.get(conversation + suffix).json()["authorizations"][0]
        assert after["revoked_at"] is not None
        assert after == {**approval, "revoked_at": after["revoked_at"]}


def test_http_health_rejects_malformed_unicode_without_saving_approval(approval_api) -> None:
    body = {
        "purpose": "Check readiness", "safety_confirmed": True, "method": "GET", "scheme": "https",
        "host": "health.example.test", "port": 443, "path": "/ready", "parameters": [["name", "value"]],
    }
    headers = {"Content-Type": "application/json"}
    with approval_api() as client:
        client.auth = OPERATOR
        collection = _create_conversation(client) + "/http-health-authorizations"
        payload = json.dumps(body).encode("ascii")
        malformed = client.post(collection, content=payload.replace(b"readiness", b"\xff"), headers=headers)
        assert malformed.status_code in {400, 422}, malformed.text
        for override in (
            {"purpose": "\ud800"}, {"path": "/\ud800"}, {"host": "\ud800.example.test"},
            {"parameters": [["\ud800", "value"]]}, {"parameters": [["name", "\ud800"]]},
        ):
            serialized = json.dumps(body | override, ensure_ascii=True).encode("ascii")
            rejected = client.post(collection, content=serialized, headers=headers)
            assert rejected.status_code == 422, rejected.text
            assert rejected.json() in ({"detail": "输入格式无效"}, {"detail": "invalid_spec_text"})
            assert r"\ud800" not in rejected.text
        assert client.get(collection).json() == {"authorizations": []}

        accepted = client.post(collection, json=body | {"purpose": "Vérifier la disponibilité"})
        assert accepted.status_code == 201, accepted.text
        assert accepted.json()["spec"]["purpose"] == "Vérifier la disponibilité"


@pytest.mark.parametrize(("kind", "body"), [
    ("tcp-tls", {"host": "svc.example.test", "port": 443, "tls": False, "safety_confirmed": True}),
    ("http-health", {"purpose": "Check readiness", "method": "HEAD", "scheme": "https",
                     "host": "health.example.test", "port": 443, "path": "/ready", "safety_confirmed": True}),
])
def test_approval_endpoints_require_operator_auth_origin_and_explicit_confirmation(approval_api, kind, body) -> None:
    suffix = f"/{kind}-authorizations"
    with approval_api() as client:
        client.auth = OPERATOR
        conversation = _create_conversation(client)
        collection = conversation + suffix
        unknown = f"/api/conversations/{uuid4()}{suffix}"
        assert client.get(unknown).status_code == 404
        assert client.post(unknown, json=body).status_code == 404
        assert client.delete(f"{unknown}/{uuid4()}").status_code == 404

        unconfirmed = {key: value for key, value in body.items() if key != "safety_confirmed"}
        assert client.post(collection, json=unconfirmed).status_code == 422
        assert client.post(collection, json=body | {"safety_confirmed": "true"}).status_code == 422
        assert client.post(collection, json=body | {"safety_confirmed": False}).json() == {
            "detail": "safety_confirmation_required",
        }
        assert client.post(collection, json=body, auth=None).status_code == 401
        assert client.post(collection, json=body, headers={"Origin": ORIGIN + ".example"}).status_code == 403
        del client.headers["Origin"]
        assert client.post(collection, json=body).status_code == 403
        assert client.get(collection).json() == {"authorizations": []}
        assert client.get(collection, auth=None).status_code == 401
        assert client.get(collection, headers={"Origin": ORIGIN + ".example"}).status_code == 403
        client.headers["Origin"] = ORIGIN
        created = client.post(collection, json=body)
        assert created.status_code == 201, created.text
        approval = created.json()
        member = f"{collection}/{approval['id']}"
        assert client.delete(member, auth=None).status_code == 401
        assert client.delete(member, headers={"Origin": ORIGIN + ".example"}).status_code == 403
        del client.headers["Origin"]
        assert client.delete(member).status_code == 403
        assert client.get(collection).json() == {"authorizations": [approval]}


@pytest.mark.parametrize(("kind", "tool_name", "approval_body", "argument_fields"), [
    ("tcp-tls", "tcp_tls_check",
     {"host": "svc.example.test", "port": 443, "tls": True, "safety_confirmed": True},
     ("host", "port", "tls")),
    ("http-health", "http_health_check",
     {"purpose": "Check readiness", "method": "HEAD", "scheme": "https", "host": "health.example.test",
      "port": 443, "path": "/ready", "safety_confirmed": True},
     ("fingerprint",)),
])
def test_conversation_approval_does_not_enable_probe_dispatch_on_turn_or_retry(
    app: Harness, kind: str, tool_name: str, approval_body: dict[str, object], argument_fields: tuple[str, ...],
) -> None:
    app.start()
    conversation, other = app.create(), app.create()
    replies = []
    for owner in (other, conversation):
        approved = app.client.post(f"/api/conversations/{owner}/{kind}-authorizations", json=approval_body)
        assert approved.status_code == 201, approved.text
        approval = approved.json()
        arguments = {"authorization_id": approval["id"], **{field: approval[field] for field in argument_fields}}
        replies.append({"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": "probe-attempt", "type": "function", "function": {"name": tool_name, "arguments": json.dumps(arguments)},
        }]}}]})
    app.replies = replies
    # Fail closed if an accidental binding reaches a probe boundary. The native
    # API, Worker, and PostgreSQL still run; these stubs cannot make network calls.
    app.worker('''
from faultlens import http_health_transport, tcp_dns, tcp_tls

def forbidden_probe(*args, **kwargs):
    print("unexpected probe boundary", flush=True)
    raise AssertionError("probe transport must be inert")

tcp_dns.resolve = tcp_tls._connect = http_health_transport.request = forbidden_probe
from faultlens import worker
worker.main()
''')
    accepted = app.send(conversation, "Check the approved service.")
    assert accepted.status_code == 202, accepted.text
    first, = app.history(conversation, "failed")["turns"]
    assert first["id"] == accepted.json()["id"] and first["can_retry"]

    url = f"/api/conversations/{conversation}/turns/{first['id']}/retry"
    submission = {"submission_id": str(uuid4())}
    retried = app.client.post(url, json=submission)
    assert retried.status_code == 202, retried.text
    assert app.client.post(url, json=submission).json() == retried.json()
    history = app.history(conversation, "failed")
    assert [turn["id"] for turn in history["turns"]] == [first["id"], retried.json()["id"]]
    assert [turn["error_code"] for turn in history["turns"]] == ["unsupported_tool_call"] * 2
    assert [message["role"] for message in history["messages"]] == ["user"]
    assert history["active_investigation"] is None
    assert len(app.calls) == 2 and not app.reply_overflow
    for call in app.calls:
        assert {tool["function"]["name"] for tool in call["body"]["tools"]}.isdisjoint({
            "tcp_tls_check", "http_health_check",
        })
    assert "unexpected probe boundary" not in app.log_text()
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        assert conn.execute("""
            SELECT (SELECT count(*) FROM conversation_tcp_tls_reservations),
                   (SELECT count(*) FROM conversation_http_health_reservations),
                   (SELECT count(*) FROM tcp_tls_checks), (SELECT count(*) FROM http_health_checks)
        """).fetchone() == (0, 0, 0, 0)
