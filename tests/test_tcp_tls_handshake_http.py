from __future__ import annotations

import json
import sys
from pathlib import Path
from uuid import uuid4

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app
from test_recovery_http import ONCE, supervised

from faultlens import tcp_handshake


def test_tls_limits_metadata_uses_helper_constants(app: Harness) -> None:
    app.start()
    created = app.client.post("/api/investigations", json={"question": "TLS limits", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    limits = app.client.get(f"/api/investigations/{created.json()['id']}/tcp-tls-authorizations").json()["limits"]
    assert limits["max_tls_input_bytes"] == tcp_handshake.MAX_INPUT_BYTES
    assert limits["max_tls_output_bytes"] == tcp_handshake.MAX_OUTPUT_BYTES
    assert app.calls == []


@pytest.mark.parametrize("code", ["tls_read_limit_exceeded", "tls_output_limit_exceeded"])
def test_worker_handshake_failure_persisted_without_reconnect(app: Harness, code: str) -> None:
    """Real HTTP/PG/Worker; local model and network/helper boundary substitutes only."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "bounded TLS", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    identifier = created.json()["id"]
    target = {"host": "tls-test.invalid", "port": 443, "tls": True}
    approval = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201, approval.text
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "bounded-tls", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "wait", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Continue?", "missing_information_significance": "single failed observation"})}}]}}]},
    ]
    events = app.tmp / "handshake-events"
    process = supervised(app, ONCE + f'''
import socket, time
from pathlib import Path
from types import SimpleNamespace
from faultlens import tcp_tls, tcp_handshake, worker
path = Path({str(events)!r})
def event(value):
    with path.open("a") as stream: stream.write(value + "\\n")
def resolve(host, port, deadline):
    assert (host, port) == ("tls-test.invalid", 443)
    event("resolve")
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", port))]
class Raw:
    def __enter__(self): return self
    def __exit__(self, *args): event("closed")
    def settimeout(self, value): assert 0 < value <= 5
    def connect(self, address):
        assert address == ("10.0.0.4", 443)
        event("connect")
def handshake(raw, host, deadline):
    assert isinstance(raw, Raw) and host == "tls-test.invalid"
    assert 0 < deadline - time.monotonic() <= 5
    event("handshake")
    raise tcp_handshake.HandshakeFailure({code!r})
tcp_tls.tcp_dns.resolve = resolve
tcp_tls.socket = SimpleNamespace(socket=lambda *args: Raw())
tcp_handshake.handshake = handshake
original = tcp_tls.execute
def execute(*args, **kwargs):
    result = original(*args, **kwargs)
    assert original(*args, **kwargs) == result
    return result
tcp_tls.execute = execute
worker.main()
''')
    assert process.wait(timeout=30) == 0, app.log_text()
    for _ in range(2):
        checks = app.client.get(f"/api/investigations/{identifier}/tcp-tls-authorizations").json()["checks"]
        assert len(checks) == 1 and checks[0]["status"] == "failed", checks
        result = checks[0]["result"]
        assert result["error_code"] == code
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        assert detail["status"] == "waiting_user", detail
        assert len(detail["evidence"]) == len(detail["tool_calls"]) == 1
        evidence = app.client.get(f"/api/investigations/{identifier}/evidence/{detail['evidence'][0]['id']}").json()
        assert evidence["value"]["status"] == "failed"
        assert evidence["value"]["error_code"] == code
        assert evidence["value"]["observed_at"] == result["observed_at"]
        assert evidence["value"]["pinned_address"] == "10.0.0.4"
        assert detail["tool_calls"][0]["result"]["evidence_ids"] == [evidence["id"]]
    assert events.read_text().splitlines() == ["resolve", "connect", "handshake", "closed"]
    assert len(app.calls) == 2
