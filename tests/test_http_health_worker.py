"""Worker integration coverage for authorized HTTP health checks."""
from __future__ import annotations

import json
import socket
import sys
import textwrap
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest

from faultlens import http_health

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app as app_fixture, runtime_items
from test_recovery_http import ONCE, supervised


def test_approved_http_health_check_runs_in_worker_and_persists_body_free_evidence(app_fixture: Harness) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer

    seen: list[bytes] = []
    body = b"sensitive-body-canary"

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.append(self.requestline.encode() + b"\\n" + b"\\n".join(f"{key}: {value}".encode() for key, value in self.headers.items()))
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Set-Cookie", "private-cookie-canary")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    app_fixture.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    try:
        app_fixture.start()
        created = app_fixture.client.post("/api/investigations", json={"question": "Check the approved readiness endpoint", "submission_id": str(uuid4())})
        assert created.status_code == 202, created.text
        investigation_id = created.json()["id"]
        approved = app_fixture.client.post(f"/api/investigations/{investigation_id}/http-health-authorizations", json={
            "purpose": "Verify readiness", "safety_confirmed": True, "method": "GET", "scheme": "http",
            "host": "http-health-test.invalid", "port": server.server_port, "path": "/ready",
            "parameters": [["mode", "full"]], "credential_ref": None,
        })
        assert approved.status_code == 201, approved.text
        authorization = approved.json()
        app_fixture.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-check", "type": "function", "function": {"name": "http_health_check", "arguments": json.dumps({"authorization_id": authorization["id"], "fingerprint": authorization["fingerprint"]})}}]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "one approved HTTP readiness request", "certainty": "inconclusive", "conclusion": "The endpoint returned HTTP 200; body content was not inspected", "evidence": [], "alternatives": ["The response body was not evaluated"], "gaps": ["A status response does not establish application correctness"], "recommendations": ["Use separate approved evidence for deeper health criteria"], "risks": ["The response body was intentionally not read into analysis"], "recovery_status": "not applicable"})}}]}}]},
        ]
        worker_code = f'''
import socket
from faultlens import http_health_transport, worker
original_resolve = http_health_transport.tcp_dns.resolve
def resolve(host, port, deadline):
    if host == "http-health-test.invalid":
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
    return original_resolve(host, port, deadline)
http_health_transport.tcp_dns.resolve = resolve
from faultlens import http_health
original_execute = http_health.execute
def execute(*args, **kwargs):
    return original_execute(*args, resolver=resolve, **kwargs)
http_health.execute = execute
original_denied = http_health_transport.tcp_tls._denied_address
http_health_transport.tcp_tls._denied_address = lambda address: False if str(address) == "127.0.0.1" else original_denied(address)
worker.main()
'''
        app_fixture.spawn("http-health-worker", ["-c", textwrap.dedent(worker_code)])
        deadline = time.monotonic() + 20
        detail: dict = {}
        while time.monotonic() < deadline:
            detail = app_fixture.client.get(f"/api/investigations/{investigation_id}").json()
            progress_ready = any(
                item["call_id"] == "http-check" and item.get("observation") is not None
                for item in detail.get("responsiveness", [])
            )
            if (detail.get("evidence") and progress_ready) or detail.get("status") == "failed":
                break
            time.sleep(0.05)
        worker_failures = [{key: event.get(key) for key in ("message", "event", "error_code", "exception_type", "stack")} for line in app_fixture.log_text().splitlines() if line.startswith("{") and '"event": "investigation_failed"' in line for event in [json.loads(line)]]
        worker_failures = [{**event, "stack": [{key: frame.get(key) for key in ("filename", "line", "function")} for frame in event["stack"]] if isinstance(event.get("stack"), list) else event.get("stack")} for event in worker_failures]
        assert detail.get("status") != "failed", {"failure_code": detail.get("failure_code"), "worker_failures": worker_failures}
        worker_output = (app_fixture.tmp / "http-health-worker-1.log").read_text(errors="replace")
        assert len(seen) == 1, {"status": detail.get("status"), "calls": len(app_fixture.calls), "processes": [process.poll() for process in app_fixture.processes], "worker_output": worker_output}
        assert seen[0].startswith(b"GET /ready?mode=full HTTP/1.1")
        snapshots = runtime_items(app_fixture.calls[0]["body"], "http_health_authorizations")
        assert len(snapshots) == 1
        assert snapshots[0]["source"] == "investigation_authorization_db"
        assert len(snapshots[0]["data"]) == 1
        assert len(detail["evidence"]) == 1, detail
        evidence_id = detail["evidence"][0]["id"]
        progress = next(item for item in detail["responsiveness"] if item["call_id"] == "http-check")
        assert progress["rationale"]
        assert progress["observation"] == "已取得 1 份观测材料。"
        assert progress["next_step"]
        assert "sensitive-body-canary" not in json.dumps(progress)
        assert "private-cookie-canary" not in json.dumps(progress)
        assert detail["tool_calls"][-1]["tool_name"] == "http_health_check"
        assert detail["tool_calls"][-1]["result"]["status_code"] == 200
        assert detail["tool_calls"][-1]["result"]["body_bytes"] == len(body)
        assert "sensitive-body-canary" not in json.dumps(detail)
        saved = app_fixture.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
        assert saved.status_code == 200, saved.text
        assert "sensitive-body-canary" not in saved.text
        assert "private-cookie-canary" not in saved.text
        assert saved.json()["value"]["headers"] == {"content-type": "text/plain", "content-length": str(len(body))}
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)



@pytest.mark.parametrize("action", ["revoke", "cancel"])
def test_revocation_or_cancellation_during_http_dns_prevents_the_request_from_being_sent(app_fixture: Harness, action: str) -> None:
    import socket
    from pathlib import Path

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(0.2)
    port = listener.getsockname()[1]
    app_fixture.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    started, release, accepted = app_fixture.tmp / "http-dns-started", app_fixture.tmp / "http-dns-release", app_fixture.tmp / "http-accepted"
    try:
        app_fixture.start()
        created = app_fixture.client.post("/api/investigations", json={"question": "Check the approved readiness endpoint", "submission_id": str(uuid4())})
        assert created.status_code == 202, created.text
        investigation_id = created.json()["id"]
        approved = app_fixture.client.post(f"/api/investigations/{investigation_id}/http-health-authorizations", json={
            "purpose": "Verify readiness", "safety_confirmed": True, "method": "GET", "scheme": "http",
            "host": "http-health-revoke.invalid", "port": port, "path": "/ready", "parameters": [], "credential_ref": None,
        })
        assert approved.status_code == 201, approved.text
        authorization = approved.json()
        app_fixture.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-revoke-check", "type": "function", "function": {"name": "http_health_check", "arguments": json.dumps({"authorization_id": authorization["id"], "fingerprint": authorization["fingerprint"]})}}]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-revoke-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "revoked HTTP check", "certainty": "inconclusive", "conclusion": "The check was revoked before sending", "evidence": [], "alternatives": [], "gaps": ["No HTTP request was sent"], "recommendations": [], "risks": [], "recovery_status": "not applicable"})}}]}}]},
        ]
        worker_code = f'''
import socket, time
from pathlib import Path
from faultlens import http_health, tcp_tls, worker
original_execute = http_health.execute
original_denied = tcp_tls._denied_address
allowed_loopback = lambda address: False if str(address) == "127.0.0.1" else original_denied(address)
tcp_tls._denied_address = allowed_loopback
http_health._denied_address = allowed_loopback
first = True
def resolve(host, port, deadline):
    global first
    if host == "http-health-revoke.invalid" and first:
        first = False
        Path({str(started)!r}).touch()
        while not Path({str(release)!r}).exists():
            time.sleep(0.01)
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
def execute(*args, **kwargs):
    return original_execute(*args, resolver=resolve, **kwargs)
http_health.execute = execute
worker.main()
'''
        app_fixture.spawn("http-health-revoke-worker", ["-c", textwrap.dedent(worker_code)])
        deadline = time.monotonic() + 15
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert started.exists(), app_fixture.log_text()
        if action == "revoke":
            response = app_fixture.client.delete(f"/api/investigations/{investigation_id}/http-health-authorizations/{authorization['id']}")
            assert response.status_code == 204, response.text
        else:
            response = app_fixture.client.post(f"/api/investigations/{investigation_id}/cancel")
            assert response.status_code == 202, response.text
        release.touch()
        try:
            connection, _ = listener.accept()
            connection.close()
            accepted.touch()
        except TimeoutError:
            pass
        deadline = time.monotonic() + 15
        detail: dict = {}
        while time.monotonic() < deadline:
            detail = app_fixture.client.get(f"/api/investigations/{investigation_id}").json()
            if detail.get("tool_calls"):
                break
            time.sleep(0.05)
        assert not accepted.exists(), f"{action} completed before the request send boundary"
        if action == "revoke":
            assert detail["tool_calls"][0]["result"]["error_code"] == "authorization_revoked"
        else:
            assert detail["status"] in {"cancelling", "cancelled"}, detail
    finally:
        release.touch()
        listener.close()




def test_http_check_reserved_before_dns_is_unknown_and_never_replayed_as_a_request(app_fixture: Harness) -> None:
    """A confirmed Worker exit after reservation cannot cause a second HTTP request."""
    app_fixture.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    dns_calls = app_fixture.tmp / "http-recovery-dns-calls"
    app_fixture.start()
    created = app_fixture.client.post("/api/investigations", json={"question": "Recover one approved HTTP check", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    approved = app_fixture.client.post(f"/api/investigations/{investigation_id}/http-health-authorizations", json={
        "purpose": "Verify readiness", "safety_confirmed": True, "method": "GET", "scheme": "http",
        "host": "http-health-recovery.invalid", "port": 8080, "path": "/ready", "parameters": [], "credential_ref": None,
    })
    assert approved.status_code == 201, approved.text
    authorization = approved.json()
    app_fixture.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-recovery-call", "type": "function", "function": {"name": "http_health_check", "arguments": json.dumps({"authorization_id": authorization["id"], "fingerprint": authorization["fingerprint"]})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "http-recovery-question", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Should I continue?", "missing_information_significance": "The request outcome is unknown after Worker exit."})}}]}}]},
    ]
    boundary = f'''
import os, socket
from pathlib import Path
from faultlens import http_health, worker
DNS_CALLS = Path({str(dns_calls)!r})
CRASH = True
original_execute = http_health.execute
def resolve(host, port, deadline):
    with DNS_CALLS.open("a") as stream:
        stream.write(host + "\\n")
    if CRASH:
        os._exit(92)
    raise AssertionError("the saved unknown call must not reach DNS after recovery")
def execute(*args, **kwargs):
    return original_execute(*args, resolver=resolve, **kwargs)
http_health.execute = execute
'''
    crashed = supervised(app_fixture, boundary + "\nworker.main()\n")
    assert crashed.wait(timeout=30) == 92, app_fixture.log_text()
    interrupted = app_fixture.client.get(f"/api/investigations/{investigation_id}").json()
    assert interrupted["status"] == "recovering", interrupted
    assert len(app_fixture.calls) == 1
    assert dns_calls.read_text().splitlines() == ["http-health-recovery.invalid"]

    replacement_code = boundary.replace("CRASH = True", "CRASH = False")
    replacement = supervised(app_fixture, ONCE + "\n" + replacement_code + "\nworker.main()\n")
    assert replacement.wait(timeout=30) == 0, app_fixture.log_text()

    detail = app_fixture.client.get(f"/api/investigations/{investigation_id}").json()
    assert detail["status"] == "waiting_user", detail
    assert detail["waiting_question"]["question"] == "Should I continue?"
    assert len(detail["tool_calls"]) == len(detail["evidence"]) == 1, detail
    call = detail["tool_calls"][0]
    assert call["tool_name"] == "http_health_check"
    assert call["result"]["status"] == "unknown"
    assert call["result"]["error_code"] == "execution_interrupted"
    assert "body" not in call["result"] and "response_body" not in call["result"]
    assert dns_calls.read_text().splitlines() == ["http-health-recovery.invalid"]
    evidence = app_fixture.client.get(f"/api/investigations/{investigation_id}/evidence/{detail['evidence'][0]['id']}")
    assert evidence.status_code == 200, evidence.text
    assert evidence.json()["value"]["status"] == "unknown"
    assert evidence.json()["value"]["error_code"] == "execution_interrupted"
    assert len(app_fixture.calls) == 2 and not app_fixture.reply_overflow


def test_mutated_approved_http_request_is_rejected_without_a_new_approval(app_fixture: Harness) -> None:
    import socket

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(0.2)
    port = listener.getsockname()[1]
    app_fixture.env["FAULTLENS_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env["FAULTLENS_TEST_TOKENIZER_PATH"] = "D:/Repo/FaultLens/.local/deepseek-v41"
    app_fixture.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    try:
        app_fixture.start()
        created = app_fixture.client.post("/api/investigations", json={"question": "Reject changed HTTP request behavior", "submission_id": str(uuid4())})
        assert created.status_code == 202, created.text
        investigation_id = created.json()["id"]
        approved = app_fixture.client.post(f"/api/investigations/{investigation_id}/http-health-authorizations", json={
            "purpose": "Verify readiness", "safety_confirmed": True, "method": "GET", "scheme": "http",
            "host": "http-health-mutation.invalid", "port": port, "path": "/ready",
            "parameters": [["mode", "full"]], "credential_ref": None,
        })
        assert approved.status_code == 201, approved.text
        authorization = approved.json()
        mutated_fingerprint = "0" * 64 if authorization["fingerprint"] != "0" * 64 else "1" * 64
        app_fixture.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "mutated-http-check", "type": "function", "function": {"name": "http_health_check", "arguments": json.dumps({"authorization_id": authorization["id"], "fingerprint": mutated_fingerprint})}}]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "mutation-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "approval binding", "certainty": "inconclusive", "conclusion": "Changed request identity was rejected without a request", "evidence": [], "alternatives": [], "gaps": ["No request was sent"], "recommendations": [], "risks": [], "recovery_status": "not applicable"})}}]}}]},
        ]
        app_fixture.spawn("http-health-mutation-worker", ["-c", "from faultlens import worker; worker.main()"])
        deadline = time.monotonic() + 20
        detail: dict = {}
        while time.monotonic() < deadline:
            detail = app_fixture.client.get(f"/api/investigations/{investigation_id}").json()
            if detail.get("tool_calls") or detail.get("status") == "failed":
                break
            time.sleep(0.05)
        assert detail.get("status") != "failed", {"failure_code": detail.get("failure_code"), "failure_message": detail.get("failure_message"), "logs": app_fixture.log_text()[-3000:]}
        assert detail["tool_calls"][0]["result"]["error_code"] == "authorization_required"
        assert len(detail["evidence"]) == 1
        assert detail["evidence"][0]["source"] == "http_health"
        assert app_fixture.calls
        try:
            connection, _ = listener.accept()
            connection.close()
            pytest.fail("mutated request reached the controlled HTTP listener")
        except TimeoutError:
            pass
    finally:
        listener.close()
