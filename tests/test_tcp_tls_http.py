from __future__ import annotations

import json
import socket
import sys
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app
from test_recovery_http import ONCE, supervised


@pytest.fixture(autouse=True)
def tcp_test_context_capacity(app: Harness) -> None:
    """Size the local model stub context for the current TCP tool schema."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")


def test_tcp_tls_limits_metadata(app: Harness) -> None:
    """Public metadata reports the deployed TCP-only admission limits, without a probe."""
    app.start()
    created = app.client.post("/api/investigations", json={"question": "TCP limits", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    response = app.client.get(f"/api/investigations/{created.json()['id']}/tcp-tls-authorizations")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "checks": [],
        "limits": {
            "operational_deadline_seconds": 5,
            "max_tls_input_bytes": 262144,
            "max_tls_output_bytes": 65536,
            "max_concurrent_checks_per_investigation": 1,
            "max_attempts_per_target": 3,
            "max_attempts_per_investigation": 6,
            "min_attempt_interval_per_target_seconds": 1,
            "min_attempt_interval_per_investigation_seconds": 1,
        },
    }
    assert app.calls == []


@pytest.mark.parametrize("window", ["before_reservation", "reserved", "connected", "check_saved", "evidence_saved", "denied_saved", "failed_saved"])
def test_tcp_confirmed_exit_never_reconnects_ambiguous_call(app: Harness, window: str) -> None:
    """Real supervisor/PG replay keeps one logical attempt and one evidence identity."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "recover TCP", "submission_id": str(uuid4())})
    assert created.status_code == 202
    identifier = created.json()["id"]
    target = {"host": "tcp-test.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "durable-tcp", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "recovery-wait", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Continue?", "missing_information_significance": "single observation only"})}}]}}]},
    ]
    connects = app.tmp / "connections"
    boundary = f'''
import os, socket
from pathlib import Path
from faultlens import tcp_tls, worker
WINDOW = {window!r}
original_resolve = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        if CRASH and WINDOW == "reserved":
            os._exit(92)
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1" if WINDOW == "denied_saved" else "10.0.0.4", port))]
    return original_resolve(host, port, *args, **kwargs)
class Connection:
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def settimeout(self, seconds): pass
    def connect(self, address): connect(address)
def connect(*args, **kwargs):
    with Path({str(connects)!r}).open("a") as stream:
        stream.write("connect\\n")
    if CRASH and WINDOW == "connected":
        os._exit(92)
    if WINDOW == "failed_saved":
        raise OSError("controlled connection failure")
    return Connection()
tcp_tls.tcp_dns.resolve = resolve
from types import SimpleNamespace
tcp_tls.socket = SimpleNamespace(socket=lambda *args: Connection())
original_execute = tcp_tls.execute
def execute(*args, **kwargs):
    if CRASH and WINDOW == "before_reservation":
        os._exit(92)
    result = original_execute(*args, **kwargs)
    if CRASH and WINDOW == "check_saved":
        os._exit(92)
    if not CRASH and WINDOW == "reserved":
        tcp_tls.MAX_ATTEMPTS_PER_TARGET = 1
        tcp_tls.MIN_ATTEMPT_INTERVAL_SECONDS = 0
        try:
            original_execute(*args, **dict(kwargs, call_id="next-logical-call"))
        except tcp_tls.TcpTlsFailure as exc:
            assert exc.code == "attempt_limit_exhausted", exc.code
        else:
            raise AssertionError("interrupted reservation must remain charged")
    return result
tcp_tls.execute = execute
original_record = worker.investigations.record_tcp_tls_evidence
def record(*args, **kwargs):
    result = original_record(*args, **kwargs)
    if CRASH and WINDOW in {"evidence_saved", "denied_saved", "failed_saved"}:
        os._exit(92)
    return result
worker.investigations.record_tcp_tls_evidence = record
'''
    crashed = supervised(app, "CRASH = True\n" + boundary + "\nworker.main()\n")
    assert crashed.wait(timeout=30) == 92, app.log_text()
    before = app.client.get(f"/api/investigations/{identifier}").json()
    assert before["status"] == "recovering", before
    replacement = supervised(app, ONCE + "\nCRASH = False\n" + boundary + "\nworker.main()\n")
    assert replacement.wait(timeout=30) == 0, app.log_text()
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == "waiting_user", detail
    checks = app.client.get(f"/api/investigations/{identifier}/tcp-tls-authorizations").json()["checks"]
    assert len(checks) == 1, checks
    expected = "unknown" if window in {"reserved", "connected"} else "denied" if window == "denied_saved" else "failed" if window == "failed_saved" else "succeeded"
    assert checks[0]["status"] == expected, checks
    assert (connects.read_text().splitlines() if connects.exists() else []) == ([] if window in {"reserved", "denied_saved"} else ["connect"])
    assert len(detail["evidence"]) == len(detail["tool_calls"]) == 1, detail
    saved = app.client.get(f"/api/investigations/{identifier}/evidence/{detail['evidence'][0]['id']}").json()
    assert saved["value"]["status"] == expected
    assert detail["tool_calls"][0]["result"]["evidence_ids"] == [saved["id"]]
    if before["evidence"]:
        assert before["evidence"][0]["id"] == saved["id"]
    if expected == "unknown":
        assert saved["value"]["error_code"] == "execution_interrupted"
    assert len(app.calls) == 2


def test_live_duplicate_cannot_interrupt_tcp_owner_or_change_arguments(app: Harness) -> None:
    """Two concurrent callers in the live worker cannot manufacture recovery proof."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "concurrent TCP replay", "submission_id": str(uuid4())})
    assert created.status_code == 202
    identifier = created.json()["id"]
    target = {"host": "tcp-test.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "live-tcp", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "live-wait", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Continue?", "missing_information_significance": "single observation"})}}]}}]},
    ]
    process = supervised(app, ONCE + '''
import socket, threading
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
from faultlens import tcp_tls
entered, release = threading.Event(), threading.Event()
original_resolve = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        entered.set()
        assert release.wait(10)
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
    return original_resolve(host, port, *args, **kwargs)
tcp_tls.tcp_dns.resolve = resolve
original_execute = tcp_tls.execute
def execute(*args, **kwargs):
    with ThreadPoolExecutor() as executor:
        first = executor.submit(original_execute, *args, **kwargs)
        assert entered.wait(10)
        try:
            try:
                original_execute(*args, **dict(kwargs, worker_run_id=uuid4()))
            except tcp_tls.TcpTlsFailure as exc:
                assert exc.code == "worker_owner_lost", exc.code
            else:
                raise AssertionError("unowned caller must not execute")
            for conflict in (False, True):
                changed = list(args)
                if conflict:
                    changed[5] = not changed[5]
                try:
                    original_execute(*changed, **kwargs)
                except tcp_tls.TcpTlsFailure as exc:
                    assert exc.code == ("call_identity_conflict" if conflict else "operation_in_progress"), exc.code
                else:
                    raise AssertionError("live replay must refuse")
        finally:
            release.set()
        result = first.result(10)
    # Terminal replays reuse the saved check despite current rate/concurrency limits.
    assert original_execute(*args, **kwargs) == result
    return result
tcp_tls.execute = execute
original_record = worker.investigations.record_tcp_tls_evidence
def record(*args, **kwargs):
    with ThreadPoolExecutor() as executor:
        futures = [executor.submit(original_record, *args, **kwargs) for _ in range(2)]
        ids = [future.result(10) for future in futures]
    assert ids[0] == ids[1]
    return ids[0]
worker.investigations.record_tcp_tls_evidence = record
worker.main()
''')
    assert process.wait(timeout=30) == 0, app.log_text()
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == "waiting_user", detail
    assert len(detail["evidence"]) == len(detail["tool_calls"]) == 1
    checks = app.client.get(f"/api/investigations/{identifier}/tcp-tls-authorizations").json()["checks"]
    assert len(checks) == 1 and checks[0]["status"] == "denied", checks
    assert checks[0]["result"]["error_code"] == "network_policy_denied"
    assert len(app.calls) == 2


def test_approved_tcp_check_runs_in_worker_and_persists_result(app: Harness) -> None:
    """Exercise API authorization, the real worker socket path, and durable API result."""
    accepted = threading.Event()
    revocation_done = threading.Event()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]

    def serve() -> None:
        try:
            listener.settimeout(10)
            connection, _ = listener.accept()
            accepted.set()
            connection.close()
        except TimeoutError:
            pass
        finally:
            listener.close()

    server = threading.Thread(target=serve, daemon=True)
    app.start()
    created = app.client.post("/api/investigations", json={"question": "check controlled endpoint", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json={"host": "tcp-test.invalid", "port": port, "tls": False})
    assert approval.status_code == 201, approval.text
    authorization_id = approval.json()["id"]
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "tcp-check", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": authorization_id, "host": "tcp-test.invalid", "port": port, "tls": False})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "tcp-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "one controlled TCP check", "certainty": "inconclusive", "conclusion": "TCP connection accepted", "evidence": [], "alternatives": ["TLS was not tested"], "gaps": ["single check"], "recommendations": ["perform a separately approved TLS check if needed"], "risks": ["single check is not continuous monitoring"], "recovery_status": "not applicable"})}}]}}]},
    ]
    # Replace only the resolver boundary and permit this exact controlled local
    # listener in the child; production safety remains active for other addresses.
    started_path = app.tmp / "tcp-connect-started"
    release_path = app.tmp / "tcp-connect-release"
    worker_code = f'''
import socket
import time
from pathlib import Path
from faultlens import tcp_tls, worker
original_resolve = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
    return original_resolve(host, port, *args, **kwargs)
tcp_tls.tcp_dns.resolve = resolve
original_denied = tcp_tls._denied_address
def denied(address):
    if str(address) == "127.0.0.1":
        return False
    return original_denied(address)
tcp_tls._denied_address = denied
original_socket = socket.socket
class DelayedSocket(original_socket):
    def connect(self, address):
        Path({str(started_path)!r}).write_text("started")
        deadline = time.monotonic() + 10
        while not Path({str(release_path)!r}).exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        return super().connect(address)
from types import SimpleNamespace
tcp_tls.socket = SimpleNamespace(socket=DelayedSocket)
worker.main()
'''
    app.spawn("tcp-worker", ["-c", worker_code])
    deadline = time.monotonic() + 10
    while not started_path.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert started_path.exists(), "worker must reach the post-authorization connection boundary"
    # API/Worker startup must not consume the controlled listener's accept window.
    server.start()

    def revoke_during_check() -> None:
        revoked = app.client.delete(f"/api/investigations/{investigation_id}/tcp-tls-authorizations/{authorization_id}")
        assert revoked.status_code == 204
        revocation_done.set()

    revoker = threading.Thread(target=revoke_during_check, daemon=True)
    revoker.start()
    assert not revocation_done.wait(timeout=0.1), "revoke must wait while the authorized check holds its lock"
    release_path.write_text("release")
    revoker.join(timeout=5)
    assert revocation_done.is_set(), "revoke must complete after the bounded connection attempt"
    assert accepted.wait(timeout=5), "approved worker must connect to the controlled loopback listener"
    deadline = time.monotonic() + 20
    response = None
    while time.monotonic() < deadline:
        response = app.client.get(f"/api/investigations/{investigation_id}/tcp-tls-authorizations")
        checks = response.json().get("checks", [])
        if any(check.get("status") in {"succeeded", "failed", "denied"} for check in checks):
            break
        time.sleep(0.05)
    server.join(timeout=1)
    assert response is not None and response.status_code == 200
    result = response.json()["checks"]
    assert len(result) == 1
    assert result[0]["status"] == "succeeded", {
        "result": result,
        "investigation": {key: app.client.get(f"/api/investigations/{investigation_id}").json().get(key) for key in ("status", "failure_code", "failure_message", "waiting_question")},
        "model_calls": len(app.calls),
        "tool_names": [tool["function"]["name"] for call in app.calls for tool in call["body"].get("tools", [])],
        "worker_logs": [
            {key: item.get(key) for key in ("event", "error_code", "exception_type", "stack")}
            for line in app.log_text().splitlines()
            if line.startswith("{")
            for item in [json.loads(line)]
            if item.get("logger") == "faultlens.worker"
        ],
    }
    assert result[0]["result"]["outcome"] == "connected"
    assert accepted.is_set(), "worker must connect to the controlled loopback listener"
    deadline = time.monotonic() + 5
    detail = {}
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        progress_ready = any(
            item["call_id"] == "tcp-check" and item.get("observation") is not None
            for item in detail.get("responsiveness", [])
        )
        if detail["evidence"] and progress_ready:
            break
        time.sleep(0.02)
    assert len(detail["evidence"]) == 1, detail
    evidence_id = detail["evidence"][0]["id"]
    progress = next(item for item in detail["responsiveness"] if item["call_id"] == "tcp-check")
    assert progress["rationale"]
    assert progress["observation"] == "已取得 1 份观测材料。"
    assert progress["next_step"]
    assert "tcp-test.invalid" not in json.dumps(progress)
    assert detail["tool_calls"][-1]["tool_name"] == "tcp_tls_check", detail["tool_calls"]
    assert detail["tool_calls"][-1]["result"]["evidence_ids"] == [evidence_id]
    saved = app.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
    assert saved.status_code == 200, saved.text
    assert saved.json()["value"]["outcome"] == "connected"
    assert saved.json()["value"]["network_view"] == "worker"
    assert saved.json()["value"]["pinned_address"] == "127.0.0.1"
    assert saved.json()["value"]["observed_at"] == result[0]["result"]["observed_at"]
    assert saved.json()["executed_at"] is not None


def test_mixed_dns_answers_are_denied_before_any_connection(app: Harness) -> None:
    """A single unsafe DNS answer rejects the target before connecting to any address."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(0.5)
    port = listener.getsockname()[1]
    app.start()
    created = app.client.post("/api/investigations", json={"question": "check controlled endpoint", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json={"host": "tcp-test.invalid", "port": port, "tls": False})
    assert approval.status_code == 201, approval.text
    authorization_id = approval.json()["id"]
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "mixed-dns-check", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": authorization_id, "host": "tcp-test.invalid", "port": port, "tls": False})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "denied-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "mixed DNS answer policy", "certainty": "inconclusive", "conclusion": "target denied", "evidence": [], "alternatives": [], "gaps": ["no connection made"], "recommendations": [], "risks": [], "recovery_status": "not applicable"})}}]}}]},
    ]
    worker_code = '''
import socket
from faultlens import tcp_tls, worker
original = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        return [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("8.8.8.8", port)),
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port)),
        ]
    return original(host, port, *args, **kwargs)
tcp_tls.tcp_dns.resolve = resolve
worker.main()
'''
    app.spawn("tcp-worker", ["-c", worker_code])
    deadline = time.monotonic() + 20
    checks = []
    while time.monotonic() < deadline:
        checks = app.client.get(f"/api/investigations/{investigation_id}/tcp-tls-authorizations").json()["checks"]
        if checks and checks[0].get("status") in {"denied", "failed", "succeeded"}:
            break
        time.sleep(0.05)
    try:
        with pytest.raises(TimeoutError):
            listener.accept()
    finally:
        listener.close()
    assert checks and checks[0]["status"] == "denied", checks
    assert checks[0]["result"]["error_code"] == "network_policy_denied"


def test_revoked_tcp_authorization_never_connects(app: Harness) -> None:
    """A revoked approval is rejected by the worker before any socket connection."""
    connections: list[object] = []
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    listener.settimeout(0.5)
    app.start()
    created = app.client.post("/api/investigations", json={"question": "check controlled endpoint", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json={"host": "127.0.0.1", "port": port, "tls": False})
    assert approval.status_code == 201, approval.text
    authorization_id = approval.json()["id"]
    revoked = app.client.delete(f"/api/investigations/{investigation_id}/tcp-tls-authorizations/{authorization_id}")
    assert revoked.status_code == 204
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "revoked-check", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": authorization_id, "host": "127.0.0.1", "port": port, "tls": False})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "denied-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "revoked authorization attempt", "certainty": "inconclusive", "conclusion": "check denied", "evidence": [], "alternatives": [], "gaps": ["connection was not made"], "recommendations": [], "risks": [], "recovery_status": "not applicable"})}}]}}]},
    ]
    app.worker()
    deadline = time.monotonic() + 20
    persisted = []
    while time.monotonic() < deadline:
        persisted = app.client.get(f"/api/investigations/{investigation_id}/tcp-tls-authorizations").json()["checks"]
        if persisted and persisted[0].get("status") in {"denied", "failed", "succeeded"}:
            break
        time.sleep(0.05)
    try:
        try:
            connections.append(listener.accept())
        except TimeoutError:
            pass
    finally:
        listener.close()
    assert persisted and persisted[0]["status"] == "denied", persisted
    assert persisted[0]["result"]["error_code"] == "authorization_required"
    assert connections == [], "revoked authorization must produce zero TCP connections"


@pytest.mark.parametrize("action", ["cancel", "revoke"])
def test_cancel_or_revoke_during_dns_denies_connect(app: Harness, action: str) -> None:
    """Cancellation or revocation wins during resolution, before any connection."""
    app.start()
    created = app.client.post("/api/investigations", json={"question": "cancel during resolution", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    target = {"host": "tcp-test.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201, approval.text
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "cancel-dns-check", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]}]
    if action == "revoke":
        app.replies.append({"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "revoked-dns-question", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Authorize a new check?", "missing_information_significance": "authorization was revoked"})}}]}}]})
        app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    resolving = app.tmp / "resolving"
    release = app.tmp / "release-dns"
    connected = app.tmp / "unexpected-connect"
    app.spawn("tcp-worker", ["-c", f'''
import socket
import time
from pathlib import Path
from faultlens import tcp_tls, worker
original = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        Path({str(resolving)!r}).touch()
        deadline = time.monotonic() + 10
        while not Path({str(release)!r}).exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", port))]
    return original(host, port, *args, **kwargs)
def connect(*args, **kwargs):
    Path({str(connected)!r}).touch()
    raise AssertionError("cancelled target must not connect")
tcp_tls.tcp_dns.resolve = resolve
from types import SimpleNamespace
tcp_tls.socket = SimpleNamespace(socket=connect)
worker.main()
'''])
    deadline = time.monotonic() + 10
    while not resolving.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert resolving.exists(), "worker must reach the DNS boundary"
    if action == "cancel":
        cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
        assert cancelled.status_code == 202, cancelled.text
    else:
        revoked = app.client.delete(f"/api/investigations/{investigation_id}/tcp-tls-authorizations/{approval.json()['id']}")
        assert revoked.status_code == 204, revoked.text
    release.touch()
    deadline = time.monotonic() + 10
    detail = {}
    expected_status = "cancelled" if action == "cancel" else "waiting_user"
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] == expected_status:
            break
        time.sleep(0.02)
    assert detail["status"] == expected_status, detail
    assert not connected.exists()
    assert len(app.calls) == (1 if action == "cancel" else 2)
    assert len(detail["tool_calls"]) == 1, detail
    result = detail["tool_calls"][0]["result"]
    assert result["error_code"] == "authorization_revoked_or_cancelled"
    if action == "cancel":
        assert result["returned_after_cancel"] is True
        assert result["used_for_analysis"] is False


def test_authorization_requires_operator_and_rejects_terminal_investigation(app: Harness) -> None:
    """Only authenticated same-origin operators can approve; terminal investigations cannot."""
    app.start()
    created = app.client.post("/api/investigations", json={"question": "authorization boundary", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    endpoint = f"/api/investigations/{investigation_id}/tcp-tls-authorizations"
    target = {"host": "service.internal", "port": 443, "tls": True}
    assert app.client.post(endpoint, json=target, auth=None).status_code == 401
    assert app.client.post(endpoint, json=target, headers={"Origin": "https://untrusted.invalid"}).status_code == 403
    assert app.client.get(endpoint).json()["checks"] == []
    cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
    assert cancelled.status_code == 202, cancelled.text
    response = app.client.post(endpoint, json=target)
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == "investigation_not_active"
    assert app.client.get(endpoint).json()["checks"] == []
    assert app.calls == []


@pytest.mark.parametrize("mismatch", ["investigation", "host", "port", "tls"])
def test_authorization_cannot_be_reused_for_another_scope(app: Harness, mismatch: str) -> None:
    """Only the exact approved investigation, host, port and protocol can execute."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "scope validation", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    target = {"host": "127.0.0.1", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201, approval.text
    if mismatch == "investigation":
        other = app.client.post("/api/investigations", json={"question": "other scope", "submission_id": str(uuid4())})
        assert other.status_code == 202, other.text
        investigation_id = other.json()["id"]
        # Cancel the original queued investigation so only the attempted reuse is processed.
        cancelled = app.client.post(f"/api/investigations/{created.json()['id']}/cancel")
        assert cancelled.status_code == 202, cancelled.text
    elif mismatch == "host":
        target["host"] = "localhost"
    elif mismatch == "port":
        target["port"] = 444
    else:
        target["tls"] = True
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "wrong-scope", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "scope-question", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Approve the actual target?", "missing_information_significance": "no matching authorization"})}}]}}]},
    ]
    app.worker()
    deadline = time.monotonic() + 20
    detail = {}
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail.get("status") in {"waiting_user", "failed"}:
            break
        time.sleep(0.05)
    assert detail.get("status") == "waiting_user", detail
    assert len(detail["tool_calls"]) == 1
    assert detail["tool_calls"][0]["result"]["error_code"] == "authorization_required"
    assert len(app.calls) == 2


@pytest.mark.parametrize("action", ["cancel", "revoke"])
def test_inactive_tcp_admission_has_no_network_side_effects(app: Harness, action: str) -> None:
    """An operator cancellation/revocation before reservation cannot spend TCP admission."""
    app.start()
    created = app.client.post("/api/investigations", json={"question": "stop before TCP admission", "submission_id": str(uuid4())})
    assert created.status_code == 202
    identifier = created.json()["id"]
    target = {"host": "tcp-test.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "stopped-tcp", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approval.json()["id"], **target})}}]}}]}]
    entered, release, verified = [app.tmp / name for name in ("before-admission", "release-admission", "admission-verified")]
    app.spawn("tcp-worker", ["-c", f'''
import time
from pathlib import Path
from faultlens import tcp_tls, worker
original_execute = tcp_tls.execute
def forbidden(*args):
    raise AssertionError("inactive admission reached network boundary")
tcp_tls.tcp_dns.resolve = forbidden
tcp_tls._connect = forbidden
def execute(*args, **kwargs):
    Path({str(entered)!r}).touch()
    deadline = time.monotonic() + 10
    while not Path({str(release)!r}).exists():
        assert time.monotonic() < deadline
        time.sleep(0.01)
    try:
        result = original_execute(*args, **kwargs)
    except tcp_tls.TcpTlsFailure as exc:
        assert {action!r} == "cancel" and exc.code == "investigation_not_active", exc.code
        result = {{"status": "denied", "error_code": exc.code}}
    else:
        assert {action!r} == "revoke" and result["error_code"] == "authorization_required", result
    with args[0].connection() as conn:
        count = conn.execute("SELECT count(*) AS n FROM tcp_tls_checks WHERE investigation_id=%s AND result->>'error_code' IS DISTINCT FROM 'authorization_required'", (args[1],)).fetchone()["n"]
    assert count == 0, count
    Path({str(verified)!r}).touch()
    return result
tcp_tls.execute = execute
worker.main()
'''])
    deadline = time.monotonic() + 10
    while not entered.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert entered.exists(), app.log_text()
    if action == "cancel":
        assert app.client.post(f"/api/investigations/{identifier}/cancel").status_code == 202
    else:
        assert app.client.delete(f"/api/investigations/{identifier}/tcp-tls-authorizations/{approval.json()['id']}").status_code == 204
    release.touch()
    deadline = time.monotonic() + 10
    while not verified.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert verified.exists(), app.log_text()


@pytest.mark.parametrize("scenario", ["attempts", "frequency", "concurrent", "recovery"])
def test_investigation_tcp_limits_span_approved_targets(app: Harness, scenario: str) -> None:
    """Real API/PG/worker allocation, with only DNS/connect replaced (no probes)."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "TCP investigation limits", "submission_id": str(uuid4())})
    assert created.status_code == 202
    identifier = created.json()["id"]
    targets = [{"host": f"tcp-{index}.invalid", "port": 443, "tls": False} for index in range(8)]
    approvals = []
    for target in targets:
        response = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
        assert response.status_code == 201
        approvals.append(response.json()["id"])
    # A rejected authorization is durable evidence, not a network allocation.
    revoked = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=targets[7])
    assert revoked.status_code == 201
    assert app.client.delete(f"/api/investigations/{identifier}/tcp-tls-authorizations/{revoked.json()['id']}").status_code == 204
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "scope-tcp", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": approvals[0], **targets[0]})}}]}}]},
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "scope-wait", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Continue?", "missing_information_significance": "TCP limit reached"})}}]}}]},
    ]
    observations = app.tmp / "tcp-admissions"
    boundary = f'''
import socket, os, threading
from pathlib import Path
from uuid import UUID
from concurrent.futures import ThreadPoolExecutor
from faultlens import tcp_tls, worker
SCENARIO = {scenario!r}
APPROVALS = {approvals!r}
REVOKED = {revoked.json()['id']!r}
entered, release = threading.Event(), threading.Event()
def resolve(host, port, deadline):
    with Path({str(observations)!r}).open("a") as stream:
        stream.write(host + "\\n")
    if SCENARIO == "recovery" and CRASH and host == "tcp-0.invalid":
        os._exit(92)
    if SCENARIO == "concurrent":
        entered.set()
        assert release.wait(10)
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", port))]
tcp_tls.tcp_dns.resolve = resolve
tcp_tls._connect = lambda *args: "connected"
original_execute = tcp_tls.execute
def execute(*args, **kwargs):
    pool, investigation = args[:2]
    def age():
        # Advance only durable test timestamps; production clocks/limits stay real.
        with pool.connection() as conn:
            conn.execute("UPDATE tcp_tls_checks SET created_at=created_at - interval '2 seconds' WHERE investigation_id=%s", (investigation,))
    def call(index, identity):
        changed = list(args)
        changed[2] = UUID(APPROVALS[index])
        changed[3] = f"tcp-{{index}}.invalid"
        return original_execute(*changed, **dict(kwargs, call_id=identity))
    def denied(index, identity, code):
        try:
            call(index, identity)
        except tcp_tls.TcpTlsFailure as exc:
            assert exc.code == code, exc.code
        else:
            raise AssertionError("allocation should be denied: " + code)
    if SCENARIO == "recovery" and not CRASH:
        result = original_execute(*args, **kwargs)
        assert result["error_code"] == "execution_interrupted", result
        age()
        denied(7, "after-recovery", "investigation_attempt_limit_exhausted")
        assert original_execute(*args, **kwargs) == result
        Path({str(app.tmp / 'gate-assertions-passed')!r}).touch()
        return result
    rejected = list(args)
    rejected[2] = UUID(REVOKED)
    rejected[3] = "tcp-7.invalid"
    result = original_execute(*rejected, **dict(kwargs, call_id="revoked"))
    assert result["error_code"] == "authorization_required", result
    if SCENARIO == "recovery":
        for index in range(1, 6):
            assert call(index, f"prefill-{{index}}")["status"] == "succeeded"
            age()
        return original_execute(*args, **kwargs)
    if SCENARIO == "concurrent":
        with ThreadPoolExecutor() as executor:
            first = executor.submit(original_execute, *args, **kwargs)
            assert entered.wait(10)
            try:
                denied(1, "concurrent-target", "concurrency_limit_exhausted")
            finally:
                release.set()
            result = first.result(10)
        denied(1, "after-concurrent", "investigation_frequency_limit_exhausted")
    else:
        result = original_execute(*args, **kwargs)
        assert result["status"] == "succeeded", result
        if SCENARIO == "frequency":
            denied(1, "other-target", "investigation_frequency_limit_exhausted")
        else:
            for index in range(1, 6):
                age()
                assert call(index, f"distinct-{{index}}")["status"] == "succeeded"
            age()
            denied(7, "over-cap", "investigation_attempt_limit_exhausted")
            # Fresh approval for an already used target must not reset the cap.
            renewed = tcp_tls.approve(pool, investigation, "tcp-0.invalid", 443, False)
            APPROVALS[0] = renewed["id"]
            denied(0, "new-approval", "investigation_attempt_limit_exhausted")
    assert original_execute(*args, **kwargs) == result
    with pool.connection() as conn:
        count = conn.execute("SELECT count(*) AS n FROM tcp_tls_checks WHERE investigation_id=%s", (investigation,)).fetchone()["n"]
    assert count == (7 if SCENARIO == "attempts" else 2), count
    Path({str(app.tmp / 'gate-assertions-passed')!r}).touch()
    return result
tcp_tls.execute = execute
'''
    if scenario == "recovery":
        crashed = supervised(app, "CRASH = True\n" + boundary + "\nworker.main()\n")
        assert crashed.wait(timeout=30) == 92, app.log_text()
    process = supervised(app, ONCE + "\nCRASH = False\n" + boundary + "\nworker.main()\n")
    assert process.wait(timeout=30) == 0, app.log_text()
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert detail["status"] == "waiting_user", detail
    assert (app.tmp / "gate-assertions-passed").exists(), detail
    checks = [check for check in app.client.get(f"/api/investigations/{identifier}/tcp-tls-authorizations").json()["checks"] if check["status"] is not None]
    assert len(checks) == (7 if scenario in {"attempts", "recovery"} else 2), checks
    assert len(observations.read_text().splitlines()) == (6 if scenario in {"attempts", "recovery"} else 1)
    assert len(app.calls) == 2


@pytest.mark.parametrize("reauthorize", [False, True])
@pytest.mark.parametrize("limit", ["frequency", "attempts"])
def test_target_limits_survive_new_authorization(app: Harness, reauthorize: bool, limit: str) -> None:
    """A fresh approval must not reset a target's durable frequency or attempt limit."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    check_count = 2 if limit == "frequency" else 4
    if limit == "attempts":
        app.delay = 1.1
    app.start()
    created = app.client.post("/api/investigations", json={"question": "check controlled endpoint", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    target = {"host": "tcp-test.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201, approval.text
    authorization_id = approval.json()["id"]

    def next_check(body):
        tool_messages = [message for message in body["messages"] if message["role"] == "tool"]
        if 0 < len(tool_messages) < check_count and reauthorize:
            renewed = app.client.post(f"/api/investigations/{investigation_id}/tcp-tls-authorizations", json=target)
            assert renewed.status_code == 201, renewed.text
            current_authorization = renewed.json()["id"]
        else:
            current_authorization = authorization_id
        if len(tool_messages) >= check_count:
            return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "wait-after-limit", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({"question": "Continue later?", "missing_information_significance": "frequency limit exhausted"})}}]}}]}
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": f"frequency-{len(tool_messages)}", "type": "function", "function": {"name": "tcp_tls_check", "arguments": json.dumps({"authorization_id": current_authorization, **target})}}]}}]}

    app.replies = [next_check] * (check_count + 1)
    app.spawn("tcp-worker", ["-c", '''
import socket
from faultlens import tcp_tls, worker
original = tcp_tls.tcp_dns.resolve
def resolve(host, port, *args, **kwargs):
    if host == "tcp-test.invalid":
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))]
    return original(host, port, *args, **kwargs)
tcp_tls.tcp_dns.resolve = resolve
worker.main()
'''])
    deadline = time.monotonic() + 20
    detail = {}
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail.get("status") in {"waiting_user", "failed"}:
            break
        time.sleep(0.05)
    assert detail.get("status") == "waiting_user", detail
    calls = detail["tool_calls"]
    assert len(calls) == check_count, calls
    assert all(call["result"]["error_code"] == "network_policy_denied" for call in calls[:-1])
    assert calls[-1]["result"]["error_code"] == ("frequency_limit_exhausted" if limit == "frequency" else "attempt_limit_exhausted")
    assert len(app.calls) == check_count + 1
