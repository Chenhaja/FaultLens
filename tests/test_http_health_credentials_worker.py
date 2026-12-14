from __future__ import annotations

import json
import shutil
import socket
import ssl
import subprocess
import textwrap
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest

from faultlens import http_health

from test_conversation_http import Harness, app


def test_worker_injects_deployment_credential_only_to_approved_https_target(
    app: Harness, tmp_path: Path,
) -> None:
    openssl = shutil.which("openssl")
    if openssl is None:
        candidate = Path("D:/app/Anaconda3/envs/faultlens/Library/bin/openssl.exe")
        if candidate.exists():
            openssl = str(candidate)
    if openssl is None:
        pytest.skip("local test-CA fixture requires openssl executable")

    ca_key, ca, key, csr, cert = [tmp_path / name for name in ("ca.key", "ca.pem", "server.key", "server.csr", "server.pem")]
    ext = tmp_path / "server.ext"
    ext.write_text("subjectAltName=DNS:credential-service.test\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n", encoding="ascii")
    commands = [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(ca_key), "-out", str(ca), "-days", "1", "-subj", "/CN=FaultLens Test CA", "-addext", "basicConstraints=critical,CA:TRUE"],
        ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(csr), "-subj", "/CN=credential-service.test"],
        ["x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(cert), "-days", "1", "-extfile", str(ext)],
    ]
    for command in commands:
        subprocess.run([openssl, *command], check=True, capture_output=True, timeout=20)

    secret = "worker-deployment-token-canary"
    seen: list[bytes] = []
    failures: list[BaseException] = []
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(str(cert), str(key))
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]

    def serve() -> None:
        try:
            raw, _ = listener.accept()
            with raw, server_context.wrap_socket(raw, server_side=True) as secured:
                data = bytearray()
                while b"\r\n\r\n" not in data:
                    block = secured.recv(1024)
                    if not block:
                        break
                    data.extend(block)
                seen.append(bytes(data))
                secured.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        except BaseException as exc:
            failures.append(exc)
        finally:
            listener.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    app.env.update(
        FAULTLENS_TOKENIZER_PATH="D:/Repo/FaultLens/.local/deepseek-v41",
        FAULTLENS_TEST_TOKENIZER_PATH="D:/Repo/FaultLens/.local/deepseek-v41",
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
        FAULTLENS_HTTP_HEALTH_CREDENTIALS=json.dumps([{
            "ref": "readiness", "scheme": "https", "host": "credential-service.test",
            "port": port, "type": "bearer", "token": secret,
        }]),
    )
    try:
        app.start()
        created = app.client.post("/api/investigations", json={"question": "Check approved readiness", "submission_id": str(uuid4())})
        assert created.status_code == 202, created.text
        investigation_id = created.json()["id"]
        approved = app.client.post(f"/api/investigations/{investigation_id}/http-health-authorizations", json={
            "purpose": "Verify readiness", "safety_confirmed": True, "method": "GET",
            "scheme": "https", "host": "credential-service.test", "port": port,
            "path": "/ready", "parameters": [], "credential_ref": "readiness",
        })
        assert approved.status_code == 201, approved.text
        authorization = approved.json()
        app.replies = [
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "credential-check", "type": "function", "function": {"name": "http_health_check", "arguments": json.dumps({"authorization_id": authorization["id"], "fingerprint": authorization["fingerprint"]})}}]}}]},
            {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": "credential-report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({"coverage": "one credential-scoped HTTPS check", "certainty": "inconclusive", "conclusion": "HTTP 200 observed; response body not inspected", "evidence": [], "alternatives": ["Response body not evaluated"], "gaps": ["HTTP status alone does not establish application correctness"], "recommendations": ["Use separate evidence for deeper health criteria"], "risks": ["No body-based conclusion is supported"], "recovery_status": "not applicable"})}}]}}]},
        ]
        worker_code = f'''
import socket
from faultlens import http_health, http_health_transport, worker
original_resolve = http_health_transport.tcp_dns.resolve
def resolve(host, resolved_port, deadline):
    if host == "credential-service.test":
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", resolved_port))]
    return original_resolve(host, resolved_port, deadline)
original_factory = http_health_transport.tcp_handshake.ssl.create_default_context
def trusted_context(*args, **kwargs):
    context = original_factory(*args, **kwargs)
    context.load_verify_locations(cafile={str(ca)!r})
    return context
http_health_transport.tcp_handshake.ssl.create_default_context = trusted_context
original_denied = http_health_transport.tcp_tls._denied_address
http_health_transport.tcp_tls._denied_address = lambda address: False if str(address) == "127.0.0.1" else original_denied(address)
original_execute = http_health.execute
def execute(*args, **kwargs):
    return original_execute(*args, resolver=resolve, **kwargs)
http_health.execute = execute
worker.main()
'''
        app.spawn("http-health-credential-worker", ["-c", textwrap.dedent(worker_code)])
        deadline = time.monotonic() + 20
        detail: dict = {}
        while time.monotonic() < deadline:
            detail = app.client.get(f"/api/investigations/{investigation_id}").json()
            if detail.get("status") in {"completed_conclusive", "completed_inconclusive", "failed"}:
                break
            time.sleep(0.05)
        assert detail.get("status") == "completed_inconclusive", {"detail": detail, "logs": app.log_text()[-3000:]}
        assert len(seen) == 1
        assert b"Authorization: Bearer " + secret.encode("ascii") in seen[0]
        assert secret not in json.dumps(detail)
        evidence_id = detail["evidence"][0]["id"]
        evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence/{evidence_id}")
        assert evidence.status_code == 200, evidence.text
        assert secret not in evidence.text
    finally:
        listener.close()
        thread.join(timeout=5)
        assert not thread.is_alive()
    assert not failures
