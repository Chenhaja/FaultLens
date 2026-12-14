from __future__ import annotations

import shutil
import socket
import ssl
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from pytest import MonkeyPatch

from faultlens import tcp_handshake, tcp_tls
from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec
from faultlens import http_health_transport
from faultlens.http_health_transport import request


@pytest.fixture
def local_certificates(tmp_path: Path) -> tuple[Path, Path, Path]:
    openssl = shutil.which("openssl")
    if openssl is None:
        candidate = Path("D:/app/Anaconda3/envs/faultlens/Library/bin/openssl.exe")
        if candidate.exists():
            openssl = str(candidate)
    if openssl is None:
        pytest.skip("local test-CA fixture requires openssl executable")
    ca_key, ca, key, csr, cert = [tmp_path / name for name in ("ca.key", "ca.pem", "server.key", "server.csr", "server.pem")]
    ext = tmp_path / "server.ext"
    ext.write_text("subjectAltName=DNS:service.test\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n", encoding="ascii")
    commands = [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(ca_key), "-out", str(ca), "-days", "1", "-subj", "/CN=FaultLens Test CA", "-addext", "basicConstraints=critical,CA:TRUE"],
        ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(csr), "-subj", "/CN=service.test"],
        ["x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(cert), "-days", "1", "-extfile", str(ext)],
    ]
    for command in commands:
        subprocess.run([openssl, *command], check=True, capture_output=True, timeout=20)
    return ca, cert, key


def test_https_health_transport_uses_verified_bounded_tls_stream(monkeypatch: MonkeyPatch, local_certificates: tuple[Path, Path, Path]) -> None:
    ca, cert, key = local_certificates
    requests: list[bytes] = []
    original_factory = ssl.create_default_context

    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(str(cert), str(key))
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    failures: list[BaseException] = []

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
                requests.append(bytes(data).split(b"\r\n", 1)[0])
                secured.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 15\r\nSet-Cookie: secret\r\n\r\ntls-body-canary")
        except BaseException as exc:
            failures.append(exc)
        finally:
            listener.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    def trusted_context() -> ssl.SSLContext:
        context = original_factory()
        context.load_verify_locations(cafile=str(ca))
        return context
    monkeypatch.setattr(tcp_handshake.ssl, "create_default_context", trusted_context)
    monkeypatch.setattr(tcp_tls, "_denied_address", lambda address: False)
    try:
        spec = HttpHealthSpec.create(
            purpose="local TLS health check", safety_confirmed=True, method="GET",
            scheme="https", host="service.test", port=port, path="/ready", parameters=(),
            execution_view="worker", credential_ref=None,
        )
        result = request(spec, resolver=lambda host, resolved_port, deadline: [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", resolved_port))])
        assert result.status_code == 200
        assert result.body_bytes == len(b"tls-body-canary")
        assert result.headers == {"content-length": "15"}
        assert len(requests) == 1 and requests[0].startswith(b"GET /ready HTTP/1.1")
    finally:
        listener.close()
        thread.join(timeout=5)
        assert not thread.is_alive()
    assert not failures


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = b"product-agnostic-secret-body"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


def test_summary_never_contains_response_body(monkeypatch: MonkeyPatch) -> None:
    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        spec = HttpHealthSpec.create(
            purpose="local health check", safety_confirmed=True, method="GET",
            scheme="http", host="localhost", port=server.server_port, path="/health",
            parameters=(), execution_view="worker", credential_ref=None,
        )
        monkeypatch.setattr(tcp_tls, "_denied_address", lambda address: False)
        result = request(spec, resolver=lambda host, port, deadline: [
            (2, 1, 6, "", ("127.0.0.1", port)),
        ])
        assert result.status_code == 200
        assert result.body_bytes == 28
        assert result.body_complete is True
        assert result.headers == {"content-type": "text/plain", "content-length": "28"}
        assert "product-agnostic-secret-body" not in repr(result)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_redirect_is_reported_without_following_the_location(monkeypatch: MonkeyPatch) -> None:
    requests: list[str] = []

    class RedirectHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requests.append(self.path)
            self.send_response(302)
            self.send_header("Location", "http://redirect-target.invalid/private")
            self.send_header("Set-Cookie", "private-cookie-canary")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), RedirectHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        spec = HttpHealthSpec.create(
            purpose="local redirect test", safety_confirmed=True, method="GET",
            scheme="http", host="localhost", port=server.server_port, path="/ready",
            parameters=(), execution_view="worker", credential_ref=None,
        )
        monkeypatch.setattr(tcp_tls, "_denied_address", lambda address: False)
        result = request(spec, resolver=lambda host, port, deadline: [(2, 1, 6, "", ("127.0.0.1", port))])
        assert result.status_code == 302
        assert result.redirected is True
        assert result.headers == {}
        assert requests == ["/ready"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_declared_oversized_body_is_rejected_without_reading_it(monkeypatch: MonkeyPatch) -> None:
    requests: list[str] = []

    class OversizedHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requests.append(self.path)
            self.send_response(200)
            self.send_header("Content-Length", str(http_health_transport.MAX_BODY_BYTES + 1))
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), OversizedHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        spec = HttpHealthSpec.create(
            purpose="local body limit test", safety_confirmed=True, method="GET",
            scheme="http", host="localhost", port=server.server_port, path="/ready",
            parameters=(), execution_view="worker", credential_ref=None,
        )
        monkeypatch.setattr(tcp_tls, "_denied_address", lambda address: False)
        with pytest.raises(HttpHealthFailure, match="response_body_limit"):
            request(spec, resolver=lambda host, port, deadline: [(2, 1, 6, "", ("127.0.0.1", port))])
        assert requests == ["/ready"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def _read_from_socketpair(payload: bytes) -> tuple[int, dict[str, str], int]:
    client, peer = socket.socketpair()
    try:
        peer.sendall(payload)
        return http_health_transport._read_headers(client, time.monotonic() + 1)
    finally:
        client.close()
        peer.close()


@pytest.mark.parametrize("version", [b"HTTP/1.2", b"HTTP/2.0", b"HTTP/1.x"])
def test_rejects_unsupported_http_versions(version: bytes) -> None:
    with pytest.raises(Exception, match="invalid_response_headers"):
        _read_from_socketpair(version + b" 200 OK\r\n\r\n")


@pytest.mark.parametrize("headers", [
    b"Transfer-Encoding: gzip, chunked\r\n",
    b"Transfer-Encoding: chunked, chunked\r\n",
    b"Content-Length: 0, 0\r\n",
    b"Content-Length: 0\r\nContent-Length: 0\r\n",
    b"Bad Name: value\r\n",
    b"X-Test: safe\x01value\r\n",
])
def test_rejects_ambiguous_or_invalid_response_headers(headers: bytes) -> None:
    with pytest.raises(Exception, match="invalid_response_headers"):
        _read_from_socketpair(b"HTTP/1.1 200 OK\r\n" + headers + b"\r\n")


def test_chunked_body_rejects_non_hex_size_and_framing_trailer() -> None:
    for payload in (b"+1\r\nx\r\n0\r\n\r\n", b"0\r\nContent-Length: 0\r\n\r\n"):
        client, peer = socket.socketpair()
        try:
            peer.sendall(payload)
            with pytest.raises(Exception):
                http_health_transport._drain_chunked(client, time.monotonic() + 1)
        finally:
            client.close()
            peer.close()


def test_interim_response_headers_share_aggregate_cap(monkeypatch: MonkeyPatch) -> None:
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]

    def serve() -> None:
        conn, _ = listener.accept()
        with conn:
            request_bytes = bytearray()
            while b"\r\n\r\n" not in request_bytes:
                request_bytes.extend(conn.recv(1024))
            response = b"HTTP/1.1 100 Continue\r\nX-Pad: " + b"a" * 8500 + b"\r\n\r\n"
            response += b"HTTP/1.1 103 Early Hints\r\nX-Pad: " + b"b" * 8500 + b"\r\n\r\n"
            conn.sendall(response)
        listener.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        spec = HttpHealthSpec.create(
            purpose="local health check", safety_confirmed=True, method="GET",
            scheme="http", host="localhost", port=port, path="/health",
            parameters=(), execution_view="worker", credential_ref=None,
        )
        monkeypatch.setattr(tcp_tls, "_denied_address", lambda address: False)
        with pytest.raises(Exception, match="response_header_limit"):
            request(spec, resolver=lambda host, resolved_port, deadline: [(2, 1, 6, "", ("127.0.0.1", resolved_port))])
    finally:
        listener.close()
        thread.join(timeout=5)
        assert not thread.is_alive()
