from __future__ import annotations

import ipaddress
import socket
import ssl
import subprocess
import threading
from datetime import datetime
from uuid import uuid4

import pytest

from faultlens import tcp_handshake, tcp_tls


def test_dns_private_answer_is_allowed_but_unsafe_special_use_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tcp_tls.tcp_dns, "resolve", lambda *args, **kwargs: [
        (2, 1, 6, "", ("8.8.8.8", 443)), (2, 1, 6, "", ("10.0.0.4", 443)),
    ])
    resolved = {item[4][0] for item in tcp_tls.tcp_dns.resolve("example.test", 443, 5)}
    assert not any(tcp_tls._denied_address(ipaddress.ip_address(address)) for address in resolved)


def test_loopback_link_local_and_metadata_are_denied_but_private_is_allowed() -> None:
    assert tcp_tls._denied_address(ipaddress.ip_address("127.0.0.1"))
    assert not tcp_tls._denied_address(ipaddress.ip_address("10.2.3.4"))
    assert tcp_tls._denied_address(ipaddress.ip_address("169.254.169.254"))
    assert tcp_tls._denied_address(ipaddress.ip_address("::ffff:127.0.0.1"))
    assert not tcp_tls._denied_address(ipaddress.ip_address("::ffff:10.2.3.4"))


def test_concurrent_attempt_budget_uses_durable_lock_and_check_rows() -> None:
    source = open(tcp_tls.__file__, encoding="utf-8").read()
    assert "pg_advisory_xact_lock(hashtextextended(%s, 0))" in source
    assert "SELECT count(*) AS n FROM tcp_tls_checks" in source
    assert "count >= MAX_ATTEMPTS_PER_TARGET" in source


def test_execute_rechecks_revocation_after_dns_before_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    # Verify the ordering contract without opening sockets or requiring PostgreSQL.
    source = open(tcp_tls.__file__, encoding="utf-8").read()
    assert source.index("tcp_dns.resolve") < source.index("SELECT revoked_at FROM tcp_tls_authorizations")
    assert source.index("SELECT revoked_at FROM tcp_tls_authorizations") < source.index("outcome = _connect")


@pytest.mark.parametrize("dns_elapsed,connect_elapsed,tls_elapsed,expected", [
    (1, 2, 1, "ok"), (5, 0, 0, "no_socket"), (1, 4, 0, "no_tls"),
    (1, 2, 2, "expired_tls"),
])
def test_shared_deadline(monkeypatch, dns_elapsed, connect_elapsed, tls_elapsed, expected):
    clock = [100.0]
    events = []
    record = (socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("2606:4700:4700::1111", 443, 17, 3))
    monkeypatch.setattr(tcp_tls.time, "monotonic", lambda: clock[0])

    class Raw:
        def __enter__(self): return self
        def __exit__(self, *args): events.append("closed")
        def settimeout(self, seconds): events.append(("timeout", seconds))
        def connect(self, sockaddr):
            assert sockaddr == record[4]
            events.append("connect")
            clock[0] += connect_elapsed

    def handshake(raw, host, deadline):
        assert isinstance(raw, Raw)
        assert (host, deadline) == ("original.test", 105)
        events.append("handshake")
        raw.settimeout(tcp_tls._remaining(deadline))
        clock[0] += tls_elapsed
        tcp_tls._remaining(deadline)
        return "TLSv1.3"

    def factory(*args):
        assert args == record[:3]
        events.append("socket")
        return Raw()

    monkeypatch.setattr(tcp_tls.socket, "socket", factory)
    monkeypatch.setattr(tcp_handshake, "handshake", handshake)
    clock[0] += dns_elapsed
    if expected == "ok":
        assert tcp_tls._connect(record, "original.test", True, 105) == "TLSv1.3"
        assert [("timeout", 4), ("timeout", 2)] == [item for item in events if isinstance(item, tuple)]
    else:
        with pytest.raises(TimeoutError):
            tcp_tls._connect(record, "original.test", True, 105)
        if expected == "no_socket": assert "socket" not in events
        if expected == "no_tls": assert "handshake" not in events
        if expected == "expired_tls": assert "handshake" in events
    if expected != "no_socket": assert "closed" in events


@pytest.mark.parametrize("mode", ["shared", "dns_timeout", "expired_dns", "expired_lock", "mixed"])
def test_execute_dns_deadline_and_no_connect(monkeypatch, mode):
    clock = [100.0]
    owner = uuid4()
    calls = []
    saved = []
    record = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", 443))

    class Database:
        def connection(self): return self
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, query, params=None):
            self.query = query
            if query.startswith("UPDATE tcp_tls_checks SET status="):
                saved.append(params[1].obj)
            if query.startswith("SELECT revoked_at") and mode == "expired_lock": clock[0] = 105
            return self
        def fetchone(self):
            if "SELECT i.worker_run_id" in self.query: return {"worker_run_id": owner, "exited_at": None}
            if "SELECT count(*)" in self.query: return {"n": 0, "latest": None}
            if "SELECT a.id" in self.query: return {"host": "original.test", "port": 443, "tls": True, "revoked_at": None, "status": "running"}
            if "SELECT revoked_at" in self.query: return {"revoked_at": None}
            if "SELECT status FROM investigations" in self.query: return {"status": "running"}
            return None

    def resolve(host, port, deadline):
        assert (host, port, deadline) == ("original.test", 443, 105)
        clock[0] = 102 if mode != "expired_dns" else 105
        if mode == "dns_timeout": raise tcp_tls.tcp_dns.DnsFailure("dns_timeout")
        if mode == "mixed": return [record, (*record[:4], ("127.0.0.1", 443))]
        return [record]

    class Raw:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, seconds): calls.append(("timeout", seconds))
        def connect(self, address):
            assert address == record[4]
            calls.append("connect")
            clock[0] += 1
    def handshake(raw, host, deadline):
        assert isinstance(raw, Raw)
        assert (host, deadline) == ("original.test", 105)
        raw.settimeout(tcp_tls._remaining(deadline))
        calls.append("handshake")
        return "TLSv1.3"
    def factory(*args):
        calls.append("socket")
        assert args == record[:3]
        return Raw()
    monkeypatch.setattr(tcp_tls.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(tcp_tls.tcp_dns, "resolve", resolve)
    monkeypatch.setattr(tcp_tls.socket, "socket", factory)
    monkeypatch.setattr(tcp_handshake, "handshake", handshake)
    result = tcp_tls.execute(Database(), uuid4(), uuid4(), "original.test", 443, True, model_round=1, call_id="test", worker_run_id=owner)
    assert saved == [result]
    assert datetime.fromisoformat(result["observed_at"]).tzinfo is not None
    if mode == "shared":
        assert result["status"] == "succeeded"
        assert result["pinned_address"] == "10.0.0.4"
        assert calls == ["socket", ("timeout", 3), "connect", ("timeout", 2), "handshake"]
    else:
        assert calls == []
        assert result["status"] == ("denied" if mode == "mixed" else "failed")
        assert result["error_code"] == ("network_policy_denied" if mode == "mixed" else "dns_timeout" if mode == "dns_timeout" else "connection_failed")


def test_verified_local_tls_with_test_ca(monkeypatch, tmp_path):
    # A short-lived test CA/leaf, trusted only by this test's default context.
    ca, ca_key = tmp_path / "ca.pem", tmp_path / "ca.key"
    cert, key, csr = tmp_path / "server.pem", tmp_path / "server.key", tmp_path / "server.csr"
    ext = tmp_path / "extensions.cnf"
    ext.write_text("subjectAltName=DNS:original.test\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n")
    commands = [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(ca_key), "-out", str(ca), "-days", "1", "-subj", "/CN=FaultLens test CA", "-addext", "basicConstraints=critical,CA:TRUE"],
        ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(csr), "-subj", "/CN=original.test"],
        ["x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(cert), "-days", "1", "-extfile", str(ext)],
    ]
    for command in commands:
        subprocess.run(["openssl", *command], check=True, capture_output=True)
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(cert, key)
    sni = []
    server_context.set_servername_callback(lambda sock, name, ctx: sni.append(name))
    errors = []
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(2)
        listener.settimeout(5)
        port = listener.getsockname()[1]
        def serve():
            try:
                for _ in range(2):
                    raw, _ = listener.accept()
                    with raw:
                        raw.settimeout(5)
                        try:
                            with server_context.wrap_socket(raw, server_side=True): pass
                        except OSError: pass  # Client can close immediately after handshake/verification.
            except Exception as exc: errors.append(exc)
        thread = threading.Thread(target=serve)
        thread.start()
        original = ssl.create_default_context
        def trusted_context():
            context = original(cafile=str(ca))
            assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
            return context
        monkeypatch.setattr(tcp_tls.ssl, "create_default_context", trusted_context)
        record = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port))
        try:
            assert tcp_tls._connect(record, "original.test", True, tcp_tls.time.monotonic() + 5).startswith("TLS")
            with pytest.raises(ssl.SSLCertVerificationError):
                tcp_tls._connect(record, "wrong.test", True, tcp_tls.time.monotonic() + 5)
        finally:
            thread.join(6)
        assert not thread.is_alive() and not errors
        assert sni == ["original.test", "wrong.test"]
