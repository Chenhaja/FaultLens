"""Boundary tests for the public, caller-owned-socket handshake adapter."""
from __future__ import annotations

import shutil
import socket
import ssl
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from faultlens import tcp_handshake as tls


class Wire:
    def __init__(self, data: bytes = b"", *, fragment: int = 16384, partial: int = 16384) -> None:
        self.data = data
        self.fragment = fragment
        self.partial = partial
        self.received = 0
        self.requests: list[int] = []
        self.sent = bytearray()
        self.timeouts: list[float] = []
        self.closed = False
        self.recv_error: Exception | None = None
        self.send_error: Exception | None = None
        self.on_recv = lambda: None
        self.on_send = lambda: None

    def settimeout(self, timeout: float) -> None:
        self.timeouts.append(timeout)

    def recv(self, size: int) -> bytes:
        self.requests.append(size)
        self.on_recv()
        if self.recv_error:
            raise self.recv_error
        data, self.data = self.data[:min(size, self.fragment)], self.data[min(size, self.fragment):]
        self.received += len(data)
        return data

    def send(self, data: bytes | memoryview) -> int:
        self.on_send()
        if self.send_error:
            raise self.send_error
        count = min(self.partial, len(data))
        self.sent.extend(data[:count])
        return count

    def close(self) -> None:
        self.closed = True


class Engine:
    def __init__(self, incoming: ssl.MemoryBIO, outgoing: ssl.MemoryBIO, actions: list[Any]) -> None:
        self.incoming = incoming
        self.outgoing = outgoing
        self.actions = iter(actions)
        self.calls = 0
        self.on_crypto = lambda: None
        self.on_version = lambda: None

    def do_handshake(self) -> None:
        self.calls += 1
        self.on_crypto()
        action = next(self.actions)
        if callable(action):
            action = action(self)
        if isinstance(action, BaseException):
            raise action

    def version(self) -> str:
        self.on_version()
        return "TLSv1.3"


def install(monkeypatch: pytest.MonkeyPatch, actions: list[Any]) -> dict[str, Any]:
    state: dict[str, Any] = {}

    class Context:
        def wrap_bio(self, incoming: ssl.MemoryBIO, outgoing: ssl.MemoryBIO, *, server_side: bool, server_hostname: str) -> Engine:
            assert server_side is False
            state["hostname"] = server_hostname
            state["engine"] = Engine(incoming, outgoing, actions)
            return state["engine"]

    monkeypatch.setattr(tls.ssl, "create_default_context", lambda: Context())
    return state


def flight(data: bytes, outcome: Any) -> Any:
    def action(engine: Engine) -> Any:
        engine.incoming.read()
        engine.outgoing.write(data)
        return outcome
    return action


def want_read(engine: Engine) -> Exception:
    engine.incoming.read()
    return ssl.SSLWantReadError()


def test_fragmented_input_partial_output_final_flush_and_original_sni(monkeypatch: pytest.MonkeyPatch) -> None:
    state = install(monkeypatch, [flight(b"hello", ssl.SSLWantReadError()), want_read, flight(b"finish", None)])
    wire = Wire(b"abcd", fragment=2, partial=2)
    assert tls.handshake(wire, "Original.Example", time.monotonic() + 5) == "TLSv1.3"
    assert wire.sent == b"hellofinish"
    assert wire.received == 4
    assert state["hostname"] == "Original.Example"
    assert not wire.closed
    assert all(0 < value <= 5 for value in wire.timeouts)


def test_fixed_budgets() -> None:
    assert tls.MAX_INPUT_BYTES == 256 * 1024
    assert tls.MAX_OUTPUT_BYTES == 64 * 1024
    assert tls.CHUNK_BYTES == 16 * 1024


@pytest.mark.parametrize("success", [True, False])
def test_input_cap_no_sentinel_overread(monkeypatch: pytest.MonkeyPatch, success: bool) -> None:
    cap = tls.MAX_INPUT_BYTES
    install(monkeypatch, [want_read] * (cap // tls.CHUNK_BYTES) + ([None] if success else [want_read]))
    wire = Wire(b"a" * cap + b"UNREAD")
    if success:
        assert tls.handshake(wire, "example.test", time.monotonic() + 5) == "TLSv1.3"
    else:
        with pytest.raises(tls.HandshakeFailure, match="^tls_read_limit_exceeded$") as error:
            tls.handshake(wire, "example.test", time.monotonic() + 5)
        assert error.value.code == "tls_read_limit_exceeded"
    assert wire.received == cap
    assert wire.data == b"UNREAD"
    assert len(wire.requests) == cap // tls.CHUNK_BYTES
    assert max(wire.requests) == tls.CHUNK_BYTES
    assert not wire.closed


def test_last_recv_requests_only_remaining_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, [want_read] * 100)
    wire = Wire(b"x" * (tls.MAX_INPUT_BYTES + 1), fragment=10000)
    with pytest.raises(tls.HandshakeFailure, match="tls_read_limit_exceeded"):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert wire.requests[-1] == tls.MAX_INPUT_BYTES % 10000
    assert wire.received == tls.MAX_INPUT_BYTES
    assert wire.data == b"x"


@pytest.mark.parametrize("extra", [0, 1])
def test_output_exact_cap_or_overflow(monkeypatch: pytest.MonkeyPatch, extra: int) -> None:
    install(monkeypatch, [flight(b"x" * (tls.MAX_OUTPUT_BYTES + extra), None)])
    wire = Wire(partial=997)
    if extra:
        with pytest.raises(tls.HandshakeFailure, match="^tls_output_limit_exceeded$"):
            tls.handshake(wire, "example.test", time.monotonic() + 5)
    else:
        assert tls.handshake(wire, "example.test", time.monotonic() + 5) == "TLSv1.3"
        assert len(wire.sent) == tls.MAX_OUTPUT_BYTES
    assert len(wire.sent) <= tls.MAX_OUTPUT_BYTES
    assert not wire.closed


def test_cumulative_output_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, [flight(b"x" * tls.MAX_OUTPUT_BYTES, ssl.SSLWantReadError()), flight(b"y", None)])
    wire = Wire(b"a")
    with pytest.raises(tls.HandshakeFailure, match="tls_output_limit_exceeded"):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert len(wire.sent) == tls.MAX_OUTPUT_BYTES


@pytest.mark.parametrize("with_output", [False, True])
def test_want_write_requires_progress(monkeypatch: pytest.MonkeyPatch, with_output: bool) -> None:
    state = install(monkeypatch, [flight(b"hello" if with_output else b"", ssl.SSLWantWriteError()), ssl.SSLWantWriteError()])
    wire = Wire()
    with pytest.raises(tls.HandshakeFailure, match="^tls_no_progress$"):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert state["engine"].calls == (2 if with_output else 1)
    assert wire.requests == []


def test_zero_send_is_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, [flight(b"hello", None)])
    wire = Wire(partial=0)
    with pytest.raises(tls.HandshakeFailure, match="tls_no_progress"):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert not wire.closed


@pytest.mark.parametrize("terminal", [ssl.SSLEOFError(), ssl.SSLWantReadError()])
def test_eof_fed_once_never_repeated_recv(monkeypatch: pytest.MonkeyPatch, terminal: Exception) -> None:
    def after_eof(engine: Engine) -> Exception:
        assert engine.incoming.eof
        return terminal
    install(monkeypatch, [ssl.SSLWantReadError(), after_eof])
    wire = Wire()
    with pytest.raises((ssl.SSLEOFError, tls.HandshakeFailure)):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert len(wire.requests) == 1
    assert not wire.closed


@pytest.mark.parametrize("error", [ssl.SSLCertVerificationError("wrong host"), ssl.SSLError("bad TLS")])
def test_crypto_errors_propagate_without_authorization_classification(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    install(monkeypatch, [error])
    wire = Wire()
    with pytest.raises(type(error)):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert not wire.closed


@pytest.mark.parametrize("stage", ["expired", "context", "wrap", "crypto", "recv", "send", "version"])
def test_shared_deadline_before_and_after_stages(monkeypatch: pytest.MonkeyPatch, stage: str) -> None:
    now = [1.0]
    monkeypatch.setattr(tls.time, "monotonic", lambda: now[0])
    state = install(monkeypatch, [flight(b"hello", ssl.SSLWantReadError()), None])
    expire = lambda: now.__setitem__(0, 10.0)
    factory = tls.ssl.create_default_context

    def context() -> Any:
        ctx = factory()
        if stage == "context":
            expire()
        wrap = ctx.wrap_bio
        def wrap_bio(*args: Any, **kwargs: Any) -> Any:
            engine = wrap(*args, **kwargs)
            if stage == "wrap":
                expire()
            if stage == "crypto":
                engine.on_crypto = expire
            if stage == "version":
                engine.on_version = expire
            return engine
        ctx.wrap_bio = wrap_bio
        return ctx

    monkeypatch.setattr(tls.ssl, "create_default_context", context)
    wire = Wire(b"data", partial=1)
    if stage == "recv":
        wire.on_recv = expire
    if stage == "send":
        wire.on_send = expire
    if stage == "expired":
        expire()
    with pytest.raises(TimeoutError):
        tls.handshake(wire, "example.test", 5.0)
    if stage in ("expired", "context", "wrap", "crypto"):
        assert not wire.sent and not wire.requests
    if stage == "send":
        assert len(wire.sent) == 1  # no second partial send after expiration
    assert not wire.closed


@pytest.mark.parametrize("stage", ["recv", "send"])
def test_socket_timeouts_propagate(monkeypatch: pytest.MonkeyPatch, stage: str) -> None:
    install(monkeypatch, [flight(b"hello", ssl.SSLWantReadError())])
    wire = Wire()
    setattr(wire, stage + "_error", TimeoutError("socket timeout"))
    with pytest.raises(TimeoutError):
        tls.handshake(wire, "example.test", time.monotonic() + 5)
    assert not wire.closed


def test_timeout_values_shrink_across_partial_sends(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1.0]
    monkeypatch.setattr(tls.time, "monotonic", lambda: now[0])
    install(monkeypatch, [flight(b"abcd", None)])
    wire = Wire(partial=1)
    wire.on_send = lambda: now.__setitem__(0, now[0] + 0.5)
    assert tls.handshake(wire, "example.test", 5) == "TLSv1.3"
    assert wire.timeouts == [4, 3.5, 3, 2.5]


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


@pytest.mark.parametrize("host,trusted", [("service.test", True), ("wrong.test", True), ("service.test", False)])
def test_real_local_tls_verification(monkeypatch: pytest.MonkeyPatch, local_certificates: tuple[Path, Path, Path], host: str, trusted: bool) -> None:
    ca, cert, key = local_certificates
    original_factory = ssl.create_default_context
    contexts: list[ssl.SSLContext] = []
    def factory() -> ssl.SSLContext:
        ctx = original_factory()
        if trusted:
            ctx.load_verify_locations(cafile=str(ca))
        contexts.append(ctx)
        return ctx
    monkeypatch.setattr(tls.ssl, "create_default_context", factory)
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.load_cert_chain(str(cert), str(key))
    names: list[str | None] = []
    server_ctx.set_servername_callback(lambda conn, name, ctx: names.append(name))
    failures: list[BaseException] = []
    server_handshake_done = threading.Event()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(5)
        def serve() -> None:
            try:
                raw, _ = listener.accept()
                with raw:
                    raw.settimeout(5)
                    with server_ctx.wrap_socket(raw, server_side=True):
                        server_handshake_done.set()
            except ssl.SSLError:
                if host == "service.test" and trusted:
                    failures.append(AssertionError("unexpected server handshake failure"))
            except BaseException as exc:
                failures.append(exc)
        thread = threading.Thread(target=serve)
        thread.start()
        try:
            with socket.socket() as raw:
                raw.settimeout(5)
                raw.connect(listener.getsockname())  # numeric loopback, no DNS
                if host == "service.test" and trusted:
                    assert tls.handshake(raw, host, time.monotonic() + 5) in ("TLSv1.2", "TLSv1.3")
                    # Keep the caller-owned socket alive until the server has
                    # consumed the final flight; Windows otherwise may reset it.
                    assert server_handshake_done.wait(timeout=5)
                else:
                    with pytest.raises(ssl.SSLCertVerificationError):
                        tls.handshake(raw, host, time.monotonic() + 5)
                assert raw.fileno() != -1
        finally:
            thread.join(timeout=6)
        assert not thread.is_alive()
    assert not failures
    assert names == [host]
    assert contexts[0].check_hostname
    assert contexts[0].verify_mode == ssl.CERT_REQUIRED
