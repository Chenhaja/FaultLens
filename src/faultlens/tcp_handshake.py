"""One verified TLS handshake over a caller-owned, already connected socket.

Budgets count ciphertext received from / sent to the network adapter, not
plaintext, tokens, kernel buffering, or OpenSSL/internal allocations. Checks
around synchronous crypto and I/O enforce a shared operational deadline, not a
hard CPU-time or wall-clock limit: a single native operation can overrun it.
No DNS, connect, retry, application data, unwrap, or socket close is performed.
"""
from __future__ import annotations

import ssl
import time
from typing import Callable, Protocol

MAX_INPUT_BYTES = 256 * 1024
MAX_OUTPUT_BYTES = 64 * 1024
CHUNK_BYTES = 16 * 1024


class RawSocket(Protocol):
    """Blocking network boundary; caller retains ownership, including cleanup."""

    def settimeout(self, value: float) -> None: ...
    def recv(self, size: int) -> bytes: ...
    def send(self, data: bytes | memoryview) -> int: ...


class HandshakeFailure(ValueError):
    """Fixed operational failure code; never an authorization denial.

    Callers should map this exception to a failed network check, not to their
    authorization-policy exception. SSL/certificate, timeout and socket errors
    propagate separately. Exception text contains no peer-provided diagnostics.
    """

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("TLS handshake deadline expired")
    return remaining


class TLSStream:
    """Bounded TLS application stream over a caller-owned raw socket."""

    def __init__(self, raw_socket: RawSocket, host: str, deadline: float) -> None:
        self.raw_socket = raw_socket
        self.deadline = deadline
        self.incoming = ssl.MemoryBIO()
        self.outgoing = ssl.MemoryBIO()
        self.engine = ssl.create_default_context().wrap_bio(
            self.incoming, self.outgoing, server_side=False, server_hostname=host
        )
        self.received = 0
        self.sent = 0
        self.eof = False
        self._drive(self.engine.do_handshake)

    def _flush(self) -> int:
        before = self.sent
        while self.outgoing.pending:
            if self.outgoing.pending > MAX_OUTPUT_BYTES - self.sent:
                raise HandshakeFailure("tls_output_limit_exceeded")
            block = self.outgoing.read(min(CHUNK_BYTES, MAX_OUTPUT_BYTES - self.sent))
            view = memoryview(block)
            offset = 0
            while offset < len(view):
                self.raw_socket.settimeout(_remaining(self.deadline))
                count = self.raw_socket.send(view[offset:])
                if count <= 0 or count > len(view) - offset:
                    raise HandshakeFailure("tls_no_progress")
                offset += count
                self.sent += count
        return self.sent - before

    def _read_ciphertext(self) -> None:
        remaining = MAX_INPUT_BYTES - self.received
        if remaining <= 0:
            raise HandshakeFailure("tls_read_limit_exceeded")
        self.raw_socket.settimeout(_remaining(self.deadline))
        block = self.raw_socket.recv(min(CHUNK_BYTES, remaining))
        if not block:
            self.eof = True
            self.incoming.write_eof()
        else:
            self.received += len(block)
            self.incoming.write(block)

    def _drive(self, operation: Callable[[], object]) -> object:
        while True:
            _remaining(self.deadline)
            try:
                value = operation()
            except ssl.SSLWantReadError:
                self._flush()
                self._read_ciphertext()
                if self.eof:
                    raise HandshakeFailure("tls_unexpected_eof")
                continue
            except ssl.SSLWantWriteError:
                if not self._flush():
                    raise HandshakeFailure("tls_no_progress")
                continue
            self._flush()
            _remaining(self.deadline)
            return value

    def sendall(self, data: bytes) -> None:
        offset = 0
        while offset < len(data):
            try:
                count = self._drive(lambda: self.engine.write(data[offset:offset + CHUNK_BYTES]))
            except ssl.SSLWantReadError:
                continue
            if not isinstance(count, int) or count <= 0:
                raise HandshakeFailure("tls_no_progress")
            offset += count

    def recv(self, size: int) -> bytes:
        while True:
            try:
                result = self._drive(lambda: self.engine.read(size))
                return result if isinstance(result, bytes) else b""
            except ssl.SSLWantReadError:
                if self.eof:
                    return b""


def handshake(raw_socket: RawSocket, host: str, absolute_monotonic_deadline: float) -> str:
    """Return negotiated TLS version using default trust and original-host SNI.

    The deadline must be the caller's existing absolute monotonic deadline (no
    fresh per-stage budget). Mutates socket timeouts, never owns/closes the socket.
    Exact ciphertext caps are allowed if TLS completes; a further WantRead at
    the input cap fails without a sentinel read. Final-flight bytes are flushed
    before returning success. Only handshake traffic is sent.
    """
    deadline = absolute_monotonic_deadline
    _remaining(deadline)
    context = ssl.create_default_context()
    _remaining(deadline)
    incoming = ssl.MemoryBIO()
    outgoing = ssl.MemoryBIO()
    _remaining(deadline)
    secured = context.wrap_bio(incoming, outgoing, server_side=False, server_hostname=host)
    _remaining(deadline)
    received = 0
    sent = 0
    eof = False

    def flush() -> int:
        nonlocal sent
        before = sent
        _remaining(deadline)
        while outgoing.pending:
            # Inspect pending before extracting: no extra-byte sentinel, and no
            # unbounded adapter-side allocation to discover a limit violation.
            if outgoing.pending > MAX_OUTPUT_BYTES - sent:
                raise HandshakeFailure("tls_output_limit_exceeded")
            _remaining(deadline)
            block = outgoing.read(min(CHUNK_BYTES, MAX_OUTPUT_BYTES - sent))
            _remaining(deadline)
            if not block:
                raise HandshakeFailure("tls_no_progress")
            view = memoryview(block)
            offset = 0
            while offset < len(view):
                raw_socket.settimeout(_remaining(deadline))
                _remaining(deadline)
                try:
                    count = raw_socket.send(view[offset:])
                finally:
                    _remaining(deadline)
                if count <= 0 or count > len(view) - offset:
                    raise HandshakeFailure("tls_no_progress")
                offset += count
                sent += count
        _remaining(deadline)
        return sent - before

    while True:
        _remaining(deadline)
        need_read = False
        need_write = False
        try:
            secured.do_handshake()
        except ssl.SSLWantReadError:
            need_read = True
        except ssl.SSLWantWriteError:
            need_write = True
        finally:
            _remaining(deadline)
        progress = flush()
        if not need_read and not need_write:
            _remaining(deadline)
            version = secured.version() or "unknown"
            _remaining(deadline)
            return version
        if need_write:
            if not progress:
                raise HandshakeFailure("tls_no_progress")
            continue
        if eof:
            raise HandshakeFailure("tls_unexpected_eof")
        remaining_input = MAX_INPUT_BYTES - received
        if remaining_input <= 0:
            raise HandshakeFailure("tls_read_limit_exceeded")
        raw_socket.settimeout(_remaining(deadline))
        _remaining(deadline)
        try:
            block = raw_socket.recv(min(CHUNK_BYTES, remaining_input))
        finally:
            _remaining(deadline)
        if not block:
            eof = True
            _remaining(deadline)
            incoming.write_eof()
            _remaining(deadline)
        else:
            received += len(block)
            _remaining(deadline)
            incoming.write(block)
            _remaining(deadline)
