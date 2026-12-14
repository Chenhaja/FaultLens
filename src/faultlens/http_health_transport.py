"""Bounded one-shot HTTP health transport; response bodies are never retained."""
from __future__ import annotations

import ipaddress
import socket
import time
from dataclasses import dataclass
from typing import Callable

from faultlens import tcp_dns, tcp_handshake, tcp_tls
from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec

HTTP_TIMEOUT_SECONDS = 5.0
MAX_HEADER_BYTES = 16 * 1024
MAX_BODY_BYTES = 64 * 1024
_ALLOWED_HEADERS = frozenset(("content-type", "content-length"))


@dataclass(frozen=True, slots=True)
class HttpHealthResult:
    status_code: int
    elapsed_ms: int
    body_bytes: int
    body_complete: bool
    headers: dict[str, str]
    redirected: bool


def request(
    spec: HttpHealthSpec,
    *,
    resolver: Callable[..., list[tcp_dns.AddressRecord]] = tcp_dns.resolve,
    send_gate: Callable[[Callable[[], None]], None] | None = None,
    authorization: str | None = None,
) -> HttpHealthResult:
    if spec.credential_ref is not None and authorization is None:
        raise HttpHealthFailure("credential_reference_unavailable")
    if (spec.credential_ref is None and authorization is not None) or (
        authorization is not None and (
            spec.scheme != "https" or len(authorization) > 8192
            or not authorization.isascii() or any(char in authorization for char in "\r\n")
        )
    ):
        raise HttpHealthFailure("credential_header_rejected")
    deadline = time.monotonic() + HTTP_TIMEOUT_SECONDS
    started = time.monotonic()
    addresses = resolver(spec.host, spec.port, deadline)
    if not addresses:
        raise tcp_dns.DnsFailure("dns_failed")
    if any(tcp_tls._denied_address(ipaddress.ip_address(item[4][0])) for item in addresses):
        raise HttpHealthFailure("network_policy_denied")
    family, kind, proto, _, sockaddr = addresses[0]
    host_header = spec.host if spec.port in (80, 443) else f"{spec.host}:{spec.port}"
    authorization_header = f"Authorization: {authorization}\r\n" if authorization is not None else ""
    payload = (f"{spec.method} {spec.request_target} HTTP/1.1\r\nHost: {host_header}\r\n"
               f"{authorization_header}Connection: close\r\nAccept-Encoding: identity\r\n\r\n").encode("ascii")
    with socket.socket(family, kind, proto) as raw:
        stream: socket.socket | tcp_handshake.TLSStream = raw

        def connect_and_send() -> None:
            nonlocal stream
            raw.settimeout(_remaining(deadline))
            raw.connect(sockaddr)
            _remaining(deadline)
            if spec.scheme == "https":
                stream = tcp_handshake.TLSStream(raw, spec.host, deadline)
            _send_all(stream, payload, deadline)

        if send_gate is None:
            connect_and_send()
        else:
            send_gate(connect_and_send)
        header_bytes = 0
        while True:
            status, headers, used = _read_headers(stream, deadline)
            header_bytes += used
            if header_bytes > MAX_HEADER_BYTES:
                raise HttpHealthFailure("response_header_limit")
            if 100 <= status < 200 and status != 101:
                continue
            break
        content_length = headers.get("content-length")
        transfer_encoding = headers.get("transfer-encoding")
        if transfer_encoding is not None and transfer_encoding.strip().lower() != "chunked":
            raise HttpHealthFailure("invalid_response_framing")
        chunked = transfer_encoding is not None
        if content_length is not None and ("," in content_length or not content_length.isascii() or not content_length.isdecimal()):
            raise HttpHealthFailure("invalid_response_framing")
        if content_length is not None and chunked:
            raise HttpHealthFailure("invalid_response_framing")
        if status == 204 and (chunked or content_length is not None):
            raise HttpHealthFailure("invalid_response_framing")
        if spec.method == "HEAD" or status in (204, 304):
            size, complete = 0, True
        elif chunked:
            size, complete = _drain_chunked(stream, deadline)
        elif content_length is not None:
            if not content_length.isdecimal():
                raise HttpHealthFailure("invalid_response_framing")
            expected = int(content_length)
            if expected > MAX_BODY_BYTES:
                raise HttpHealthFailure("response_body_limit")
            size = _drain_exact(stream, expected, deadline)
            complete = size == expected
            if not complete:
                raise HttpHealthFailure("incomplete_response_body")
        else:
            size, complete = _drain_until_eof(stream, deadline)
        return HttpHealthResult(status, int((time.monotonic() - started) * 1000), size,
                                complete, {k: v for k, v in headers.items() if k in _ALLOWED_HEADERS},
                                300 <= status < 400)


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP deadline expired")
    return remaining


def _recv(stream: socket.socket | tcp_handshake.TLSStream, size: int, deadline: float) -> bytes:
    if isinstance(stream, socket.socket):
        stream.settimeout(_remaining(deadline))
    return stream.recv(size)


def _send_all(stream: socket.socket | tcp_handshake.TLSStream, data: bytes, deadline: float) -> None:
    if isinstance(stream, socket.socket):
        stream.settimeout(_remaining(deadline))
    stream.sendall(data)


def _read_headers(stream: socket.socket | tcp_handshake.TLSStream, deadline: float) -> tuple[int, dict[str, str], int]:
    data = bytearray()
    while b"\r\n\r\n" not in data:
        block = _recv(stream, 1, deadline)
        if not block:
            raise HttpHealthFailure("incomplete_response_headers")
        data.extend(block)
        if len(data) > MAX_HEADER_BYTES:
            raise HttpHealthFailure("response_header_limit")
    raw, _extra = bytes(data).split(b"\r\n\r\n", 1)
    try:
        lines = raw.decode("iso-8859-1").split("\r\n")
        parts = lines[0].split(" ", 2)
        if len(parts) != 3 or parts[0] not in ("HTTP/1.0", "HTTP/1.1") or len(parts[1]) != 3 or not parts[1].isascii() or not parts[1].isdecimal():
            raise ValueError
        status = int(parts[1])
        if not 100 <= status <= 599:
            raise ValueError
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if not line or line[0] in " \t" or ":" not in line:
                raise ValueError
            name, value = line.split(":", 1)
            if any(c not in "!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz" for c in name):
                raise ValueError
            if any((ord(c) < 32 and c != "\t") or ord(c) == 127 for c in value):
                raise ValueError
            key = name.lower()
            if key in headers:
                raise ValueError
            headers[key] = value.strip(" \t")
        if "transfer-encoding" in headers and headers["transfer-encoding"].strip().lower() != "chunked":
            raise ValueError
        if "content-length" in headers:
            content_length = headers["content-length"]
            if "," in content_length or not content_length.isascii() or not content_length.isdecimal():
                raise ValueError
        return status, headers, len(data)
    except (ValueError, IndexError):
        raise HttpHealthFailure("invalid_response_headers") from None


def _drain_exact(stream: socket.socket | tcp_handshake.TLSStream, remaining: int, deadline: float) -> int:
    total = 0
    while remaining:
        block = _recv(stream, min(8192, remaining), deadline)
        if not block:
            break
        total += len(block)
        remaining -= len(block)
    return total


def _drain_until_eof(stream: socket.socket | tcp_handshake.TLSStream, deadline: float) -> tuple[int, bool]:
    total = 0
    while True:
        block = _recv(stream, min(8192, MAX_BODY_BYTES + 1 - total), deadline)
        if not block:
            return total, True
        total += len(block)
        if total > MAX_BODY_BYTES:
            raise HttpHealthFailure("response_body_limit")


def _readline(stream: socket.socket | tcp_handshake.TLSStream, deadline: float, cap: int = 128) -> bytes:
    line = bytearray()
    while len(line) <= cap:
        block = _recv(stream, 1, deadline)
        if not block:
            raise HttpHealthFailure("incomplete_chunked_body")
        line.extend(block)
        if line.endswith(b"\r\n"):
            return bytes(line[:-2])
    raise HttpHealthFailure("invalid_chunked_body")


def _drain_chunked(stream: socket.socket | tcp_handshake.TLSStream, deadline: float) -> tuple[int, bool]:
    total = 0
    while True:
        line = _readline(stream, deadline)
        token = line.split(b";", 1)[0]
        if not token or any(byte not in b"0123456789abcdefABCDEF" for byte in token):
            raise HttpHealthFailure("invalid_chunked_body")
        size = int(token, 16)
        if size < 0 or size > MAX_BODY_BYTES - total:
            raise HttpHealthFailure("response_body_limit")
        if size == 0:
            trailer_bytes = 0
            trailer_count = 0
            while True:
                trailer = _readline(stream, deadline, MAX_HEADER_BYTES)
                trailer_bytes += len(trailer) + 2
                if trailer_bytes > MAX_HEADER_BYTES:
                    raise HttpHealthFailure("response_header_limit")
                if not trailer:
                    return total, True
                trailer_count += 1
                if trailer_count > 100:
                    raise HttpHealthFailure("invalid_chunked_body")
                if b":" not in trailer:
                    raise HttpHealthFailure("invalid_chunked_body")
                name, value = trailer.split(b":", 1)
                if not name or any(byte not in b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz" for byte in name):
                    raise HttpHealthFailure("invalid_chunked_body")
                if name.lower() in (b"content-length", b"transfer-encoding", b"trailer", b"host"):
                    raise HttpHealthFailure("invalid_chunked_body")
                if any((byte < 32 and byte != 9) or byte == 127 for byte in value):
                    raise HttpHealthFailure("invalid_chunked_body")
        if _drain_exact(stream, size, deadline) != size:
            raise HttpHealthFailure("incomplete_chunked_body")
        if _recv(stream, 2, deadline) != b"\r\n":
            raise HttpHealthFailure("invalid_chunked_body")
        total += size


__all__ = ["HTTP_TIMEOUT_SECONDS", "MAX_HEADER_BYTES", "MAX_BODY_BYTES", "HttpHealthResult", "request"]
