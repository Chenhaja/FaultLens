"""Deadline-bounded DNS only; no connections, policy filtering, or retries.

``resolve(host, port, deadline)`` returns complete getaddrinfo-style records, or
raises DnsFailure with a fixed code. ``deadline`` is the caller's shared absolute
``time.monotonic()`` deadline, NOT a fresh timeout. Callers must vet EVERY numeric
answer before connecting and use the returned family/type/proto/full sockaddr
without resolving again. IPv6 flowinfo and scope_id are retained.

The operation stops at its deadline; mandatory kill/reap/reader cleanup may add
latency afterwards (OS process creation/termination are not hard real-time).
There are no detached children, unbounded communicate buffers, or temp files.
"""
from __future__ import annotations

import ipaddress
import json
import math
import os
import socket
import subprocess
import sys
import threading
import time
from typing import Literal, TypeAlias

MAX_RECORDS = 64
MAX_OUTPUT_BYTES = 16384
AddressRecord: TypeAlias = tuple[int, int, int, str, tuple[str, int] | tuple[str, int, int, int]]
FailureCode: TypeAlias = Literal["dns_invalid_input", "dns_timeout", "dns_failed", "dns_output_limit", "dns_invalid_output"]

# Literal stdlib-only program. Host/port are separate argv entries, never code.
# Reject the entire answer on either cap; never return a truncated safe subset.
_RESOLVER_CODE = """import json, socket, sys
try:
    records = socket.getaddrinfo(sys.argv[1], int(sys.argv[2]),
                                 family=socket.AF_UNSPEC,
                                 type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    if len(records) > 64:
        sys.exit(3)
    data = json.dumps(records, ensure_ascii=True, separators=(',', ':')).encode('ascii')
    if len(data) > 16384:
        sys.exit(3)
    sys.stdout.buffer.write(data)
    sys.stdout.buffer.flush()
except Exception:
    sys.exit(2)
"""


class DnsFailure(ValueError):
    """Only a fixed code is exposed; never child stderr or resolver exceptions."""

    def __init__(self, code: FailureCode) -> None:
        self.code = code
        super().__init__(code)


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise DnsFailure("dns_timeout")
    return remaining


def resolve(host: str, port: int, deadline: float) -> list[AddressRecord]:
    """Resolve all TCP answers within the supplied shared monotonic deadline.

    Codes: dns_invalid_input, dns_timeout, dns_failed (launch/lookup/empty),
    dns_output_limit (record/byte cap), dns_invalid_output (untrusted protocol).
    Numeric special-use IP policy is deliberately the caller's responsibility.
    """
    if (not isinstance(host, str) or not host or len(host) > 253
            or any(ord(char) <= 32 or ord(char) == 127 for char in host)
            or type(port) is not int or not 1 <= port <= 65535
            or isinstance(deadline, bool) or not isinstance(deadline, (int, float))
            or not math.isfinite(deadline)):
        raise DnsFailure("dns_invalid_input")
    _remaining(deadline)
    # Do not inherit PATH, Python settings, proxy, model, DB, or other secrets.
    # Windows needs its system directory to load stdlib/socket system libraries.
    env = {key: os.environ[key] for key in ("SYSTEMROOT", "WINDIR", "SYSTEMDRIVE") if key in os.environ}
    try:
        process = subprocess.Popen(
            [os.path.abspath(sys.executable), "-I", "-S", "-c", _RESOLVER_CODE, host, str(port)],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            shell=False, env=env, close_fds=True,
        )
    except (OSError, ValueError):
        raise DnsFailure("dns_failed") from None

    assert process.stdout is not None
    pipe = process.stdout
    ready = threading.Event()
    chunks: list[bytes] = []

    def read_bounded() -> None:
        try:
            # At most cap + one sentinel byte in memory, even for a rogue child.
            chunks.append(pipe.read(MAX_OUTPUT_BYTES + 1))
        except OSError:
            pass
        finally:
            ready.set()

    reader = threading.Thread(target=read_bounded, name="faultlens-dns-reader")
    started = False
    try:
        _remaining(deadline)
        reader.start()
        started = True
        if not ready.wait(_remaining(deadline)):
            raise DnsFailure("dns_timeout")
        _remaining(deadline)
        if not chunks:
            raise DnsFailure("dns_failed")
        data = chunks[0]
        if len(data) > MAX_OUTPUT_BYTES:
            raise DnsFailure("dns_output_limit")
        try:
            status = process.wait(timeout=_remaining(deadline))
        except subprocess.TimeoutExpired:
            raise DnsFailure("dns_timeout") from None
        _remaining(deadline)
        if status == 3:
            raise DnsFailure("dns_output_limit")
        if status != 0:
            raise DnsFailure("dns_failed")
        records = _decode(data, port)
        _remaining(deadline)
        return records
    finally:
        # Cleanup intentionally outlives the operation deadline when necessary.
        try:
            if process.poll() is None:
                process.kill()
        finally:
            process.wait()
            if started:
                reader.join()
            pipe.close()


def _decode(data: bytes, port: int) -> list[AddressRecord]:
    try:
        raw: object = json.loads(data)
    except (ValueError, UnicodeError, RecursionError):
        raise DnsFailure("dns_invalid_output") from None
    if not isinstance(raw, list):
        raise DnsFailure("dns_invalid_output")
    if len(raw) > MAX_RECORDS:
        raise DnsFailure("dns_output_limit")
    if not raw:
        raise DnsFailure("dns_failed")
    result: list[AddressRecord] = []
    for record in raw:
        if not isinstance(record, list) or len(record) != 5:
            raise DnsFailure("dns_invalid_output")
        family, kind, proto, canonical, address = record
        if (type(family) is not int or family not in (socket.AF_INET, socket.AF_INET6)
                or type(kind) is not int or kind != socket.SOCK_STREAM
                or type(proto) is not int or proto != socket.IPPROTO_TCP or canonical != ""
                or not isinstance(address, list)
                or len(address) != (2 if family == socket.AF_INET else 4)):
            raise DnsFailure("dns_invalid_output")
        ip, returned_port = address[:2]
        if (not isinstance(ip, str) or "%" in ip or type(returned_port) is not int
                or returned_port != port):
            raise DnsFailure("dns_invalid_output")
        try:
            parsed = ipaddress.ip_address(ip)
        except ValueError:
            raise DnsFailure("dns_invalid_output") from None
        if parsed.version != (4 if family == socket.AF_INET else 6):
            raise DnsFailure("dns_invalid_output")
        sockaddr: tuple[str, int] | tuple[str, int, int, int]
        if family == socket.AF_INET6:
            flow, scope = address[2:]
            if (type(flow) is not int or not 0 <= flow <= 0xFFFFF
                    or type(scope) is not int or not 0 <= scope <= 0xFFFFFFFF):
                raise DnsFailure("dns_invalid_output")
            sockaddr = (ip, returned_port, flow, scope)
        else:
            sockaddr = (ip, returned_port)
        result.append((family, kind, proto, canonical, sockaddr))
    return result
