"""Resolver-only tests: fixed local children; never perform DNS or other probes."""
from __future__ import annotations

import json
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time

import pytest

from faultlens import tcp_dns


V4 = [int(socket.AF_INET), int(socket.SOCK_STREAM), int(socket.IPPROTO_TCP), "", ["192.0.2.1", 443]]
V6 = [int(socket.AF_INET6), int(socket.SOCK_STREAM), int(socket.IPPROTO_TCP), "", ["2001:db8::1", 443, 123, 7]]


def child(monkeypatch: pytest.MonkeyPatch, code: str) -> tuple[list[subprocess.Popen[bytes]], list[dict[str, object]]]:
    real = subprocess.Popen
    processes: list[subprocess.Popen[bytes]] = []
    calls: list[dict[str, object]] = []

    def launch(args: list[str], **kwargs: object) -> subprocess.Popen[bytes]:
        calls.append({"args": args, **kwargs})
        process = real([sys.executable, "-I", "-S", "-c", code, *args[5:]], **kwargs)  # type: ignore[arg-type,call-overload]
        processes.append(process)
        return process

    monkeypatch.setattr(tcp_dns.subprocess, "Popen", launch)
    return processes, calls


def output(monkeypatch: pytest.MonkeyPatch, value: object) -> tuple[list[subprocess.Popen[bytes]], list[dict[str, object]]]:
    return child(monkeypatch, f"import sys; sys.stdout.write({json.dumps(value)!r})")


def failure(code: str, deadline: float | None = None) -> None:
    with pytest.raises(tcp_dns.DnsFailure) as error:
        tcp_dns.resolve("example.test", 443, deadline if deadline is not None else time.monotonic() + 5)
    assert error.value.code == code
    assert str(error.value) == code


def test_records_preserve_ipv6_and_launch_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_API_KEY", "secret")
    monkeypatch.setenv("DATABASE_URL", "secret")
    monkeypatch.setenv("HTTPS_PROXY", "secret")
    monkeypatch.setenv("PYTHONPATH", "secret")
    processes, calls = output(monkeypatch, [V4, V6])
    records = tcp_dns.resolve("example.test", 443, time.monotonic() + 5)
    assert records == [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("192.0.2.1", 443)), (socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("2001:db8::1", 443, 123, 7))]
    call = calls[0]
    args = call["args"]
    assert isinstance(args, list)
    assert Path(args[0]).is_absolute()
    assert args[1:4] == ["-I", "-S", "-c"]
    assert args[4] == tcp_dns._RESOLVER_CODE
    assert args[5:] == ["example.test", "443"]
    assert call["shell"] is False
    assert call["stdin"] == subprocess.DEVNULL
    assert call["stderr"] == subprocess.DEVNULL
    assert call["close_fds"] is True
    env = call["env"]
    assert isinstance(env, dict)
    assert set(env) <= {"SYSTEMROOT", "WINDIR", "SYSTEMDRIVE"}
    assert processes[0].poll() == 0
    assert processes[0].stdout is not None and processes[0].stdout.closed


@pytest.mark.parametrize("value", [None, {}, [], [[True, 1, 6, "", ["192.0.2.1", 443]]], [[2, 1, 6, "", ["::1", 443]]], [[2, 1, 6, "", ["192.0.2.1", 444]]], [[2, 2, 17, "", ["192.0.2.1", 443]]], [[2, 1, 6, "", ["192.0.2.1", True]]], [[2, 1, 6, "", ["192.0.2.1", 443, 0, 0]]], [[int(socket.AF_INET6), 1, 6, "", ["fe80::1%eth0", 443, 0, 1]]], [[int(socket.AF_INET6), 1, 6, "", ["::1", 443, -1, 0]]], [V4, [2, 1, 6, "", ["not-an-ip", 443]]]])
def test_invalid_records_fail_entire_answer(monkeypatch: pytest.MonkeyPatch, value: object) -> None:
    output(monkeypatch, value)
    failure("dns_failed" if value == [] else "dns_invalid_output")


def test_oversize_output_kills_reaps_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    processes, _ = child(monkeypatch, "import sys,time; sys.stdout.buffer.write(b'x' * 1000000); sys.stdout.flush(); time.sleep(30)")
    failure("dns_output_limit")
    assert processes[0].poll() is not None
    assert processes[0].stdout is not None and processes[0].stdout.closed


@pytest.mark.parametrize("code", ["import time; time.sleep(30)", "import os,time; os.close(1); time.sleep(30)"])
def test_stalled_child_killed_and_reaped(monkeypatch: pytest.MonkeyPatch, code: str) -> None:
    processes, _ = child(monkeypatch, code)
    start = time.monotonic()
    failure("dns_timeout", start + 0.3)
    assert time.monotonic() - start < 5  # Includes cleanup, not an operation-time guarantee.
    assert processes[0].poll() is not None
    assert processes[0].stdout is not None and processes[0].stdout.closed
    assert not any(t.name == "faultlens-dns-reader" for t in threading.enumerate())


@pytest.mark.parametrize("code", ["print('not json')", "import sys; sys.stdout.buffer.write(b'\\xff')", "raise SystemExit(2)"])
def test_bad_child_output(monkeypatch: pytest.MonkeyPatch, code: str) -> None:
    child(monkeypatch, code)
    failure("dns_failed" if "SystemExit" in code else "dns_invalid_output")


def test_expired_deadline_never_launches(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("expired operation launched a child")
    monkeypatch.setattr(tcp_dns.subprocess, "Popen", forbidden)
    failure("dns_timeout", time.monotonic() - 1)


def test_launch_failure_sanitized(monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(*args: object, **kwargs: object) -> None:
        raise OSError("sensitive path")
    monkeypatch.setattr(tcp_dns.subprocess, "Popen", denied)
    failure("dns_failed")


@pytest.mark.parametrize("host,port,deadline", [("", 443, 100.0), ("x\x00y", 443, 100.0), ("x", True, 100.0), ("x", 65536, 100.0), ("x", 443, float("nan")), ("x", 443, float("inf"))])
def test_invalid_arguments(host: str, port: int, deadline: float) -> None:
    with pytest.raises(tcp_dns.DnsFailure, match="^dns_invalid_input$"):
        tcp_dns.resolve(host, port, deadline)


def test_child_environment_actually_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("MODEL_API_KEY", "DATABASE_URL", "HTTPS_PROXY", "PYTHONPATH", "PYTHONHOME", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "must-not-reach-child")
    code = (
        "import os,sys,json; "
        "assert set(os.environ) <= {'SYSTEMROOT','WINDIR','SYSTEMDRIVE','LC_CTYPE'}; "
        "assert 'must-not-reach-child' not in os.environ.values(); "
        "assert sys.flags.isolated and sys.flags.no_site and sys.flags.ignore_environment; "
        f"print(json.dumps({[V4]!r}))"
    )
    child(monkeypatch, code)
    assert len(tcp_dns.resolve("example.test", 443, time.monotonic() + 5)) == 1


def test_excess_records_never_hide_final_unsafe_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    unsafe = [int(socket.AF_INET), int(socket.SOCK_STREAM), int(socket.IPPROTO_TCP), "", ["127.0.0.1", 443]]
    output(monkeypatch, [V4] * 64 + [unsafe])
    failure("dns_output_limit")


def test_max_records_are_returned_without_filtering(monkeypatch: pytest.MonkeyPatch) -> None:
    unsafe = [int(socket.AF_INET), int(socket.SOCK_STREAM), int(socket.IPPROTO_TCP), "", ["127.0.0.1", 443]]
    output(monkeypatch, [V4] * 63 + [unsafe])
    records = tcp_dns.resolve("example.test", 443, time.monotonic() + 5)
    assert len(records) == 64
    assert records[-1][4] == ("127.0.0.1", 443)


def test_byte_cap_exact_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    encoded = json.dumps([V4]).encode()
    data = encoded + b" " * (tcp_dns.MAX_OUTPUT_BYTES - len(encoded))
    child(monkeypatch, f"import sys; sys.stdout.buffer.write({data!r})")
    assert len(tcp_dns.resolve("example.test", 443, time.monotonic() + 5)) == 1


def test_fixed_child_caps_answers_before_serializing(monkeypatch: pytest.MonkeyPatch) -> None:
    # Exercise the exact literal child without a network call, using a local stdlib stub.
    prefix = f"import socket; socket.getaddrinfo = lambda *a, **kw: {[V4] * 65!r}; "
    processes, _ = child(monkeypatch, prefix + tcp_dns._RESOLVER_CODE)
    failure("dns_output_limit")
    assert processes[0].poll() is not None


def test_fixed_child_resolution_only(monkeypatch: pytest.MonkeyPatch) -> None:
    prefix = f"import socket; socket.getaddrinfo = lambda *a, **kw: {[V4, V6]!r}; "
    # The launcher stub supplies host/port as production does; no real getaddrinfo runs.
    real = subprocess.Popen
    def launch(args: list[str], **kwargs: object) -> subprocess.Popen[bytes]:
        return real([sys.executable, "-I", "-S", "-c", prefix + tcp_dns._RESOLVER_CODE, "example.test", "443"], **kwargs)  # type: ignore[arg-type,call-overload]
    monkeypatch.setattr(tcp_dns.subprocess, "Popen", launch)
    assert len(tcp_dns.resolve("example.test", 443, time.monotonic() + 5)) == 2
