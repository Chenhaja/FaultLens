"""Investigation-scoped, explicitly approved one-shot TCP/TLS checks."""
from __future__ import annotations

import ipaddress
import socket
import ssl
import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens import tcp_dns, tcp_handshake

TCP_TLS_TOOL = {"type": "function", "function": {"name": "tcp_tls_check", "description": "执行已由用户批准的单一主机和端口 TCP/TLS 连通性检查；不得扫描或尝试其他目标。", "parameters": {"type": "object", "properties": {"authorization_id": {"type": "string"}, "host": {"type": "string"}, "port": {"type": "integer"}, "tls": {"type": "boolean"}}, "required": ["authorization_id", "host", "port", "tls"], "additionalProperties": False}}}

MAX_TIMEOUT_SECONDS = 5
MAX_CONCURRENT_CHECKS_PER_INVESTIGATION = 1
MIN_ATTEMPT_INTERVAL_SECONDS = 1
MAX_ATTEMPTS_PER_TARGET = 3
# TCP-only admission limits, not investigation/model budgets. Reservations remain
# charged after failures or confirmed worker exits; approvals never reset them.
MAX_TCP_ATTEMPTS_PER_INVESTIGATION = 6
MIN_TCP_ATTEMPT_INTERVAL_PER_INVESTIGATION_SECONDS = 1


class TcpTlsFailure(ValueError):
    """A fixed, non-sensitive failure code for a denied or failed check."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def approve(pool: ConnectionPool[Any], investigation_id: UUID, host: str, port: int, tls: bool) -> dict[str, Any]:
    host = _validate_target(host, port)
    with pool.connection() as conn:
        row = conn.execute(
            "INSERT INTO tcp_tls_authorizations(id,investigation_id,host,port,tls) "
            "SELECT %s,i.id,%s,%s,%s FROM investigations i WHERE i.id=%s AND i.status IN ('queued','running','waiting_user') "
            "RETURNING id,host,port,tls,created_at",
            (uuid4(), host, port, tls, investigation_id),
        ).fetchone()
        if row is None:
            raise TcpTlsFailure("investigation_not_active")
        return {**dict(row), "id": str(row["id"]), "host": host}


def revoke(pool: ConnectionPool[Any], investigation_id: UUID, authorization_id: UUID) -> None:
    with pool.connection() as conn:
        conn.execute("UPDATE tcp_tls_authorizations SET revoked_at=now() WHERE id=%s AND investigation_id=%s AND revoked_at IS NULL", (authorization_id, investigation_id))


def execute(pool: ConnectionPool[Any], investigation_id: UUID, authorization_id: UUID, host: str, port: int, tls: bool, *, model_round: int, call_id: str, worker_run_id: UUID) -> dict[str, Any]:
    """Reserve before network admission; replay never reconnects an ambiguous operation."""
    arguments = {"authorization_id": str(authorization_id), "host": host, "port": port, "tls": tls}
    if model_round < 1 or not call_id:
        raise TcpTlsFailure("invalid_call_identity")
    host = _validate_target(host, port)
    with pool.connection() as conn:
        conn.execute("BEGIN")
        # This lock serializes reservation/replay, not network I/O. A live duplicate
        # must leave the running operation alone, including within the same worker.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(investigation_id),))
        owner = conn.execute("SELECT i.worker_run_id,w.exited_at FROM investigations i JOIN worker_runs w ON w.id=i.worker_run_id WHERE i.id=%s FOR UPDATE OF i", (investigation_id,)).fetchone()
        if owner is None or owner["worker_run_id"] != worker_run_id or owner["exited_at"] is not None:
            raise TcpTlsFailure("worker_owner_lost")
        previous = conn.execute("SELECT * FROM tcp_tls_checks WHERE investigation_id=%s AND model_round=%s AND call_id=%s FOR UPDATE", (investigation_id, model_round, call_id)).fetchone()
        if previous is not None and previous["arguments"] != arguments:
            raise TcpTlsFailure("call_identity_conflict")
        # Only the supervisor's durable Popen.wait proof permits interruption.
        # This also releases stale concurrency for other calls without refunding attempts.
        conn.execute(
            "UPDATE tcp_tls_checks c SET status='unknown',completed_at=now(),result="
            "jsonb_build_object('status','unknown','error_code','execution_interrupted','host',c.host,'port',c.port,'tls',c.arguments->'tls','network_view','worker') "
            "FROM worker_runs w WHERE c.investigation_id=%s AND c.status='running' AND c.worker_run_id=w.id AND w.exited_at IS NOT NULL",
            (investigation_id,),
        )
        if previous is not None:
            saved = conn.execute("SELECT status,result FROM tcp_tls_checks WHERE id=%s", (previous["id"],)).fetchone()
            if saved["status"] == "running":
                raise TcpTlsFailure("operation_in_progress")
            return dict(saved["result"])
        row = conn.execute(
            "SELECT a.id,a.host,a.port,a.tls,a.revoked_at,i.status "
            "FROM tcp_tls_authorizations a JOIN investigations i ON i.id=a.investigation_id "
            "WHERE a.id=%s AND a.investigation_id=%s FOR UPDATE OF a,i",
            (authorization_id, investigation_id),
        ).fetchone()
        if row is None or row["host"] != host or row["port"] != port or row["tls"] != tls:
            raise TcpTlsFailure("authorization_required")
        if row["revoked_at"] is not None:
            check_id = uuid4()
            result = {"status": "denied", "error_code": "authorization_required", "host": host, "port": port, "tls": tls, "network_view": "worker"}
            conn.execute("INSERT INTO tcp_tls_checks(id,investigation_id,authorization_id,host,port,status,result,completed_at,model_round,call_id,arguments,worker_run_id) VALUES (%s,%s,%s,%s,%s,'denied',%s,now(),%s,%s,%s,%s)", (check_id, investigation_id, authorization_id, host, port, Jsonb(result), model_round, call_id, Jsonb(arguments) if call_id else None, worker_run_id))
            return result
        if row["status"] not in ("queued", "running", "waiting_user"):
            raise TcpTlsFailure("investigation_not_active")
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(investigation_id),))
        active = conn.execute("SELECT count(*) AS n FROM tcp_tls_checks WHERE investigation_id=%s AND status='running'", (investigation_id,)).fetchone()["n"]
        if active >= MAX_CONCURRENT_CHECKS_PER_INVESTIGATION:
            raise TcpTlsFailure("concurrency_limit_exhausted")
        # Serialize target allocation across distinct authorizations for the same target.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"{investigation_id}:{host}:{port}",))
        # Pre-admission denials are not reservations, at either budget scope.
        count = conn.execute("SELECT count(*) AS n FROM tcp_tls_checks WHERE investigation_id=%s AND host=%s AND port=%s AND result->>'error_code' IS DISTINCT FROM 'authorization_required'", (investigation_id, host, port)).fetchone()["n"]
        recent = conn.execute("SELECT created_at FROM tcp_tls_checks WHERE investigation_id=%s AND host=%s AND port=%s AND result->>'error_code' IS DISTINCT FROM 'authorization_required' ORDER BY created_at DESC LIMIT 1", (investigation_id, host, port)).fetchone()
        if recent is not None and (datetime.now(timezone.utc) - recent["created_at"]).total_seconds() < MIN_ATTEMPT_INTERVAL_SECONDS:
            raise TcpTlsFailure("frequency_limit_exhausted")
        if count >= MAX_ATTEMPTS_PER_TARGET:
            raise TcpTlsFailure("attempt_limit_exhausted")
        # The investigation lock above makes aggregate admission + insertion atomic
        # across targets, approvals and workers. A pre-admission revoked denial has
        # no network reservation; all admitted outcomes (including unknown) count.
        allocation = conn.execute(
            "SELECT count(*) AS n,max(created_at) AS latest FROM tcp_tls_checks "
            "WHERE investigation_id=%s AND result->>'error_code' IS DISTINCT FROM 'authorization_required'",
            (investigation_id,),
        ).fetchone()
        if allocation["n"] >= MAX_TCP_ATTEMPTS_PER_INVESTIGATION:
            raise TcpTlsFailure("investigation_attempt_limit_exhausted")
        if allocation["latest"] is not None and (datetime.now(timezone.utc) - allocation["latest"]).total_seconds() < MIN_TCP_ATTEMPT_INTERVAL_PER_INVESTIGATION_SECONDS:
            raise TcpTlsFailure("investigation_frequency_limit_exhausted")
        check_id = uuid4()
        conn.execute("INSERT INTO tcp_tls_checks(id,investigation_id,authorization_id,host,port,status,model_round,call_id,arguments,worker_run_id) VALUES (%s,%s,%s,%s,%s,'running',%s,%s,%s,%s)", (check_id, investigation_id, authorization_id, host, port, model_round, call_id, Jsonb(arguments) if call_id else None, worker_run_id))

    deadline = time.monotonic() + MAX_TIMEOUT_SECONDS
    pinned: dict[str, Any] = {}
    try:
        addresses = tcp_dns.resolve(host, port, deadline)
        if not addresses:
            raise tcp_dns.DnsFailure("dns_failed")
        # Reject the entire answer, not merely the selected record.
        if any(_denied_address(ipaddress.ip_address(item[4][0])) for item in addresses):
            raise TcpTlsFailure("network_policy_denied")
        record = addresses[0]
        pinned = {"pinned_address": record[4][0]}
        # Explicit approval permits private targets, never denied special-use zones.
        # Hold the authorization row lock through connect so a successful revoke cannot race past this check.
        with pool.connection() as conn:
            current = conn.execute("SELECT revoked_at FROM tcp_tls_authorizations WHERE id=%s AND investigation_id=%s FOR UPDATE", (authorization_id, investigation_id)).fetchone()
            status = conn.execute("SELECT status FROM investigations WHERE id=%s", (investigation_id,)).fetchone()
            if current is None or current["revoked_at"] is not None or status is None or status["status"] not in ("queued", "running", "waiting_user"):
                raise TcpTlsFailure("authorization_revoked_or_cancelled")
            outcome = _connect(record, host, tls, deadline)
        result = {"status": "succeeded", "host": host, "port": port, "tls": tls, "outcome": outcome, "network_view": "worker"}
    except TcpTlsFailure as exc:
        result = {"status": "denied", "error_code": exc.code, "host": host, "port": port, "tls": tls, "network_view": "worker"}
    except (tcp_dns.DnsFailure, tcp_handshake.HandshakeFailure) as exc:
        result = {"status": "failed", "error_code": exc.code, "host": host, "port": port, "tls": tls, "network_view": "worker"}
    except (OSError, ssl.SSLError, TimeoutError):
        result = {"status": "failed", "error_code": "connection_failed", "host": host, "port": port, "tls": tls, "network_view": "worker"}
    # Operational deadline excludes mandatory socket/resolver cleanup and durable
    # persistence. observed_at is sampled after cleanup, before DB persistence;
    # neither it nor completed_at implies a hard wall-clock execution bound.
    result.update(pinned)
    result["observed_at"] = datetime.now(timezone.utc).isoformat()
    with pool.connection() as conn:
        conn.execute("UPDATE tcp_tls_checks SET status=%s,result=%s,completed_at=now() WHERE id=%s", (result["status"], Jsonb(result), check_id))
    return result


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("operation deadline expired")
    return remaining


def _connect(record: tcp_dns.AddressRecord, host: str, tls: bool, deadline: float) -> str:
    """One pinned numeric connection, no DNS fallback or per-stage timeout reset."""
    _remaining(deadline)
    family, kind, proto, _, sockaddr = record
    with socket.socket(family, kind, proto) as raw:
        raw.settimeout(_remaining(deadline))
        raw.connect(sockaddr)
        _remaining(deadline)
        if not tls:
            return "connected"
        return tcp_handshake.handshake(raw, host, deadline)


def _denied_address(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    # Explicit authorization permits private destinations; unsafe special-use zones remain denied.
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return _denied_address(address.ipv4_mapped)
    return (
        address.is_unspecified
        or address.is_multicast
        or address.is_link_local
        or address.is_loopback
        or address.is_reserved
        or address in ipaddress.ip_network("169.254.169.254/32")
        or address in ipaddress.ip_network("100.100.100.200/32")
        or address in ipaddress.ip_network("fd00:ec2::254/128")
    )


def _validate_target(host: str, port: int) -> str:
    if not isinstance(host, str) or not host or len(host) > 253 or host != host.strip() or any(ch in host for ch in "/\\:@%?#"):
        raise TcpTlsFailure("invalid_target")
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        raise TcpTlsFailure("invalid_target")
    try:
        return host.encode("idna").decode("ascii").lower().rstrip(".")
    except UnicodeError as exc:
        raise TcpTlsFailure("invalid_target") from exc


def tool_declarations():
    """Publish the approved single-target probe and its authorization gate."""
    from faultlens.tool_registry import AgentTool

    return (AgentTool("tcp_tls_check", TCP_TLS_TOOL, execute, "tcp_tls"),)
