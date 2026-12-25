"""Durable, investigation-scoped HTTP health-check approvals."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens import http_health_credentials, http_health_transport, investigations, tcp_dns
from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec


def approve(pool: ConnectionPool[Any], investigation_id: Any, *, purpose: str,
            safety_confirmed: bool, method: str, scheme: str, host: str,
            port: int, path: str, parameters: tuple[tuple[str, str], ...],
            credential_ref: str | None) -> dict[str, Any]:
    spec = HttpHealthSpec.create(
        purpose=purpose, safety_confirmed=safety_confirmed, method=method,
        scheme=scheme, host=host, port=port, path=path, parameters=parameters,
        execution_view="worker", credential_ref=credential_ref,
    )
    http_health_credentials.authorization_for(spec)
    document = {
        "purpose": spec.purpose, "method": spec.method, "scheme": spec.scheme,
        "host": spec.host, "port": spec.port, "path": spec.path,
        "parameters": [list(item) for item in spec.parameters],
        "execution_view": spec.execution_view, "credential_ref": spec.credential_ref,
        "fingerprint": spec.fingerprint,
    }
    with pool.connection() as conn:
        row = conn.execute(
            "INSERT INTO http_health_authorizations(id,investigation_id,spec,fingerprint) "
            "SELECT %s,i.id,%s,%s FROM investigations i "
            "WHERE i.id=%s AND i.status IN ('queued','running','waiting_user') "
            "RETURNING id,created_at,spec,fingerprint",
            (uuid4(), Jsonb(document), spec.fingerprint, investigation_id),
        ).fetchone()
    if row is None:
        raise HttpHealthFailure("investigation_not_active")
    return {**dict(row), "id": str(row["id"]), "revoked_at": None}


def revoke(pool: ConnectionPool[Any], investigation_id: Any, authorization_id: Any) -> None:
    with pool.connection() as conn:
        conn.execute(
            "UPDATE http_health_authorizations SET revoked_at=now() "
            "WHERE id=%s AND investigation_id=%s AND revoked_at IS NULL",
            (authorization_id, investigation_id),
        )


def listing(pool: ConnectionPool[Any], investigation_id: Any) -> dict[str, Any]:
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT id,spec,fingerprint,created_at,revoked_at "
            "FROM http_health_authorizations WHERE investigation_id=%s "
            "ORDER BY created_at,id", (investigation_id,),
        ).fetchall()
    return {"authorizations": [dict(row) for row in rows]}


MAX_ATTEMPTS_PER_TARGET = 3
HTTP_HEALTH_TOOL = {"type":"function","function":{"name":"http_health_check","description":"Execute one currently approved HTTP health check.","parameters":{"type":"object","properties":{"authorization_id":{"type":"string"},"fingerprint":{"type":"string"}},"required":["authorization_id","fingerprint"],"additionalProperties":False}}}
MAX_ATTEMPTS_PER_INVESTIGATION = 6
MIN_ATTEMPT_INTERVAL_SECONDS = 1


def execute(pool: ConnectionPool[Any], investigation_id: UUID, authorization_id: UUID,
            fingerprint: str, *, model_round: int, call_id: str, worker_run_id: UUID,
            resolver: Any = tcp_dns.resolve) -> dict[str, Any]:
    """Reserve and execute exactly one authorized immutable request; replay is read-only."""
    if model_round < 1 or not call_id:
        raise HttpHealthFailure("invalid_call_identity")
    arguments = {"authorization_id": str(authorization_id), "fingerprint": fingerprint}
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (str(investigation_id),))
            owner = conn.execute("SELECT i.worker_run_id,i.status,w.exited_at FROM investigations i JOIN worker_runs w ON w.id=i.worker_run_id WHERE i.id=%s FOR UPDATE OF i", (investigation_id,)).fetchone()
            if owner is None or owner["worker_run_id"] != worker_run_id or owner["exited_at"] is not None:
                raise HttpHealthFailure("worker_owner_lost")
            conn.execute("UPDATE http_health_checks c SET status='unknown',completed_at=now(),result=jsonb_build_object('status','unknown','error_code','execution_interrupted') FROM worker_runs w WHERE c.investigation_id=%s AND c.status='running' AND c.worker_run_id=w.id AND w.exited_at IS NOT NULL", (investigation_id,))
            old = conn.execute("SELECT arguments,status,result FROM http_health_checks WHERE investigation_id=%s AND model_round=%s AND call_id=%s FOR UPDATE", (investigation_id,model_round,call_id)).fetchone()
            if old:
                if old["arguments"] != arguments:
                    raise HttpHealthFailure("call_identity_conflict")
                if old["status"] == "running":
                    raise HttpHealthFailure("operation_in_progress")
                return dict(old["result"] or {"status":"unknown","error_code":"execution_interrupted"})
            grant = conn.execute("SELECT spec,fingerprint,revoked_at FROM http_health_authorizations WHERE id=%s AND investigation_id=%s FOR UPDATE", (authorization_id,investigation_id)).fetchone()
            if grant is None or grant["fingerprint"] != fingerprint:
                raise HttpHealthFailure("authorization_required")
            if grant["revoked_at"] is not None:
                raise HttpHealthFailure("authorization_revoked")
            if owner["status"] != "running":
                raise HttpHealthFailure("investigation_not_active")
            spec_data = grant["spec"]
            spec = HttpHealthSpec.create(purpose=spec_data["purpose"], safety_confirmed=True,
                method=spec_data["method"], scheme=spec_data["scheme"], host=spec_data["host"],
                port=spec_data["port"], path=spec_data["path"],
                parameters=tuple(tuple(pair) for pair in spec_data["parameters"]),
                execution_view=spec_data["execution_view"], credential_ref=spec_data["credential_ref"])
            if spec.fingerprint != fingerprint:
                raise HttpHealthFailure("authorization_fingerprint_invalid")
            authorization = http_health_credentials.authorization_for(spec)
            recent = conn.execute("SELECT created_at FROM http_health_checks WHERE investigation_id=%s AND fingerprint=%s ORDER BY created_at DESC LIMIT 1", (investigation_id,fingerprint)).fetchone()
            count = conn.execute("SELECT count(*) AS n FROM http_health_checks WHERE investigation_id=%s AND fingerprint=%s", (investigation_id,fingerprint)).fetchone()["n"]
            total = conn.execute("SELECT count(*) AS n FROM http_health_checks WHERE investigation_id=%s", (investigation_id,)).fetchone()["n"]
            if count >= MAX_ATTEMPTS_PER_TARGET or total >= MAX_ATTEMPTS_PER_INVESTIGATION:
                raise HttpHealthFailure("attempt_limit_exhausted")
            if recent and (datetime.now(timezone.utc)-recent["created_at"]).total_seconds() < MIN_ATTEMPT_INTERVAL_SECONDS:
                raise HttpHealthFailure("frequency_limit_exhausted")
            check_id = uuid4()
            conn.execute("INSERT INTO http_health_checks(id,investigation_id,authorization_id,model_round,call_id,arguments,fingerprint,status,worker_run_id) VALUES (%s,%s,%s,%s,%s,%s,%s,'running',%s)", (check_id,investigation_id,authorization_id,model_round,call_id,Jsonb(arguments),fingerprint,worker_run_id))
    def send_gate(send: Any) -> None:
        """Revalidate the worker and approval through the request-send boundary."""
        with pool.connection() as conn:
            with conn.transaction():
                current = conn.execute(
                    "SELECT i.worker_run_id,i.status,w.exited_at FROM investigations i "
                    "JOIN worker_runs w ON w.id=i.worker_run_id WHERE i.id=%s FOR UPDATE OF i",
                    (investigation_id,),
                ).fetchone()
                if current is None or current["worker_run_id"] != worker_run_id or current["exited_at"] is not None:
                    raise HttpHealthFailure("worker_owner_lost")
                if current["status"] != "running":
                    raise HttpHealthFailure("investigation_not_active")
                current_grant = conn.execute(
                    "SELECT fingerprint,revoked_at FROM http_health_authorizations "
                    "WHERE id=%s AND investigation_id=%s FOR UPDATE",
                    (authorization_id, investigation_id),
                ).fetchone()
                if current_grant is None or current_grant["fingerprint"] != fingerprint:
                    raise HttpHealthFailure("authorization_required")
                if current_grant["revoked_at"] is not None:
                    raise HttpHealthFailure("authorization_revoked")
                send()

    try:
        result_obj = http_health_transport.request(
            spec, resolver=resolver, send_gate=send_gate, authorization=authorization,
        )
        result = {"status":"succeeded", "status_code":result_obj.status_code,
            "elapsed_ms":result_obj.elapsed_ms,"body_bytes":result_obj.body_bytes,
            "body_complete":result_obj.body_complete,"headers":result_obj.headers,
            "redirected":result_obj.redirected,"network_view":"worker",
            "observed_at":datetime.now(timezone.utc).isoformat()}
    except HttpHealthFailure as exc:
        result = {"status":"denied","error_code":exc.code,"network_view":"worker"}
    except (OSError, TimeoutError, tcp_dns.DnsFailure):
        result = {"status":"failed","error_code":"connection_failed","network_view":"worker"}
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("UPDATE http_health_checks SET status=%s,result=%s,completed_at=now() WHERE id=%s AND status='running'", (result["status"],Jsonb(result),check_id))
    return result


__all__ = ["HTTP_HEALTH_TOOL", "HttpHealthFailure", "approve", "revoke", "listing", "execute", "MAX_ATTEMPTS_PER_TARGET", "MAX_ATTEMPTS_PER_INVESTIGATION", "MIN_ATTEMPT_INTERVAL_SECONDS"]


def tool_declarations():
    """Publish the approved HTTP check with its domain execution entry."""
    from faultlens.tool_registry import AgentTool

    return (AgentTool("http_health_check", HTTP_HEALTH_TOOL, execute, "http_health"),)
