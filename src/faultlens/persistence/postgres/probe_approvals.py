"""Persistence for explicit conversation-scoped grants; never reads legacy approvals."""
from __future__ import annotations

from dataclasses import asdict
from typing import Any, Literal
from uuid import UUID, uuid4

from psycopg import Connection, sql
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.http_health_spec import HttpHealthSpec

ApprovalKind = Literal["tcp-tls", "http-health"]
_COLLECTIONS = {
    "tcp-tls": (sql.Identifier("conversation_tcp_tls_authorizations"), sql.SQL("a.host,a.port,a.tls")),
    "http-health": (sql.Identifier("conversation_http_health_authorizations"), sql.SQL("a.spec,a.fingerprint")),
}


def create_tcp_tls(
    pool: ConnectionPool[Connection[dict[str, Any]]], conversation_id: UUID, *, host: str, port: int, tls: bool,
) -> dict[str, Any] | None:
    with pool.connection() as conn:
        return conn.execute(
            "INSERT INTO conversation_tcp_tls_authorizations(id,conversation_id,host,port,tls) "
            "SELECT %s,c.id,%s,%s,%s FROM conversations c WHERE c.id=%s "
            "RETURNING id,host,port,tls,created_at,revoked_at",
            (uuid4(), host, port, tls, conversation_id),
        ).fetchone()


def create_http_health(
    pool: ConnectionPool[Connection[dict[str, Any]]], conversation_id: UUID, spec: HttpHealthSpec,
) -> dict[str, Any] | None:
    with pool.connection() as conn:
        return conn.execute(
            "INSERT INTO conversation_http_health_authorizations(id,conversation_id,spec,fingerprint) "
            "SELECT %s,c.id,%s,%s FROM conversations c WHERE c.id=%s "
            "RETURNING id,spec,fingerprint,created_at,revoked_at",
            (uuid4(), Jsonb(asdict(spec)), spec.fingerprint, conversation_id),
        ).fetchone()


def list_approvals(
    pool: ConnectionPool[Connection[dict[str, Any]]], conversation_id: UUID, kind: ApprovalKind,
) -> list[dict[str, Any]] | None:
    table, fields = _COLLECTIONS[kind]
    with pool.connection() as conn:
        rows = conn.execute(
            sql.SQL("SELECT a.id,{},a.created_at,a.revoked_at FROM conversations c "
                    "LEFT JOIN {} a ON a.conversation_id=c.id WHERE c.id=%s "
                    "ORDER BY a.created_at,a.id").format(fields, table),
            (conversation_id,),
        ).fetchall()
    return [row for row in rows if row["id"] is not None] if rows else None


def revoke_approval(
    pool: ConnectionPool[Connection[dict[str, Any]]], conversation_id: UUID, kind: ApprovalKind, authorization_id: UUID,
) -> bool:
    table, _ = _COLLECTIONS[kind]
    scope = (conversation_id, authorization_id)
    with pool.connection() as conn:
        updated = conn.execute(
            sql.SQL("UPDATE {} SET revoked_at=now() "
                    "WHERE conversation_id=%s AND id=%s AND revoked_at IS NULL").format(table), scope,
        )
        if updated.rowcount:
            return True
        return conn.execute(
            sql.SQL("SELECT 1 FROM {} WHERE conversation_id=%s AND id=%s").format(table), scope,
        ).fetchone() is not None
