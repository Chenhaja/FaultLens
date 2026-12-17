"""Append-only service mapping versions and bounded refresh outcomes."""
from __future__ import annotations

from typing import Any, Iterable
from uuid import UUID, uuid4

MAX_REFRESH_SOURCES = 32
MAX_REFRESH_MAPPINGS_PER_SOURCE = 500


def append_mapping(
    conn: Any, *, service: str, connection_id: str, scope: str | None,
    source: str, query_identifier: str, status: str,
    evidence_id: UUID | None, uncertainty: str,
    expected_investigation_id: UUID | None = None,
) -> UUID:
    """Append an Agent assertion; evidence is mechanically checked, not semantically interpreted."""
    if status not in {"candidate", "verified"}:
        raise ValueError("invalid mapping status")
    if any(not isinstance(value, str) or not value.strip() for value in
           (service, connection_id, source, query_identifier, uncertainty)):
        raise ValueError("mapping identity and uncertainty are required")
    if scope is not None and (not isinstance(scope, str) or not scope.strip()):
        raise ValueError("scope must be explicit or unknown")

    evidence_fields: tuple[Any, ...] = (None, None, scope, None)
    if status == "verified":
        if evidence_id is None:
            raise ValueError("verified mapping requires saved evidence")
        row = conn.execute(
            """SELECT e.investigation_id,e.source,e.target,e.query,e.completeness,e.value,
                      c.tool_name,c.status AS call_status,c.arguments,c.result
                 FROM investigation_evidence e
                 JOIN investigation_tool_calls c ON c.id=e.tool_call_id
                    AND c.investigation_id=e.investigation_id
                WHERE e.id=%s""", (evidence_id,),
        ).fetchone()
        if row is None:
            raise ValueError("evidence is not persisted")
        if (expected_investigation_id is not None and row["investigation_id"] != expected_investigation_id):
            raise ValueError("evidence does not belong to the active investigation")
        source_value = row["source"]
        target = row["target"]
        tool_name = row["tool_name"]
        family = ("tempo" if tool_name and tool_name.startswith("tempo_") else
                  "prometheus" if tool_name and tool_name.startswith("prometheus_") else
                  "loki" if tool_name and tool_name.startswith("loki_") else None)
        arguments = row["arguments"]
        if isinstance(arguments, str):
            try:
                import json
                arguments = json.loads(arguments)
            except (ValueError, TypeError):
                arguments = None
        linked_identifiers = {target, row["query"]}
        if isinstance(arguments, dict):
            linked_identifiers.update(value for key, value in arguments.items()
                                     if key in {"query", "trace_id", "label"} and isinstance(value, str))
        linked = query_identifier in linked_identifiers
        if source == "tempo" and target == f"trace:{query_identifier}":
            linked = True
        if (source_value != source or row["completeness"] != "complete"
                or row["call_status"] != "succeeded" or family != source
                or not isinstance(target, str) or not target.strip() or not linked):
            raise ValueError("evidence ownership, source, success, completeness, or linkage mismatch")
        evidence_fields = (source_value, target, scope, row["investigation_id"])

    # Serialize version allocation for each service/connection/scope identity.
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                 (f"{connection_id}:{scope or ''}:{service}",))
    row = conn.execute(
        "SELECT COALESCE(MAX(version),0)+1 AS next_version FROM service_mapping_versions "
        "WHERE connection_id=%s AND scope IS NOT DISTINCT FROM %s AND service=%s",
        (connection_id, scope, service),
    ).fetchone()
    next_version = row["next_version"] if hasattr(row, "keys") else row[0]
    identifier = uuid4()
    conn.execute(
        """INSERT INTO service_mapping_versions
           (id,service,connection_id,scope,source,query_identifier,status,evidence_id,
            evidence_source,evidence_target,evidence_scope,evidence_investigation_id,uncertainty,version)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (identifier, service, connection_id, scope, source, query_identifier, status,
         evidence_id, *evidence_fields, uncertainty, next_version),
    )
    return identifier


def list_mappings(conn: Any, *, connection_id: str, scope: str | None,
                  limit: int = 100) -> list[dict[str, Any]]:
    if not 1 <= limit <= 1000:
        raise ValueError("invalid mapping limit")
    rows = conn.execute(
        """SELECT * FROM service_mapping_versions WHERE connection_id=%s
           AND scope IS NOT DISTINCT FROM %s ORDER BY recorded_at DESC,id LIMIT %s""",
        (connection_id, scope, limit),
    ).fetchall()
    return [dict(row) for row in rows]


def persist_refresh(conn: Any, *, connection_id: str, scope: str | None,
                    outcomes: Iterable[dict[str, Any]]) -> UUID:
    """Persist bounded outcomes; failures never alter or delete earlier facts."""
    bounded = list(outcomes)
    if not bounded or len(bounded) > MAX_REFRESH_SOURCES:
        raise ValueError("refresh requires 1..32 source outcomes")
    names = [item.get("source") for item in bounded]
    if len(set(names)) != len(names) or any(not isinstance(name, str) or not name.strip() for name in names):
        raise ValueError("refresh source names must be unique and non-empty")
    run_id = uuid4()
    conn.execute("INSERT INTO service_mapping_refreshes(id,connection_id,scope) VALUES (%s,%s,%s)",
                 (run_id, connection_id, scope))
    for outcome in bounded:
        source, error = outcome["source"], outcome.get("error")
        if error is not None:
            if not isinstance(error, str) or not error.strip():
                raise ValueError("refresh failure requires a bounded error")
            conn.execute("INSERT INTO service_mapping_refresh_sources(refresh_id,source,status,error) VALUES (%s,%s,'failed',%s)",
                         (run_id, source, error[:1000]))
            continue
        mappings = outcome.get("mappings")
        if not isinstance(mappings, list) or len(mappings) > MAX_REFRESH_MAPPINGS_PER_SOURCE:
            raise ValueError("successful refresh mappings must be a list of at most 500")
        conn.execute("INSERT INTO service_mapping_refresh_sources(refresh_id,source,status) VALUES (%s,%s,'succeeded')",
                     (run_id, source))
        for mapping in mappings:
            if mapping.get("source") != source:
                raise ValueError("mapping source differs from refresh source")
            append_mapping(conn, connection_id=connection_id, scope=scope, **mapping)
    return run_id


def list_refreshes(conn: Any, *, connection_id: str, scope: str | None,
                   limit: int = 50) -> list[dict[str, Any]]:
    if not 1 <= limit <= 200:
        raise ValueError("invalid refresh limit")
    rows = conn.execute(
        """SELECT r.id,r.connection_id,r.scope,r.started_at,r.recorded_at,
                  s.source,s.status,s.error FROM service_mapping_refreshes r
           JOIN service_mapping_refresh_sources s ON s.refresh_id=r.id
           WHERE r.connection_id=%s AND r.scope IS NOT DISTINCT FROM %s
           ORDER BY r.recorded_at DESC,r.id,s.source LIMIT %s""",
        (connection_id, scope, limit * MAX_REFRESH_SOURCES),
    ).fetchall()
    return [dict(row) for row in rows]
