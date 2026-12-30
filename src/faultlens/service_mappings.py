"""Append-only service mapping versions and bounded refresh outcomes."""
from __future__ import annotations

from uuid import UUID, uuid4
from typing import Any

SUBMIT_SERVICE_MAPPING_TOOL = {
    "type": "function",
    "function": {
        "name": "submit_service_mapping",
        "description": "提交服务标识映射候选或有保存证据支持的 verified 断言。verified 的 service 是你的语义身份判断，程序只机械校验证据归属、来源、成功、完整性和标识链接；不得从名称推断环境/范围，未知保持未知。",
        "parameters": {
            "type": "object",
            "properties": {
                "service": {"type": "string"},
                "source": {"type": "string", "enum": ["tempo", "prometheus", "loki"]},
                "query_identifier": {"type": "string"},
                "status": {"type": "string", "enum": ["candidate", "verified"]},
                "evidence_id": {"type": "string"},
                "uncertainty": {"type": "string"},
            },
            "required": ["service", "source", "query_identifier", "status", "uncertainty"],
            "additionalProperties": False,
        },
    },
}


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


def tool_declarations():
    """Publish mapping submission without moving evidence/business validation."""
    from faultlens.tool_registry import AgentTool

    return (AgentTool("submit_service_mapping", SUBMIT_SERVICE_MAPPING_TOOL, append_mapping, "service_mappings"),)
