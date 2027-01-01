"""Append-only service mapping versions and bounded refresh outcomes."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.model import ModelFailure
from faultlens.tool_pipeline import CallState, ToolCall, ToolWalIdentity, encode_tool_result

SUBMIT_SERVICE_MAPPING = "submit_service_mapping"
SUBMIT_SERVICE_MAPPING_TOOL = {
    "type": "function",
    "function": {
        "name": SUBMIT_SERVICE_MAPPING,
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


# Model-facing native schema: verify only against an observation in the
# emitted transcript. Keep legacy/RCAEval declarations unmodified.
def trajectory_mapping_schema(schema: dict[str, Any]) -> dict[str, Any]:
    function = schema["function"]
    parameters = function["parameters"]
    return {**schema, "function": {**function,
        "description": "提交服务标识映射候选或 verified 断言。verified 必须有当前可见的完整成功观测，"
                       "其数据源与查询标识须准确匹配；被移除或截断时如仍需要请重新查询。"
                       "不要从名称推断环境、范围或权限。",
        "parameters": {**parameters, "properties": {
            key: value for key, value in parameters["properties"].items() if key != "evidence_id"
        }},
    }}


@dataclass(frozen=True, slots=True)
class TurnMappingAccess:
    """Claim-bound persistence capability for a canonical mapping assertion."""

    settle: Callable[[ToolWalIdentity, Any, str | None, str | None], dict[str, Any]]


async def submit_turn_mapping(call: ToolCall) -> dict[str, Any]:
    """Use only the configured connection identity; mapping never queries it."""
    context, identity = call.context, call.identity
    if context is None:
        raise ValueError("mapping call has no claimed executor")
    access = context.capabilities.get(SUBMIT_SERVICE_MAPPING)
    if (not isinstance(access, TurnMappingAccess) or identity is None or identity.call_id != call.call_id
            or call.name != SUBMIT_SERVICE_MAPPING):
        raise ValueError("mapping call has no claimed executor")
    arguments = call.arguments
    source = arguments.get("source") if isinstance(arguments, dict) else None
    connection_id = context.connections.get(source) if isinstance(source, str) else None
    rejection = None
    if call.state is CallState.FAILED or any(not arguments[key].strip() or "\x00" in arguments[key]
                                            for key in arguments):
        rejection = "invalid_service_mapping_arguments"
    elif connection_id is None:
        rejection = "service_mapping_source_unavailable"
    return await asyncio.to_thread(access.settle, identity, arguments, connection_id, rejection)


def mapping_rejected(code: str) -> dict[str, str]:
    return {"status": "rejected", "error_code": code}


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
            """SELECT e.investigation_id,e.source,e.target,e.query,e.completeness,e.connection_id,
                      c.tool_name,c.status AS call_status,c.arguments,c.result
                 FROM investigation_evidence e
                 JOIN investigation_tool_calls c ON c.id=e.tool_call_id
                    AND c.investigation_id=e.investigation_id
                WHERE e.id=%s FOR SHARE OF e,c""", (evidence_id,),
        ).fetchone()
        if row is None:
            raise ValueError("evidence is not persisted")
        if expected_investigation_id is not None:
            if row["investigation_id"] != expected_investigation_id:
                raise ValueError("evidence does not belong to the active investigation")
            # Production acquisitions store their actual connection and domain
            # outcome. A database-level success alone also covers late results
            # retained after cancellation, which were not usable by the Turn.
            result = row["result"]
            if (row["connection_id"] != connection_id or not isinstance(result, dict)
                    or result.get("status") != "success" or result.get("returned_after_cancel")):
                raise ValueError("evidence connection or acquisition outcome mismatch")
        source_value = row["source"]
        target = row["target"]
        tool_name = row["tool_name"]
        family = ("tempo" if tool_name and tool_name.startswith("tempo_") else
                  "prometheus" if tool_name and tool_name.startswith("prometheus_") else
                  "loki" if tool_name and tool_name.startswith("loki_") else None)
        arguments = row["arguments"]
        if isinstance(arguments, str):
            try:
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

    return insert_mapping_version(
        conn, service=service, connection_id=connection_id, scope=scope,
        source=source, query_identifier=query_identifier, status=status,
        evidence_id=evidence_id, uncertainty=uncertainty, evidence_fields=evidence_fields,
    )


def insert_mapping_version(
    conn: Any, *, service: str, connection_id: str, scope: str | None,
    source: str, query_identifier: str, status: str, evidence_id: UUID | None,
    uncertainty: str, evidence_fields: tuple[Any, ...],
    evidence_turn_id: UUID | None = None, turn_topology_batch_id: UUID | None = None,
    observation_step_seq: int | None = None,
) -> UUID:
    """Allocate and insert a version with already validated provenance."""
    if turn_topology_batch_id is not None and (status != "candidate" or evidence_turn_id is None):
        raise ValueError("Turn topology requires candidate provenance")
    # Serialize each service/connection/scope using the established lock key.
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                 (f"{connection_id}:{scope or ''}:{service}",))
    row = conn.execute(
        "SELECT COALESCE(MAX(version),0)+1 AS next_version FROM service_mapping_versions "
        "WHERE connection_id=%s AND scope IS NOT DISTINCT FROM %s AND service=%s "
        "AND (turn_topology_batch_id IS NOT NULL)=%s",
        (connection_id, scope, service, turn_topology_batch_id is not None),
    ).fetchone()
    next_version = row["next_version"] if hasattr(row, "keys") else row[0]
    identifier = uuid4()
    conn.execute(
        """INSERT INTO service_mapping_versions
           (id,service,connection_id,scope,source,query_identifier,status,evidence_id,
            evidence_source,evidence_target,evidence_scope,evidence_investigation_id,uncertainty,version,
            evidence_turn_id,turn_topology_batch_id,observation_step_seq)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (identifier, service, connection_id, scope, source, query_identifier, status,
         evidence_id, *evidence_fields, uncertainty, next_version, evidence_turn_id, turn_topology_batch_id,
         observation_step_seq),
    )
    return identifier


def save_admitted_mapping(
    pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, worker_run_id: UUID,
    model_round: int, call: ToolCall,
) -> dict[str, Any]:
    """Execute the retained Investigation-owned control call without any source I/O."""
    # Reuse the legacy tool receipt contract, not a mapping history lookup: the
    # exact same logical call may be resumed after the write and before its checkpoint.
    from faultlens.investigations import _saved_tool_result

    arguments = call.arguments
    required = tuple(SUBMIT_SERVICE_MAPPING_TOOL["function"]["parameters"]["required"])
    if any(not arguments[key].strip() for key in required):
        raise ModelFailure("invalid_service_mapping_arguments")
    with pool.connection() as conn:
        owner = conn.execute(
            "SELECT i.id FROM investigations i JOIN worker_runs w ON w.id=i.worker_run_id "
            "WHERE i.id=%s AND i.job_id=%s AND i.worker_run_id=%s AND i.model_round=%s "
            "AND i.status='running' AND i.pending_tool_call->'tool_calls'->0->>'id'=%s "
            "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF i FOR SHARE OF w",
            (investigation_id, job_id, worker_run_id, model_round, call.call_id),
        ).fetchone()
        if owner is None:
            raise ValueError("mapping call no longer owns the investigation")
        admitted = conn.execute(
            "SELECT 1 FROM investigation_tool_lifecycle WHERE investigation_id=%s AND model_round=%s "
            "AND call_id=%s AND tool_name=%s AND arguments=%s AND state='running'",
            (investigation_id, model_round, call.call_id, call.name, Jsonb(arguments)),
        ).fetchone()
        if admitted is None or call.name != "submit_service_mapping":
            raise ValueError("mapping call identity does not match the admitted call")
        previous = _saved_tool_result(conn, investigation_id, model_round, call.call_id, call.name, arguments)
        if previous is not None:
            return previous
        source = arguments["source"]
        connection_id = call.context.connections.get(source) if call.context is not None else None
        if not isinstance(connection_id, str) or not connection_id:
            raise ModelFailure("service_mapping_source_unavailable")
        try:
            evidence_id = UUID(arguments["evidence_id"]) if "evidence_id" in arguments else None
        except ValueError as exc:
            raise ModelFailure("invalid_service_mapping_arguments") from exc
        try:
            mapping_id = append_mapping(
                conn, service=arguments["service"], connection_id=connection_id, scope=None,
                source=source, query_identifier=arguments["query_identifier"], status=arguments["status"],
                evidence_id=evidence_id, uncertainty=arguments["uncertainty"],
                expected_investigation_id=investigation_id,
            )
        except ValueError:
            result = {"status": "rejected", "reason": "evidence or mapping validation failed"}
        else:
            result = {"status": "saved", "mapping_id": str(mapping_id), "mapping_status": arguments["status"],
                      "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}
        encode_tool_result(result)
        conn.execute(
            "INSERT INTO investigation_tool_calls(id,investigation_id,model_round,call_id,tool_name,arguments,status,result) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
            (uuid4(), investigation_id, model_round, call.call_id, call.name, Jsonb(arguments),
             "succeeded" if result["status"] == "saved" else "failed", Jsonb(result)),
        )
    return result


def list_mappings(conn: Any, *, connection_id: str, scope: str | None,
                  limit: int = 100) -> list[dict[str, Any]]:
    if not 1 <= limit <= 1000:
        raise ValueError("invalid mapping limit")
    rows = conn.execute(
        """SELECT m.id,m.service,m.connection_id,m.scope,m.source,m.query_identifier,m.status,m.evidence_id,
                  m.evidence_source,m.evidence_target,m.evidence_scope,m.evidence_investigation_id,
                  m.observed_at,m.uncertainty,m.version,m.recorded_at,m.evidence_turn_id
           FROM service_mapping_versions m WHERE connection_id=%s AND scope IS NOT DISTINCT FROM %s
           AND m.turn_topology_batch_id IS NULL ORDER BY recorded_at DESC,id LIMIT %s""",
        (connection_id, scope, limit),
    ).fetchall()
    return [dict(row) for row in rows]


def tool_declarations():
    """Publish mapping submission without moving evidence/business validation."""
    from faultlens.tool_registry import AgentTool

    return (AgentTool("submit_service_mapping", SUBMIT_SERVICE_MAPPING_TOOL, save_admitted_mapping, "service_mappings"),)
