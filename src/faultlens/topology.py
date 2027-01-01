"""Append/query service-level Trace observations, never an authoritative graph.

Callers supply a stable data-source connection identity and an explicit scope (or
None for unknown). This module grants no query or probe authorization. Evidence
is read from the saved, sensitive-processed snapshot, not caller-provided edges.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb


def append_trace_observation(conn: Any, evidence_id: UUID, *, connection_id: str,
                             scope: str | None, trigger: str, reason: str) -> UUID:
    """Append one observation in the caller's transaction from saved Trace evidence."""
    if not connection_id.strip() or not reason.strip() or trigger not in {"investigation", "scheduled", "manual"}:
        raise ValueError("invalid topology provenance")
    if scope is not None and not scope.strip():
        raise ValueError("scope must be explicit or unknown")
    evidence = conn.execute("SELECT e.*,c.tool_name FROM investigation_evidence e JOIN investigation_tool_calls c ON c.id=e.tool_call_id AND c.investigation_id=e.investigation_id WHERE e.id=%s", (evidence_id,)).fetchone()
    if evidence is None or evidence["source"] != "tempo" or evidence["tool_name"] != "tempo_read_trace" or not evidence["target"].startswith("trace:"):
        raise ValueError("saved Trace evidence required")
    trace_id = evidence["target"][6:]
    edges, limitations, start, end = _extract(evidence["value"], trace_id)
    if evidence["completeness"] != "complete":
        limitations.append("trace_" + evidence["completeness"])
    limitations.extend(evidence["warnings"])
    if scope is None:
        limitations.append("unknown_scope")
    identifier = uuid4()
    conn.execute(
        "INSERT INTO topology_observations(id,evidence_id,investigation_id,connection_id,scope,source,trace_id,observed_start,observed_end,completeness,trigger,reason,edges,limitations) "
        "VALUES (%s,%s,%s,%s,%s,'tempo',%s,%s,%s,%s,%s,%s,%s,%s)",
        (identifier, evidence_id, evidence["investigation_id"], connection_id, scope, trace_id,
         start, end, evidence["completeness"], trigger, reason, Jsonb(edges), Jsonb(list(dict.fromkeys(limitations)))))
    return identifier


def query_observations(conn: Any, *, connection_id: str, scope: str | None, limit: int = 100,
                       passive_only: bool = False) -> list[dict[str, Any]]:
    """Return bounded history in exactly one scope; empty results mean unknown."""
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
        raise ValueError("invalid topology query limit")
    rows = conn.execute(
        "SELECT o.id,o.evidence_id,o.investigation_id,o.connection_id,o.scope,o.source,o.trace_id,"
        "o.observed_start,o.observed_end,o.completeness,o.trigger,o.reason,o.edges,o.limitations,o.recorded_at, "
        "(EXISTS(SELECT 1 FROM investigation_evidence e WHERE e.id=o.evidence_id) "
        "OR EXISTS(SELECT 1 FROM topology_refresh_evidence r WHERE r.id=o.evidence_id)) AS evidence_available "
        "FROM topology_observations o WHERE connection_id=%s AND scope IS NOT DISTINCT FROM %s "
        "AND o.turn_topology_batch_id IS NULL "
        "AND (NOT %s OR o.trigger IN ('scheduled','manual')) "
        "ORDER BY recorded_at DESC,id LIMIT %s", (connection_id, scope, passive_only, limit)).fetchall()
    return [dict(row, absence="unknown") for row in rows]


def _extract(value: dict[str, Any], trace_id: str) -> tuple[list[dict[str, str]], list[str], datetime | None, datetime | None]:
    spans: dict[str, tuple[str | None, dict[str, Any]]] = {}
    times: list[datetime] = []
    ambiguous: set[str] = set()
    for batch in value.get("data", {}).get("batches", []):
        names = [a.get("value", {}).get("stringValue") for a in batch.get("resource", {}).get("attributes", []) if a.get("key") == "service.name"]
        service = names[0] if len(names) == 1 and isinstance(names[0], str) and names[0].strip() else None
        for group in batch.get("scopeSpans", batch.get("instrumentationLibrarySpans", [])):
            for span in group.get("spans", []):
                if span.get("spanId"):
                    sid = span["spanId"]
                    if span.get("traceId") != trace_id:
                        ambiguous.add(sid)
                    elif sid in spans:
                        ambiguous.add(sid)
                    else:
                        spans[sid] = (service, span)
                for key in ("startTimeUnixNano", "endTimeUnixNano"):
                    if str(span.get(key, "")).isdigit():
                        times.append(datetime.fromtimestamp(int(span[key]) / 1_000_000_000, timezone.utc))
    edges: list[dict[str, str]] = []
    limitations = ["sampled_trace_not_complete_topology"]
    for sid, (callee, span) in spans.items():
        parent_id = span.get("parentSpanId")
        if not parent_id:
            continue
        parent = spans.get(parent_id)
        if parent_id in ambiguous or sid in ambiguous:
            limitations.append("ambiguous_span_identity")
            continue
        if parent is None or not callee or not parent[0]:
            limitations.append("unresolved_endpoint")
            continue
        caller = parent[0]
        if caller != callee:
            edges.append({"caller": caller, "callee": callee, "trace_id": trace_id,
                          "caller_span_id": parent_id, "callee_span_id": sid})
    if not spans:
        limitations.append("missing_trace_spans")
    return edges, limitations, min(times) if times else None, max(times) if times else None
