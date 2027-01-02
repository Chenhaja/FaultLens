"""One bounded collect/parse/validate/append pipeline for all refresh triggers.

Manual/scheduled requests generate exact service selectors, never arbitrary queries
or connection URLs. Investigation refresh reuses persisted authorized tool evidence;
it neither repeats observations nor invents an environment from a question.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re
from typing import Any, Iterator, Literal
from uuid import UUID, uuid4

from psycopg import connect
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from faultlens.loki import LokiAdapter, LokiFailure
from faultlens.prometheus import PrometheusAdapter, PrometheusFailure
from faultlens.safety import SensitivePolicy, SensitiveFailure
from faultlens.service_mappings import append_mapping
from faultlens.tempo import TempoAdapter, TempoFailure
from faultlens.topology import _extract

Source = Literal["tempo", "prometheus", "loki"]
SOURCES = ("tempo", "prometheus", "loki")
MAX_ITEMS = 25
MAX_ACQUIRED = 32
_LEGACY_REFRESH_STATES = {"running", "waiting_user", "completed_conclusive", "completed_inconclusive"}


@dataclass(frozen=True)
class LegacyObservationBatch:
    """Identity of an observation batch, not an authority to acquire new material."""

    investigation_id: UUID
    job_id: int
    worker_run_id: UUID
    model_round: int
    acquisitions: tuple[tuple[Source, str], ...]

    @property
    def operation_key(self) -> str:
        # Keep the original idempotency identity, including model order.
        return json.dumps([[self.model_round, call_id] for _, call_id in self.acquisitions])

    def require_owner(self, conn: Any, *, lock: bool = False) -> None:
        # The owned batch checkpoint advances model_round. Legacy completion
        # commits the report and terminal status atomically without clearing its
        # job/worker identity; cancel and recovery serialize on the same row.
        suffix = " FOR UPDATE OF i FOR SHARE OF w" if lock else ""
        state = conn.execute(
            "SELECT i.status FROM investigations i JOIN worker_runs w ON w.id=i.worker_run_id "
            "WHERE i.id=%s AND i.job_id=%s AND i.worker_run_id=%s AND i.model_round>%s "
            "AND w.exited_at IS NULL AND w.reconciled_at IS NULL" + suffix,
            (self.investigation_id, self.job_id, self.worker_run_id, self.model_round),
        ).fetchone()
        if state is None or state["status"] not in _LEGACY_REFRESH_STATES:
            raise ValueError("saved batch no longer has an eligible legacy owner")


@dataclass(frozen=True)
class RefreshRequest:
    trigger: str
    scope: str | None
    target: str | None
    sources: tuple[str, ...]
    start: datetime | None
    end: datetime | None
    limit: int = 20


def _text(value: Any, name: str, maximum: int) -> None:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum or "\x00" in value:
        raise ValueError(f"explicit bounded {name} required")


def _validate(request: RefreshRequest, acquired: list[dict[str, Any]] | None) -> None:
    if request.trigger not in ({"manual", "scheduled"} if acquired is None else {"investigation"}):
        raise ValueError("invalid refresh trigger")
    if not request.sources or len(request.sources) > 3 or len(set(request.sources)) != len(request.sources) or any(source not in SOURCES for source in request.sources):
        raise ValueError("one to three distinct supported sources required")
    if isinstance(request.limit, bool) or not isinstance(request.limit, int) or not 1 <= request.limit <= MAX_ITEMS:
        raise ValueError("refresh item limit exceeded")
    if acquired is not None:
        if not 1 <= len(acquired) <= MAX_ACQUIRED:
            raise ValueError("bounded investigation acquisitions required")
        if any(not isinstance(item, dict) or set(item) != {"source", "call_id", "model_round"}
               or item["source"] not in request.sources or not isinstance(item["call_id"], str)
               or not item["call_id"] or type(item["model_round"]) is not int or item["model_round"] < 1
               for item in acquired):
            raise ValueError("invalid owned investigation acquisition")
        return
    _text(request.scope, "scope", 200)
    _text(request.target, "service target", 200)
    if not re.fullmatch(r"[\w.:-]+", request.target or "", flags=re.ASCII):
        raise ValueError("invalid service target")
    start, end = request.start, request.end
    if (not isinstance(start, datetime) or not isinstance(end, datetime)
            or start.tzinfo is None or end.tzinfo is None
            or start.utcoffset() is None or end.utcoffset() is None
            or end <= start or (end-start).total_seconds() > 86400):
        raise ValueError("timezone-aware refresh window of at most 24 hours required")


def _adapter(settings: Any, source: str) -> Any:
    prefix = "tempo" if source == "tempo" else source
    kwargs = dict(timeout_seconds=getattr(settings, prefix + "_timeout"),
                  max_response_bytes=getattr(settings, prefix + "_max_response"),
                  username=getattr(settings, prefix + "_username"),
                  password=getattr(settings, prefix + "_password"),
                  bearer_token=getattr(settings, prefix + "_bearer_token"),
                  allow_egress=settings.allow_egress,
                  allow_insecure_monitoring_http=settings.allow_insecure_monitoring_http)
    if source == "tempo":
        return TempoAdapter(settings.tempo_url, max_traces=settings.tempo_max_traces, **kwargs)
    if source == "prometheus":
        return PrometheusAdapter(settings.prometheus_url, max_points=settings.prometheus_max_points, **kwargs)
    return LokiAdapter(settings.loki_url, max_entries=settings.loki_max_entries,
                       max_points=settings.loki_max_points, **kwargs)


def _error(exc: Exception) -> str:
    # Never store arbitrary exceptions containing credentials, request URLs or data.
    if isinstance(exc, (TempoFailure, PrometheusFailure, LokiFailure)):
        return exc.code
    return "sensitive_processing_failed" if isinstance(exc, SensitiveFailure) else "invalid_observation"


def _snapshot(policy: SensitivePolicy, raw: Any, *, kind: str, query: str | None,
              target: str, start: datetime | None, end: datetime | None,
              investigation_evidence_id: UUID | None = None) -> dict[str, Any]:
    safe, count = policy.process(raw)
    if not isinstance(safe, dict) or not isinstance(safe.get("data"), (dict, list)):
        raise ValueError("invalid observation envelope")
    warnings = list(safe.get("warnings", []))
    if safe.get("truncated"):
        warnings.append("result_limit_reached")
    completeness = "partial" if warnings or safe.get("completeness") == "truncated" else "complete"
    return dict(id=uuid4(), kind=kind, query=query, target=target, start=start, end=end,
                value=safe, warnings=warnings, completeness=completeness,
                sensitive_processed=count > 0, investigation_evidence_id=investigation_evidence_id)


def _collect(settings: Any, policy: SensitivePolicy, request: RefreshRequest, source: str) -> dict[str, Any]:
    connection = getattr(settings, source + "_url")
    outcome: dict[str, Any] = dict(source=source, connection_id=connection, items=[], errors=[])
    if not connection:
        return dict(outcome, status="unavailable", errors=["source_not_configured"])
    try:
        adapter = _adapter(settings, source)
        selector = '{service_name=' + json.dumps(request.target) + '}'
        if source == "tempo":
            query = '{ resource.service.name = ' + json.dumps(request.target) + ' }'
            limit = min(request.limit, settings.tempo_max_traces)
            raw = adapter.search(query, request.start, request.end, limit=limit)
            search = _snapshot(policy, raw, kind="search", query=query, target="search", start=request.start, end=request.end)
            if search["warnings"]:
                outcome["errors"].append("incomplete_observation")
            traces = search["value"]["data"].get("traces")
            if not isinstance(traces, list):
                raise ValueError("invalid search result")
            if len(traces) > limit:
                search["warnings"].append("result_limit_reached")
                search["completeness"] = "partial"
            outcome["items"].append(search)
            for trace in traces[:limit]:
                try:
                    trace_id = trace.get("traceID") or trace.get("traceId")
                    if not isinstance(trace_id, str) or not trace_id:
                        raise ValueError("invalid trace identifier")
                    item = _snapshot(policy, adapter.trace(trace_id), kind="trace", query=query,
                                     target="trace:" + trace_id, start=request.start, end=request.end)
                    item["warnings"] = list(dict.fromkeys([*item["warnings"], *search["warnings"]]))
                    if item["warnings"]:
                        item["completeness"] = "partial"
                    outcome["items"].append(item)
                except (TempoFailure, ValueError, TypeError, KeyError) as exc:
                    outcome["errors"].append(_error(exc))
        elif source == "prometheus":
            raw = adapter.series([selector], start=request.start, end=request.end)
            item = _snapshot(policy, raw, kind="series", query=selector, target="series", start=request.start, end=request.end)
            if not isinstance(item["value"]["data"], list):
                raise ValueError("invalid series result")
            outcome["items"].append(item)
        else:
            raw = adapter.query_logs(selector, request.start, request.end, limit=min(request.limit, settings.loki_max_entries))
            outcome["items"].append(_snapshot(policy, raw, kind="logs", query=selector, target="logs", start=request.start, end=request.end))
    except (TempoFailure, PrometheusFailure, LokiFailure, ValueError, TypeError, KeyError) as exc:
        outcome["errors"].append(_error(exc))
    return outcome


def _acquired(pool: Any, settings: Any, policy: SensitivePolicy, request: RefreshRequest,
              acquisitions: list[dict[str, Any]], investigation_id: UUID,
              *, batch: LegacyObservationBatch | None = None) -> list[dict[str, Any]]:
    outcomes = {source: dict(source=source, connection_id=getattr(settings, source + "_url"), items=[], errors=[] if getattr(settings, source + "_url") else ["source_not_configured"], status=None if getattr(settings, source + "_url") else "unavailable") for source in request.sources}
    for outcome in outcomes.values():
        if outcome["status"] is None:
            outcome["errors"].append("no_acquisition")
    with pool.connection() as conn:
        if batch is not None:
            batch.require_owner(conn)
        for acquisition in acquisitions:
            source = acquisition["source"]
            if source not in outcomes:
                raise ValueError("acquisition source outside refresh request")
            outcome = outcomes[source]
            if "no_acquisition" in outcome["errors"]:
                outcome["errors"].remove("no_acquisition")
            if not outcome["connection_id"]:
                outcome.update(status="unavailable", errors=["source_not_configured"])
                continue
            # Read the authoritative saved call, not Agent-supplied payloads or edges.
            call = conn.execute("SELECT id,tool_name,status,result,arguments FROM investigation_tool_calls WHERE investigation_id=%s AND model_round=%s AND call_id=%s",
                                (investigation_id, acquisition["model_round"], acquisition["call_id"])).fetchone()
            if (call is None or not isinstance(call["tool_name"], str)
                    or not call["tool_name"].startswith(source + "_")
                    or call["tool_name"].endswith("_read_evidence")):
                raise ValueError("refresh requires owned source tool evidence")
            result = call["result"]
            if result.get("returned_after_cancel") or result.get("used_for_analysis") is False or result.get("status") == "cancelled":
                raise ValueError("refresh cannot use an observation excluded by cancellation")
            if call["status"] != "succeeded" or result.get("status") != "success":
                outcome["errors"].append(result.get("error_code", "observation_failed"))
                continue
            rows = conn.execute(
                "SELECT * FROM investigation_evidence WHERE investigation_id=%s AND tool_call_id=%s AND source=%s ORDER BY id LIMIT %s",
                (investigation_id, call["id"], source, request.limit),
            ).fetchall()
            if not rows:
                outcome["errors"].append("saved_evidence_unavailable")
            for row in rows:
                if row["connection_id"] is None or row["connection_id"] != outcome["connection_id"]:
                    outcome["errors"].append("connection_no_longer_authorized")
                    continue
                kind = "trace" if call["tool_name"] == "tempo_read_trace" else "series" if call["tool_name"] == "prometheus_discover" and row["target"] == "series" else "logs" if call["tool_name"] == "loki_query_logs" else "other"
                start, end = row["observed_start"], row["observed_end"]
                if (start is None or end is None) and source == "tempo" and kind == "trace":
                    _, _, start, end = _extract(row["value"], str(row["target"])[6:])
                if (start is None or end is None) and isinstance(call["arguments"], dict):
                    from faultlens.investigations import _parse_time
                    try:
                        start = _parse_time(call["arguments"].get("start"))
                        end = _parse_time(call["arguments"].get("end"))
                    except ValueError:
                        start = end = None
                if (not isinstance(start, datetime) or not isinstance(end, datetime)
                        or start.tzinfo is None or end.tzinfo is None
                        or start.utcoffset() is None or end.utcoffset() is None
                        or end <= start or (end - start).total_seconds() > 86400):
                    outcome["errors"].append("observation_window_unavailable_or_unbounded")
                    continue
                try:
                    item = _snapshot(policy, row["value"], kind=kind, query=row["query"], target=row["target"],
                                     start=start, end=end, investigation_evidence_id=row["id"])
                except (SensitiveFailure, ValueError, TypeError, KeyError) as exc:
                    outcome["errors"].append(_error(exc))
                    continue
                item["completeness"] = row["completeness"]
                item["warnings"] = list(dict.fromkeys([*item["warnings"], *row["warnings"]]))
                outcome["items"].append(item)
    return list(outcomes.values())


def _parse(item: dict[str, Any], source: str, request: RefreshRequest) -> None:
    """Mechanically derive only candidates; identifier presence is not identity proof."""
    value = item["value"]
    services: set[str] = set()
    if item["kind"] == "trace":
        trace_id = item["target"][6:]
        edges, limitations, start, end = _extract(value, trace_id)
        if any(reason in limitations for reason in ("missing_trace_spans", "ambiguous_span_identity", "unresolved_endpoint")):
            item["completeness"] = "partial"
        span_times: dict[str, tuple[datetime, datetime]] = {}
        for batch in value.get("data", {}).get("batches", []):
            for group in batch.get("scopeSpans", batch.get("instrumentationLibrarySpans", [])):
                for span in group.get("spans", []):
                    try:
                        span_times[span["spanId"]] = (
                            datetime.fromtimestamp(int(span["startTimeUnixNano"]) / 1_000_000_000, timezone.utc),
                            datetime.fromtimestamp(int(span["endTimeUnixNano"]) / 1_000_000_000, timezone.utc))
                    except (KeyError, TypeError, ValueError, OverflowError):
                        continue
        if request.start is not None and request.end is not None:
            clipped = []
            for edge in edges:
                caller, callee = span_times.get(edge["caller_span_id"]), span_times.get(edge["callee_span_id"])
                if caller is None or callee is None:
                    limitations.append("edge_window_unproven")
                    item["completeness"] = "partial"
                    continue
                edge_start, edge_end = min(caller[0], callee[0]), max(caller[1], callee[1])
                if edge_end <= request.start or edge_start >= request.end:
                    continue
                edge["observed_start"] = max(edge_start, request.start).isoformat()
                edge["observed_end"] = min(edge_end, request.end).isoformat()
                if edge_start < request.start or edge_end > request.end:
                    item["completeness"] = "partial"
                    limitations.append("edge_window_clipped")
                clipped.append(edge)
            edges = clipped
            if start is not None and end is not None:
                start, end = max(start, request.start), min(end, request.end)
        if request.target:
            edges = [edge for edge in edges if request.target in (edge["caller"], edge["callee"])]
        if request.scope is None:
            limitations.append("unknown_scope")
        item.update(edges=edges, limitations=list(dict.fromkeys([*limitations, *item["warnings"]])), trace_id=trace_id,
                    trace_start=start, trace_end=end)
        for batch in value.get("data", {}).get("batches", []):
            for attribute in batch.get("resource", {}).get("attributes", []):
                if attribute.get("key") == "service.name":
                    service = attribute.get("value", {}).get("stringValue")
                    if isinstance(service, str):
                        services.add(service)
    elif source == "prometheus" and item["kind"] == "series":
        for labels in value["data"][:request.limit]:
            if isinstance(labels, dict) and isinstance(labels.get("service_name"), str):
                services.add(labels["service_name"])
    elif source == "loki" and item["kind"] == "logs":
        for stream in value["data"].get("result", [])[:request.limit]:
            service = stream.get("stream", {}).get("service_name")
            if isinstance(service, str):
                services.add(service)
    item["services"] = sorted(service for service in services if service.strip() and len(service) <= 200
                              and (request.target is None or service == request.target))[:request.limit]


def _keep_available_evidence(conn: Any, batch: LegacyObservationBatch, outcomes: list[dict[str, Any]]) -> None:
    # Retention may have removed snapshots during parsing. Lock only their IDs
    # through append; do not create a new retained copy from retired evidence.
    ids = [item["investigation_evidence_id"] for outcome in outcomes for item in outcome["items"]]
    if not ids:
        return
    available = {row["id"] for row in conn.execute(
        "SELECT id FROM investigation_evidence WHERE investigation_id=%s AND id=ANY(%s) FOR KEY SHARE",
        (batch.investigation_id, ids),
    ).fetchall()}
    for outcome in outcomes:
        items = outcome["items"]
        outcome["items"] = [item for item in items if item["investigation_evidence_id"] in available]
        if len(items) != len(outcome["items"]):
            outcome["errors"].append("saved_evidence_unavailable")


def _summarize(outcomes: list[dict[str, Any]], run_id: UUID) -> dict[str, Any]:
    for outcome in outcomes:
        parsed = outcome["items"]
        incomplete = any(item["completeness"] not in {"complete", "empty"} or item["warnings"] for item in parsed)
        errors = list(dict.fromkeys(outcome["errors"]))
        if incomplete and "incomplete_observation" not in errors:
            errors.append("incomplete_observation")
        outcome["error"] = ";".join(errors)[:1000] if errors else None
        outcome["status"] = outcome.get("status") or (("partial" if parsed else "failed") if errors else "succeeded")
    states = [outcome["status"] for outcome in outcomes]
    status = "succeeded" if all(state == "succeeded" for state in states) else "partial" if any(outcome["items"] or outcome["status"] == "succeeded" for outcome in outcomes) else "failed"
    return {"id": str(run_id), "status": status, "sources": {outcome["source"]: {
        "status": outcome["status"], "error": outcome["error"],
        "evidence_ids": [str(item["id"]) for item in outcome["items"]],
        "observations": sum("edges" in item for item in outcome["items"]),
        "mappings": sum(len(item["services"]) for item in outcome["items"]),
    } for outcome in outcomes}}


def _append(pool: Any, request: RefreshRequest, outcomes: list[dict[str, Any]], *,
            batch: LegacyObservationBatch | None = None) -> dict[str, Any]:
    run_id = uuid4()
    for outcome in outcomes:
        parsed = []
        for item in outcome["items"]:
            try:
                _parse(item, outcome["source"], request)
                parsed.append(item)
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
                outcome["errors"].append(_error(exc))
        outcome["items"] = parsed
    investigation_id = batch.investigation_id if batch is not None else None
    operation_key = batch.operation_key if batch is not None else None
    with pool.connection() as conn:
        with conn.transaction():
            if batch is not None:
                conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (str(investigation_id) + ":" + str(operation_key),))
                # Do not hold the report/cancel gate while waiting on another
                # refresh. Once locked, limit waits on derived table writes.
                conn.execute("SET LOCAL lock_timeout = '100ms'")
                batch.require_owner(conn, lock=True)
                prior = conn.execute("SELECT result FROM service_mapping_refreshes WHERE investigation_id=%s AND operation_key=%s", (investigation_id, operation_key)).fetchone()
                if prior is not None:
                    return dict(prior["result"])
                _keep_available_evidence(conn, batch, outcomes)
            result = _summarize(outcomes, run_id)
            conn.execute("INSERT INTO service_mapping_refreshes(id,connection_id,scope,trigger,target,observed_start,observed_end,status,result,investigation_id,operation_key) VALUES (%s,'configured_sources',%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                         (run_id, request.scope, request.trigger, request.target, request.start, request.end, result["status"], Jsonb(result), investigation_id, operation_key))
            for outcome in outcomes:
                source, connection = outcome["source"], outcome["connection_id"]
                conn.execute("INSERT INTO service_mapping_refresh_sources(refresh_id,source,connection_id,status,error) VALUES (%s,%s,%s,%s,%s)",
                             (run_id, source, connection, outcome["status"], outcome["error"]))
                for item in outcome["items"]:
                    conn.execute("INSERT INTO topology_refresh_evidence(id,refresh_id,source,connection_id,scope,target,query,observed_start,observed_end,completeness,value,warnings,sensitive_processed,investigation_evidence_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                 (item["id"], run_id, source, connection, request.scope, item["target"], item["query"], item["start"], item["end"], item["completeness"], Jsonb(item["value"]), Jsonb(item["warnings"]), item["sensitive_processed"], item["investigation_evidence_id"]))
                    if "edges" in item:
                        conn.execute("INSERT INTO topology_observations(id,evidence_id,investigation_id,connection_id,scope,source,trace_id,observed_start,observed_end,completeness,trigger,reason,edges,limitations) VALUES (%s,%s,%s,%s,%s,'tempo',%s,%s,%s,%s,%s,%s,%s,%s)",
                                     (uuid4(), item["investigation_evidence_id"] or item["id"], investigation_id, connection, request.scope, item["trace_id"], item["trace_start"], item["trace_end"], item["completeness"], request.trigger, "bounded refresh " + str(run_id), Jsonb(item["edges"]), Jsonb(item["limitations"])))
                    for service in item["services"]:
                        append_mapping(conn, service=service, connection_id=connection, scope=request.scope, source=source,
                                       query_identifier=item["query"] or item["target"], status="candidate",
                                       evidence_id=item["investigation_evidence_id"] or item["id"],
                                       uncertainty="Identifier observed in saved refresh evidence; service identity not verified. Refresh " + str(run_id))
    return result


def refresh(pool: Any, settings: Any, request: RefreshRequest) -> dict[str, Any]:
    """Collect for an explicit manual/scheduled refresh, never for a legacy batch."""
    _validate(request, None)
    policy = SensitivePolicy(settings)
    return _append(pool, request, [_collect(settings, policy, request, source) for source in request.sources])


class _RefreshDatabase:
    """Use one short-lived connection, outside the foreground Worker pool."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    @contextmanager
    def connection(self) -> Iterator[Any]:
        with connect(self.dsn, connect_timeout=3, row_factory=dict_row) as conn:
            conn.execute("SET LOCAL statement_timeout = '10s'")
            yield conn


def refresh_legacy_batch(settings: Any, batch: LegacyObservationBatch) -> dict[str, Any]:
    """Derive topology from committed, connection-scoped snapshots; no upstream I/O."""
    request = RefreshRequest("investigation", None, None,
                             tuple(dict.fromkeys(source for source, _ in batch.acquisitions)), None, None)
    acquired = [{"source": source, "call_id": call_id, "model_round": batch.model_round}
                for source, call_id in batch.acquisitions]
    _validate(request, acquired)
    pool = _RefreshDatabase(settings.dsn)
    outcomes = _acquired(pool, settings, SensitivePolicy(settings), request, acquired,
                         batch.investigation_id, batch=batch)
    return _append(pool, request, outcomes, batch=batch)


def _authorization(settings: Any) -> tuple[Any, ...]:
    return tuple(getattr(settings, source + "_url") for source in SOURCES)


_AUTHORIZED_RUN = """NOT EXISTS (SELECT 1 FROM service_mapping_refresh_sources s WHERE s.refresh_id=r.id
    AND s.connection_id IS NOT NULL AND s.connection_id IS DISTINCT FROM
    CASE s.source WHEN 'tempo' THEN %s WHEN 'prometheus' THEN %s WHEN 'loki' THEN %s END)"""


def list_refresh_results(pool: Any, settings: Any, *, scope: str | None = None, target: str | None = None,
                         investigation_id: UUID | None = None, limit: int = 50) -> list[dict[str, Any]]:
    if investigation_id is None:
        _text(scope, "scope", 200)
        _text(target, "target", 200)
        identity_sql = "r.scope=%s AND r.target=%s"
        identity: tuple[Any, ...] = (scope, target)
    else:
        identity_sql = "r.investigation_id=%s"
        identity = (investigation_id,)
    if isinstance(limit, bool) or not 1 <= limit <= 200:
        raise ValueError("invalid refresh result limit")
    with pool.connection() as conn:
        rows = conn.execute("SELECT r.id,r.scope,r.target,r.trigger,r.status,r.result,r.started_at,r.recorded_at FROM service_mapping_refreshes r WHERE " + identity_sql + " AND " + _AUTHORIZED_RUN + " ORDER BY r.recorded_at DESC,r.id LIMIT %s",
                            (*identity, *_authorization(settings), limit)).fetchall()
    return [dict(row) for row in rows]


def read_refresh_evidence(pool: Any, settings: Any, run_id: UUID, evidence_id: UUID) -> dict[str, Any] | None:
    with pool.connection() as conn:
        row = conn.execute("SELECT e.* FROM topology_refresh_evidence e JOIN service_mapping_refreshes r ON r.id=e.refresh_id WHERE e.refresh_id=%s AND e.id=%s AND " + _AUTHORIZED_RUN,
                           (run_id, evidence_id, *_authorization(settings))).fetchone()
    return dict(row) if row else None
