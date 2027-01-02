"""Bounded topology derivation from accepted, already committed Turn observations."""
from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from faultlens.refresh import RefreshRequest, _parse
from faultlens.tool_pipeline import CallState, PipelineResult, ToolBatchIdentity, encode_tool_result
from faultlens.tools.observation import ObservationSnapshot

MAX_CALLS = 32
MAX_EVIDENCE_BYTES = 256 * 1024
MAX_ITEMS = 12
MAX_DERIVED_WRITES = 32
_MAX_WINDOW = timedelta(days=1)
_TOOLS = {
    "tempo_read_trace": "tempo", "tempo_search": "tempo",
    "prometheus_query": "prometheus", "prometheus_discover": "prometheus",
    "loki_query_logs": "loki", "loki_discover": "loki",
}
_SERVICE = re.compile(r"[A-Za-z0-9_.:-]{1,200}\Z")
_TRACE = re.compile(r"[A-Za-z0-9-]{1,128}\Z")


@dataclass(frozen=True, slots=True)
class Acquisition:
    evidence_id: UUID | None
    call_id: str = field(repr=False)
    tool: str
    source: str
    connection: str = field(repr=False)
    step_seq: int | None = None
    live_value: Mapping[str, Any] | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class TurnTopologyBatch:
    conversation_id: UUID
    turn_id: UUID
    model_turn: int
    attempt_id: UUID
    worker_run_id: UUID
    selected_investigation_id: UUID | None
    operation_key: str
    acquisitions: tuple[Acquisition, ...]
    display_independent: bool = False

    @classmethod
    def from_accepted_results(
        cls, identity: ToolBatchIdentity, batch: PipelineResult, *, attempt_id: UUID, worker_run_id: UUID,
        selected_investigation_id: UUID | None, connections: Mapping[str, str],
        display_independent: bool = False,
        live_observations: Mapping[tuple[str, str, int, str], ObservationSnapshot] | None = None,
    ) -> TurnTopologyBatch | None:
        if not 1 <= len(batch.calls) <= MAX_CALLS or identity.model_turn < 1:
            return None
        ids = tuple(call.call_id for call in batch.calls)
        if any(not isinstance(call_id, str) or not 1 <= len(call_id) <= 256 for call_id in ids) or len(set(ids)) != len(ids):
            return None
        acquisitions = []
        for index, call in enumerate(batch.calls):
            source = _TOOLS.get(call.name)
            if source is None or source not in connections or call.state is not CallState.COMPLETED:
                continue
            executed = call.identity  # In-memory dispatch identity, never a Tool WAL row.
            if (executed is None or executed.logical_key != (identity.conversation_id, identity.turn_id,
                    identity.model_turn, call.call_id) or executed.execution_fence != str(worker_run_id)
                    or executed.call_index != index):
                continue
            result = call.result
            if (not isinstance(result, dict) or result.get("status") != "success"
                    or result.get("completeness") not in {"complete", "partial"}
                    or result.get("requeried") is not True or result.get("returned_after_cancel")
                    or result.get("used_for_analysis") is False):
                continue
            if live_observations is not None:
                snapshot = live_observations.get(executed.logical_key)
                position = call.execution_identity
                if (snapshot is None or position is None
                        or (position.conversation_id, position.turn_id, position.attempt_id, position.worker_run_id,
                            position.call_id, position.call_index) != (identity.conversation_id, identity.turn_id,
                            str(attempt_id), str(worker_run_id), call.call_id, index)
                        or snapshot.source != source or snapshot.connection_id != connections[source]
                        or snapshot.result.get("status") != "success"
                        or snapshot.result.get("completeness") != result["completeness"]):
                    continue
                value = snapshot.result["data"]
                if len(encode_tool_result(value).encode()) > MAX_EVIDENCE_BYTES:
                    continue
                acquisitions.append(Acquisition(None, call.call_id, call.name, source, connections[source],
                    position.assistant_step_seq + index + 1, {
                        "value": value, "target": snapshot.target, "observed_start": snapshot.start,
                        "observed_end": snapshot.end, "observed_at": snapshot.observed_at,
                        "completeness": result["completeness"],
                    }))
                continue
            refs = result.get("evidence_ids")
            if not isinstance(refs, list) or len(refs) != 1 or not isinstance(refs[0], str):
                continue
            try:
                evidence_id = UUID(refs[0])
            except ValueError:
                continue
            acquisitions.append(Acquisition(evidence_id, call.call_id, call.name, source, connections[source]))
        if not acquisitions:
            return None
        key = hashlib.sha256(json.dumps(ids, separators=(",", ":")).encode("ascii")).hexdigest()
        return cls(UUID(identity.conversation_id), UUID(identity.turn_id), identity.model_turn, attempt_id,
                   worker_run_id, selected_investigation_id, key, tuple(acquisitions), display_independent)


@dataclass(frozen=True, slots=True)
class DerivedObservation:
    start: datetime
    end: datetime
    services: tuple[str, ...]
    trace_id: str | None = None
    edges: tuple[dict[str, str], ...] = ()
    completeness: str = "partial"
    limitations: tuple[str, ...] = ()


def derive(acquisition: Acquisition, row: Mapping[str, Any]) -> DerivedObservation | None:
    """Read identifiers/relationships only; never return a raw payload or query."""
    value = row["value"]
    target = row["target"]
    start, end = row["observed_start"], row["observed_end"]
    if not isinstance(value, dict):
        return None
    data = value.get("data")
    if acquisition.tool == "tempo_read_trace" and target.startswith("trace:"):
        return _trace(value, target[6:], row["completeness"])
    instant = False
    if acquisition.tool == "prometheus_query" and row["observed_at"] is not None:
        # Instant evidence may only carry the explicitly recorded sample time.
        # Never substitute dispatch time or reconstruct it from arbitrary values.
        at = row["observed_at"]
        if start not in (None, at) or end not in (None, at):
            return None
        start = end = at
        instant = True
    if not _window(start, end, instant=instant):
        return None
    labels: Iterator[Any]
    if acquisition.tool == "tempo_search" and target == "search" and isinstance(data, dict):
        labels = (row.get("rootServiceName") for row in _dicts(data.get("traces")))
    elif acquisition.tool == "prometheus_query" and target == "query" and isinstance(data, dict):
        if data.get("resultType") not in {"vector", "matrix"}:
            return None
        labels = (_label(row.get("metric")) for row in _dicts(data.get("result")))
    elif acquisition.tool == "prometheus_discover" and target == "series" and isinstance(data, list):
        labels = (_label(item) for item in _dicts(data))
    elif acquisition.tool == "loki_query_logs" and target == "logs" and isinstance(data, dict):
        if data.get("resultType") != "streams":
            return None
        labels = (_label(row.get("stream")) for row in _dicts(data.get("result")))
    elif acquisition.tool == "loki_discover" and target == "label_values:service_name" and isinstance(data, list):
        labels = iter(data[:MAX_ITEMS])
    else:
        return None
    services = tuple(sorted({service for service in labels if isinstance(service, str) and _service(service)}))
    return DerivedObservation(start, end, services) if services else None


def _window(start: Any, end: Any, *, instant: bool = False) -> bool:
    return (isinstance(start, datetime) and isinstance(end, datetime)
            and start.utcoffset() is not None and end.utcoffset() is not None
            and (start <= end if instant else start < end) and end - start <= _MAX_WINDOW)


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [item for item in value[:MAX_ITEMS] if isinstance(item, dict)] if isinstance(value, list) else []


def _label(value: Any) -> Any:
    return value.get("service_name") if isinstance(value, dict) else None


def _service(value: Any) -> bool:
    return isinstance(value, str) and _SERVICE.fullmatch(value) is not None


def _trace(value: dict[str, Any], trace_id: str, completeness: str) -> DerivedObservation | None:
    if not _TRACE.fullmatch(trace_id):
        return None
    data = value.get("data")
    batches = data.get("batches") if isinstance(data, dict) else None
    if not isinstance(batches, list) or not 1 <= len(batches) <= 64:
        return None
    spans = 0
    starts, ends = [], []
    for batch in batches:
        groups = batch.get("scopeSpans", batch.get("instrumentationLibrarySpans", []))
        for group in groups:
            for span in group.get("spans", []):
                spans += 1
                if spans > 512 or span.get("traceId") != trace_id:
                    return None
                start, end = (_span_time(span[key]) for key in ("startTimeUnixNano", "endTimeUnixNano"))
                if not _window(start, end, instant=True):
                    return None
                starts.append(start)
                ends.append(end)
    if not starts or not _window(min(starts), max(ends)):
        return None
    start, end = min(starts), max(ends)
    item = {"kind": "trace", "value": value, "target": "trace:" + trace_id,
            "completeness": completeness, "warnings": []}
    _parse(item, "tempo", RefreshRequest("investigation", None, None, ("tempo",), start, end, MAX_ITEMS))
    raw_edges = item.get("edges")
    raw_services = item.get("services")
    raw_limits = item.get("limitations")
    if not isinstance(raw_edges, list) or not isinstance(raw_services, list) or not isinstance(raw_limits, list):
        return None
    edges = tuple({"caller": edge["caller"], "callee": edge["callee"]} for edge in raw_edges
                  if isinstance(edge, dict) and isinstance(edge.get("caller"), str)
                  and isinstance(edge.get("callee"), str)
                  and _service(edge["caller"]) and _service(edge["callee"]))
    limits = [limit for limit in raw_limits if isinstance(limit, str)]
    if len(edges) != len(raw_edges) or len(edges) > MAX_ITEMS:
        item["completeness"] = "partial"
        limits.append("derived_edge_limit_or_invalid_identifier")
    services = tuple(service for service in raw_services if isinstance(service, str) and _service(service))
    if not (services or edges):
        return None
    completeness_value = item.get("completeness")
    if not isinstance(completeness_value, str):
        return None
    return DerivedObservation(start, end, services, trace_id, edges[:MAX_ITEMS], completeness_value, tuple(limits))


def _span_time(value: Any) -> datetime:
    text = str(value)
    if not re.fullmatch(r"[0-9]{1,20}", text):
        raise ValueError("invalid span timestamp")
    return datetime.fromtimestamp(int(text) / 1_000_000_000, timezone.utc)
