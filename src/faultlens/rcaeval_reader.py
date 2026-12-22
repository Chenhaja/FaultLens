"""Bounded, read-only tools over exactly one anonymous RCAEval export.

Semantics adapted from RCAEval.agent.toolkit at reference revision
3c3e25f3f50a511beb777117b63ead4acb8fdf5a. No runtime toolkit import: its
ranking, submission, arbitrary paths and exception text are not capabilities.
The host must expose only dispatch, not this Python object or filesystem tools.
"""
from __future__ import annotations

import json
import math
import re
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean
from typing import Any, Callable, cast
import importlib

MAX_OUTPUT_BYTES = 8000
MAX_ROWS = 1_000_000
MAX_INPUT_BYTES = 256 * 1024 * 1024
MAX_CELLS = 10_000_000
_STRING = {"type": "string", "maxLength": 200}
_TIME = {"type": "integer"}
_WINDOW = {"start": _TIME, "end": _TIME}
_SERVICE = {"service": _STRING}


def _tool(name: str, description: str, properties: dict[str, Any], required: tuple[str, ...] = ()) -> dict[str, Any]:
    return {"type": "function", "function": {
        "name": name, "description": description,
        "parameters": {"type": "object", "properties": properties,
                       "required": list(required), "additionalProperties": False}}}


BENCHMARK_TOOLS = [
    _tool("describe_case", "Anonymous case, standard window and modality availability. Call first.", {}),
    _tool("list_metrics", "Metric suffixes by service, or full names for one service.", _SERVICE),
    _tool("get_metric", "Metric bucket means and before/after statistics; Unix seconds within the standard window.",
          {"name": _STRING, **_WINDOW, "points": {"type": "integer", "minimum": 1, "maximum": 120}}, ("name",)),
    _tool("get_metrics", "Read up to eight distinct metrics in one interaction. Each item has its own time window and point count.",
          {"metrics": {"type": "array", "minItems": 1, "maxItems": 8,
                        "items": {"type": "object", "properties": {
                            "name": _STRING, **_WINDOW,
                            "points": {"type": "integer", "minimum": 1, "maximum": 120}},
                            "required": ["name"], "additionalProperties": False}}}, ("metrics",)),
    _tool("search_logs", "Grouped log counts. Pattern is case-insensitive literal text or literal alternatives separated by |, not arbitrary regex.",
          {**_SERVICE, **_WINDOW, "pattern": _STRING,
           "limit": {"type": "integer", "minimum": 1, "maximum": 50}}),
    _tool("trace_summary", "Before/after requests, known errors and latency percentiles in milliseconds by operation.",
          {**_SERVICE, **_WINDOW, "top_k": {"type": "integer", "minimum": 1, "maximum": 100}}),
    _tool("call_graph", "Observed directed cross-service calls in the standard window, not causal edges.", {}),
]
BENCHMARK_TOOL_NAMES = frozenset(t["function"]["name"] for t in BENCHMARK_TOOLS)
# Separate immutable execution contract: mutating the public schema cannot grant access.
_ARGUMENTS = {
    "describe_case": frozenset(), "list_metrics": frozenset({"service"}),
    "get_metric": frozenset({"name", "start", "end", "points"}),
    "get_metrics": frozenset({"metrics"}),
    "search_logs": frozenset({"service", "pattern", "start", "end", "limit"}),
    "trace_summary": frozenset({"service", "start", "end", "top_k"}),
    "call_graph": frozenset(),
}


class _Unavailable(Exception):
    pass


class _Invalid(Exception):
    pass


def _number(value: Any) -> float | None:
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _seconds(value: Any) -> float | None:
    value = _number(value)
    if value is None:
        return None
    for threshold, scale in ((1e17, 1e9), (1e14, 1e6), (1e11, 1e3)):
        if abs(value) > threshold:
            return float(value / scale)
    return float(value)


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    return round(values[lower] + (values[upper] - values[lower]) * (position - lower), 4)


def _bounded(result: dict[str, Any]) -> dict[str, Any]:
    # Trim nested containers too, including a single overlarge row/dictionary.
    while len(json.dumps(result, ensure_ascii=True, allow_nan=False).encode()) > MAX_OUTPUT_BYTES:
        containers = []

        def visit(value: Any) -> None:
            if isinstance(value, (list, dict)):
                if value:
                    containers.append(value)
                for child in (value.values() if isinstance(value, dict) else value):
                    visit(child)
        visit(result)
        candidates = [c for c in containers if c is not result]
        if not candidates:
            return {"error": "result exceeds output limit", "truncated": True}
        largest = max(candidates, key=lambda c: len(json.dumps(c, ensure_ascii=False).encode()))
        if isinstance(largest, list):
            del largest[len(largest) // 2:]
        else:
            for key in list(largest)[len(largest) // 2:]:
                del largest[key]
        result["truncated"] = True
    return result


class CaseReader:
    """The directory is one already-blinded export, never an evaluator/cache root."""

    def __init__(self, case_dir: Path, case_id: str):
        self._root = Path(case_dir).resolve()
        self._cache: dict[str, Any] = {}
        try:
            if not isinstance(case_id, str) or not re.fullmatch(r"re2-ob-[0-9a-f]{32}", case_id):
                raise ValueError
            task_path = self._safe_file("task.json")
            if task_path.stat().st_size > 65536:
                raise ValueError
            task = json.loads(task_path.read_bytes())
            if task["case_id"] != case_id:
                raise ValueError
            inject = task["inject_time"]
            window = task["standard_window"]
            start, end = window["start"], window["end"]
            if not all(type(v) is int for v in (inject, start, end)) or not start < inject < end:
                raise ValueError
            if end - start > 86400:
                raise ValueError
            self._case_id, self._inject = case_id, inject
            self._window = {"start": start, "end": end}
            # Do not retain arbitrary task fields, candidates, source names or answers.
            files = task.get("files", {})
            self._files = {}
            for modality in ("metrics", "logs", "traces"):
                for suffix in ("parquet", "csv"):
                    name = f"{modality}.{suffix}"
                    if isinstance(files, dict) and (files.get(name) == name or files.get(modality) == name):
                        self._files[modality] = name
                        break
        except Exception:
            raise ValueError("invalid anonymous case export") from None

    def _safe_file(self, name: str) -> Path:
        path = self._root / name
        if path.is_symlink() or path.resolve().parent != self._root or not path.is_file():
            raise _Unavailable
        return path

    def _load(self, modality: str) -> Any:
        if modality in self._cache:
            cached = self._cache[modality]
            if cached is None:
                raise _Unavailable
            return cached
        try:
            import pyarrow.csv as csv  # type: ignore[import-untyped]
            import pyarrow.parquet as parquet  # type: ignore[import-untyped]

            path = self._safe_file(self._files[modality])
            if path.stat().st_size > MAX_INPUT_BYTES:
                raise _Unavailable
            if path.suffix == ".parquet":
                source = parquet.ParquetFile(path)
                metadata = source.metadata
                if (metadata.num_rows > MAX_ROWS or metadata.num_columns > 512
                        or metadata.num_rows * metadata.num_columns > MAX_CELLS
                        or sum(metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups)) > MAX_INPUT_BYTES):
                    raise _Unavailable
                table = source.read()
            else:
                # CSV is a legacy small-fixture/export compatibility seam.
                if path.stat().st_size > 8 * 1024 * 1024:
                    raise _Unavailable
                table = csv.read_csv(path)
            if table.num_rows > MAX_ROWS or table.num_rows * table.num_columns > MAX_CELLS or table.nbytes > MAX_INPUT_BYTES:
                raise _Unavailable
            columns = table.column_names
            if len(set(columns)) != len(columns):
                raise _Unavailable
            if modality == "metrics":
                if "time" not in columns:
                    raise _Unavailable
                names = {c.replace("_latency-90", "_latency"): c for c in columns
                         if c not in ("time", "time.1") and not c.endswith("_latency-50")}
                if any(not re.fullmatch(r"[A-Za-z0-9_.-]+_[A-Za-z0-9_.-]+", n) or len(n) > 200 for n in names):
                    raise _Unavailable
                timestamps = [_seconds(value) for value in table.column("time").to_pylist()]
                if table.num_rows and not any(timestamp is not None for timestamp in timestamps):
                    raise _Unavailable
                result: Any = (names, table)
            else:
                def column(*options: str) -> str:
                    found = next((c for c in options if c in columns), None)
                    if found is None:
                        raise _Unavailable
                    return found
                if modality == "logs":
                    ts = column("timestamp", "time")
                    svc = column("container_name", "service", "container")
                    msg = column("message", "log", "msg")
                    result = [{"t": _seconds(r[ts]), "service": str(r[svc] or "")[:200],
                               "message": str(r[msg] or "")[:4096]}
                              for r in table.select([ts, svc, msg]).to_pylist()]
                else:
                    ts = column("startTime", "startTimeMillis", "timestamp")
                    needed = [ts, column("serviceName"), column("operationName", "methodName"),
                              column("traceID"), column("spanID"), column("parentSpanID"), column("duration")]
                    if "statusCode" in columns:
                        needed.append("statusCode")
                    def duration_ms(row: dict[str, Any]) -> float | None:
                        duration = _number(row["duration"])
                        return duration / 1000 if duration is not None else None
                    result = [{"t": _seconds(r[ts]), "service": str(r["serviceName"] or "")[:200],
                               "operation": str(r[needed[2]] or "")[:200],
                               "trace": str(r["traceID"] or ""), "span": str(r["spanID"] or ""),
                               "parent": str(r["parentSpanID"] or ""),
                               "ms": duration_ms(r),
                               "status": _number(r.get("statusCode"))}
                              for r in table.select(needed).to_pylist()]
                result = [r for r in result if r["t"] is not None]
                if table.num_rows and not result:
                    raise _Unavailable
            self._cache[modality] = result
            return result
        except Exception:
            self._cache[modality] = None
            raise _Unavailable from None

    def dispatch(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """Execute exactly the benchmark whitelist; never echo unsafe inputs/errors."""
        try:
            if not isinstance(name, str) or name not in _ARGUMENTS:
                raise _Invalid
            if type(arguments) is not dict or set(arguments) - _ARGUMENTS[name]:
                raise _Invalid
            if name == "get_metrics":
                requests = arguments.get("metrics")
                if type(requests) is not list or not 1 <= len(requests) <= 8:
                    raise _Invalid
                names: set[str] = set()
                for request in requests:
                    if type(request) is not dict or set(request) - {"name", "start", "end", "points"}:
                        raise _Invalid
                    metric_name = request.get("name")
                    if type(metric_name) is not str or not 1 <= len(metric_name) <= 200 or metric_name in names:
                        raise _Invalid
                    names.add(metric_name)
                    if any(type(v) is not int for k, v in request.items() if k != "name"):
                        raise _Invalid
                    if "points" in request and not 1 <= request["points"] <= 120:
                        raise _Invalid
                    start = request.get("start", self._window["start"])
                    end = request.get("end", self._window["end"])
                    if not self._window["start"] <= start < end <= self._window["end"]:
                        raise _Invalid
            else:
                for key, value in arguments.items():
                    if key in ("name", "service", "pattern"):
                        if type(value) is not str or not 1 <= len(value) <= 200:
                            raise _Invalid
                    elif type(value) is not int:
                        raise _Invalid
            if name == "list_metrics" and "service" in arguments and not re.fullmatch(r"[A-Za-z0-9_.-]+", arguments["service"]):
                raise _Invalid
            for key, maximum in (("points", 120), ("limit", 50), ("top_k", 100)):
                if key in arguments and not 1 <= arguments[key] <= maximum:
                    raise _Invalid
            start = arguments.get("start", self._window["start"])
            end = arguments.get("end", self._window["end"])
            if not self._window["start"] <= start < end <= self._window["end"]:
                raise _Invalid
            pattern = arguments.get("pattern")
            if pattern is not None and (any(c in pattern for c in r"\.*+?[](){}^$")
                                        or any(not p for p in pattern.split("|"))):
                raise _Invalid
            handlers: dict[str, Callable[..., dict[str, Any]]] = {"describe_case": self._describe, "list_metrics": self._list_metrics,
                        "get_metric": self._get_metric, "get_metrics": self._get_metrics,
                        "search_logs": self._search_logs,
                        "trace_summary": self._trace_summary, "call_graph": self._call_graph}
            return _bounded(handlers[name](**arguments))
        except _Invalid:
            return {"error": "tool or arguments not permitted"}
        except _Unavailable:
            return {"status": "unavailable", "error": "requested telemetry is missing, invalid or exceeds reader limits"}
        except Exception:
            return {"error": "case query failed"}

    def _describe(self) -> dict[str, Any]:
        telemetry = {}
        for modality in ("metrics", "logs", "traces"):
            try:
                self._load(modality)
                telemetry[modality] = "available"
            except _Unavailable:
                telemetry[modality] = "unavailable"
        names = self._load("metrics")[0] if telemetry["metrics"] == "available" else {}
        return {"case_id": self._case_id, "system": "Online Boutique", "inject_time": self._inject,
                "standard_window": dict(self._window), "telemetry": telemetry,
                "candidate_services": sorted({n.partition("_")[0] for n in names}),
                "n_candidate_metrics": len(names)}

    def _list_metrics(self, service: str | None = None) -> dict[str, Any]:
        names, _ = self._load("metrics")
        if service is not None:
            return {"service": service, "metrics": sorted(n for n in names if n.partition("_")[0] == service)}
        grouped: dict[str, list[str]] = defaultdict(list)
        for name in sorted(names):
            svc, _, indicator = name.partition("_")
            grouped[svc].append(indicator)
        return {"metrics_by_service": dict(grouped)}

    def _get_metrics(self, metrics: list[dict[str, Any]]) -> dict[str, Any]:
        results = [self._get_metric(**request) for request in metrics]
        result = {"metrics": results}
        if any(item.get("partial") is True or bool(item.get("warnings")) for item in results):
            result["partial"] = True
        if len(json.dumps(result, ensure_ascii=True, allow_nan=False).encode()) > MAX_OUTPUT_BYTES:
            return {"error": "result exceeds output limit", "truncated": True}
        return result

    def _get_metric(self, name: str, start: int | None = None, end: int | None = None, points: int = 40) -> dict[str, Any]:
        names, table = self._load("metrics")
        if name not in names:
            raise _Invalid
        start = self._window["start"] if start is None else start
        end = self._window["end"] if end is None else end
        rows: list[tuple[float, float]] = []
        invalid_timestamps = 0
        previous = 0.0
        for row in table.select(["time", names[name]]).to_pylist():
            t, value = _seconds(row["time"]), _number(row[names[name]])
            if t is None:
                invalid_timestamps += 1
            previous = previous if value is None else value
            if t is not None and start <= t < end:
                rows.append((t, previous))
        rows.sort()
        count = min(points, len(rows))
        buckets = [rows[i * len(rows) // count:(i + 1) * len(rows) // count] for i in range(count)]
        def stats(values: list[float]) -> dict[str, float] | None:
            return {"mean": round(mean(values), 4), "max": round(max(values), 4)} if values else None
        result: dict[str, Any] = {"name": name, "series": [[b[0][0], round(mean(v for _, v in b), 4)] for b in buckets],
                  "before_inject": stats([v for t, v in rows if t < self._inject]),
                  "after_inject": stats([v for t, v in rows if t >= self._inject])}
        if invalid_timestamps:
            result["partial"] = True
            result["warnings"] = [f"{invalid_timestamps} metric rows had invalid timestamps"]
        return result

    def _rows(self, modality: str, start: int | None = None, end: int | None = None,
              service: str | None = None) -> list[dict[str, Any]]:
        start = self._window["start"] if start is None else start
        end = self._window["end"] if end is None else end
        return [r for r in self._load(modality) if start <= r["t"] < end
                and (service is None or r["service"].lower() == service.lower())]

    def _search_logs(self, service: str | None = None, pattern: str | None = None,
                     start: int | None = None, end: int | None = None, limit: int = 20) -> dict[str, Any]:
        rows = self._rows("logs", start, end, service)
        if pattern:
            terms = pattern.lower().split("|")
            rows = [r for r in rows if any(term in r["message"].lower() for term in terms)]
        groups: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            masked = re.sub(r"\b[0-9a-f]{12,}\b", "<id>", row["message"], flags=re.I)
            masked = re.sub(r"\d+(?:\.\d+)?", "<n>", masked)
            masked = re.sub(r"\s+", " ", masked).strip()[:200]
            key = row["service"], masked
            group = groups.setdefault(key, {"service": key[0], "pattern": key[1], "before": 0, "after": 0,
                                             "example": row["message"][:300]})
            group["after" if row["t"] >= self._inject else "before"] += 1
        ordered = sorted(groups.values(), key=lambda r: (r["after"] - r["before"], r["after"]), reverse=True)
        return {"matches": len(rows), "n_groups": len(groups), "groups": ordered[:limit],
                "truncated": len(ordered) > limit}

    def _trace_summary(self, service: str | None = None, start: int | None = None,
                       end: int | None = None, top_k: int = 20) -> dict[str, Any]:
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for row in self._rows("traces", start, end, service):
            grouped[row["service"], row["operation"]].append(row)
        def side(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
            if not rows:
                return None
            durations = [r["ms"] for r in rows if r["ms"] is not None]
            statuses = [r["status"] for r in rows if r["status"] is not None]
            return {"requests": len(rows), "p50_ms": _percentile(durations, .5),
                    "p90_ms": _percentile(durations, .9),
                    "errors": sum(s != 0 and not 200 <= s <= 399 for s in statuses) if statuses else None,
                    "unknown_status": len(rows) - len(statuses)}
        result: list[dict[str, Any]] = []
        for (svc, operation), rows in sorted(grouped.items()):
            result.append({"service": svc, "operation": operation,
                           "before": side([r for r in rows if r["t"] < self._inject]),
                           "after": side([r for r in rows if r["t"] >= self._inject])})
        return {"rows": result[:top_k], "n_operations": len(result),
                "truncated": len(result) > top_k}

    def _call_graph(self) -> dict[str, Any]:
        rows = self._rows("traces")
        parents: dict[tuple[str, str], str | None] = {}
        for row in rows:
            key = row["trace"], row["span"]
            if key[0] and key[1]:
                if key in parents and parents[key] != row["service"]:
                    parents[key] = None  # ambiguous IDs must not manufacture edges
                else:
                    parents[key] = row["service"]
        edges: Counter[tuple[str, str]] = Counter()
        for row in rows:
            caller = parents.get((row["trace"], row["parent"])) if row["parent"] else None
            if caller and caller != row["service"]:
                edges[caller, row["service"]] += 1
        ordered = sorted(edges.items(), key=lambda item: (-item[1], item[0]))
        return {"edges": [{"caller": c, "callee": s, "calls": n} for (c, s), n in ordered[:100]],
                "n_edges": len(edges), "truncated": len(edges) > 100}
