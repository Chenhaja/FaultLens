"""Build evaluator-private Warm topology from anonymous trace Parquet via refresh."""
from __future__ import annotations

import argparse
import copy
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from typing import Any, Sequence
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import pyarrow.parquet as pq  # type: ignore[import-untyped]

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.rcaeval_topology import capture_refresh_artifacts
from faultlens.refresh import RefreshRequest, refresh

FIELDS = ("traceID", "spanID", "parentSpanID", "serviceName", "startTime", "duration")
MAX_FILE_BYTES = 512 * 1024 * 1024
MAX_ROWS = 5_000_000


class ParquetTempoFixture:
    """Minimal read-only local Tempo-compatible API backed by projected rows."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                parsed = urlsplit(self.path)
                if parsed.path == "/api/search":
                    params = parse_qs(parsed.query)
                    try:
                        start, end = int(params["start"][0]), int(params["end"][0])
                        limit = int(params["limit"][0])
                    except (KeyError, ValueError, IndexError):
                        self.send_error(400)
                        return
                    query = params.get("query", [""])[0]
                    marker = 'resource.service.name = '
                    if marker not in query:
                        self.send_error(400)
                        return
                    try:
                        service = json.loads(query.split(marker, 1)[1].split("}", 1)[0].strip())
                    except (ValueError, TypeError):
                        self.send_error(400)
                        return
                    selected: dict[str, int] = {}
                    for row in owner.rows:
                        timestamp = row["startTime"]
                        if (row["serviceName"] == service and timestamp is not None
                                and start * 1_000_000 <= timestamp <= end * 1_000_000):
                            selected[row["traceID"]] = min(selected.get(row["traceID"], timestamp), timestamp)
                    traces = [{"traceID": key} for key, _ in sorted(selected.items(), key=lambda pair: (pair[1], pair[0]))[:limit]]
                    self._respond({"traces": traces})
                    return
                prefix = "/api/traces/"
                if parsed.path.startswith(prefix):
                    trace_id = parsed.path[len(prefix):]
                    matching = [row for row in owner.rows if row["traceID"] == trace_id]
                    batches: list[dict[str, Any]] = []
                    by_service: dict[str, list[dict[str, Any]]] = {}
                    for row in matching:
                        if not isinstance(row["serviceName"], str) or not row["serviceName"].strip():
                            continue
                        span: dict[str, Any] = {"traceId": row["traceID"], "spanId": row["spanID"]}
                        if row["parentSpanID"] is not None:
                            span["parentSpanId"] = row["parentSpanID"]
                        if type(row["startTime"]) is int:
                            span["startTimeUnixNano"] = str(row["startTime"] * 1000)
                            if type(row["duration"]) is int:
                                span["endTimeUnixNano"] = str((row["startTime"] + row["duration"]) * 1000)
                        by_service.setdefault(row["serviceName"], []).append(span)
                    for service, spans in sorted(by_service.items()):
                        batches.append({"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
                                        "scopeSpans": [{"spans": spans}]})
                    self._respond({"batches": batches})
                    return
                self.send_error(404)

            def _respond(self, payload: dict[str, Any]) -> None:
                body = json.dumps(payload, separators=(",", ":")).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def __enter__(self) -> ParquetTempoFixture:
        self.thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


def _read_case(case_dir: Path) -> tuple[list[dict[str, Any]], str, dict[str, Any]]:
    task_path = case_dir / "task.json"
    trace_path = case_dir / "traces.parquet"
    if not task_path.is_file() or not trace_path.is_file():
        raise ValueError("case requires task.json and traces.parquet")
    if trace_path.stat().st_size > MAX_FILE_BYTES:
        raise ValueError("traces.parquet exceeds resource limit")
    digest = hashlib.sha256()
    with trace_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    task = json.loads(task_path.read_text(encoding="utf-8"))
    case_id = task.get("case_id")
    if not isinstance(case_id, str) or len(case_id) > 200:
        raise ValueError("invalid source case identity")
    parquet = pq.ParquetFile(trace_path)
    if not set(FIELDS).issubset(parquet.schema_arrow.names):
        raise ValueError("traces.parquet missing required trace columns")
    rows: list[dict[str, Any]] = []
    for batch in parquet.iter_batches(columns=list(FIELDS), batch_size=65536):
        for row in batch.to_pylist():
            if any(row[key] is not None and not isinstance(row[key], str) for key in FIELDS[:4]):
                raise ValueError("invalid trace identity type")
            if any(row[key] is not None and type(row[key]) is not int for key in FIELDS[4:]):
                raise ValueError("invalid trace timestamp type")
            rows.append(row)
            if len(rows) > MAX_ROWS:
                raise ValueError("traces.parquet exceeds row limit")
    return rows, digest.hexdigest(), task


def build_case_artifact(*, case_dir: Path, output_path: Path, settings: Any,
                        pool: Any, split_path: Path, limit: int = 25) -> dict[str, Any]:
    """Run zero-model refresh(es) for a case and capture their persisted evidence."""
    if not 1 <= limit <= 25:
        raise ValueError("limit must be between 1 and 25")
    rows, digest, task = _read_case(case_dir)
    window = task.get("standard_window")
    if not isinstance(window, dict) or type(window.get("start")) not in (int, float) or type(window.get("end")) not in (int, float):
        raise ValueError("case standard_window is required")
    start = datetime.fromtimestamp(window["start"], timezone.utc)
    end = datetime.fromtimestamp(window["end"], timezone.utc)
    if end <= start or (end - start).total_seconds() > 86400:
        raise ValueError("case refresh window must be at most 24 hours")
    services = sorted({row["serviceName"] for row in rows if isinstance(row["serviceName"], str) and row["serviceName"].strip()})
    if not services:
        raise ValueError("case contains no service names")
    all_evidence: list[tuple[str, str]] = []
    limitations: list[str] = []
    with ParquetTempoFixture(rows) as fixture:
        # Override only the Tempo endpoint; all other validated Settings are retained.
        local_settings = copy.copy(settings)
        for name, value in (("tempo_url", fixture.url), ("tempo_username", None),
                            ("tempo_password", None), ("tempo_bearer_token", None),
                            ("allow_egress", True)):
            object.__setattr__(local_settings, name, value)
        for service in services:
            result = refresh(pool, local_settings, RefreshRequest(
                "manual", "rcaeval-anonymous", service, ("tempo",), start, end, limit))
            source = result["sources"]["tempo"]
            if not source["evidence_ids"]:
                limitations.append("refresh_missing_evidence")
                continue
            with pool.connection() as conn:
                trace_evidence = conn.execute(
                    "SELECT id FROM topology_refresh_evidence WHERE refresh_id=%s AND source='tempo' AND left(target,6)='trace:' ORDER BY id",
                    (UUID(result["id"]),),
                ).fetchall()
            all_evidence.extend((result["id"], str(item["id"])) for item in trace_evidence)
            if result["status"] != "succeeded":
                limitations.append("refresh_partial")
    if not all_evidence:
        raise ValueError("case refresh produced no persisted Tempo evidence")
    return capture_refresh_artifacts(pool=pool, settings=local_settings,
        refresh_evidence=all_evidence, source_case_id=task["case_id"],
        split_path=split_path, output_path=output_path, source_trace_sha256=digest,
        limitations=limitations)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    parser.add_argument("--split", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--limit", type=int, default=25)
    args = parser.parse_args(argv)
    settings = Settings.load()
    pool = create_pool(settings)
    try:
        artifact = build_case_artifact(case_dir=args.case_dir, output_path=args.output,
            settings=settings, pool=pool, split_path=args.split, limit=args.limit)
        print(json.dumps({"status": "succeeded", "output": str(args.output),
                          "refresh_evidence_ids": artifact["provenance"]["refresh_evidence"]}, sort_keys=True))
        return 0
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    finally:
        pool.close()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
