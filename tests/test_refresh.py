"""#47 acceptance through authenticated HTTP, scheduler CLI and real Worker/DB.

Only telemetry and model HTTP endpoints are local scripted substitutes.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
from types import SimpleNamespace

import psycopg
from psycopg.rows import dict_row
import pytest

from faultlens.topology import query_observations
from test_conversation_http import Harness, ROOT
from test_topology import trace_payload


class Telemetry:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, list[str]]]] = []
        self.failed: set[str] = set()
        self.partial_trace = False
        self.warning = False
        self.empty = False
        self.invalid_trace = False
        self.callee = "database"
        self.series_count = 1
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                parsed = urlsplit(self.path)
                owner.calls.append((parsed.path, parse_qs(parsed.query)))
                source = "loki" if parsed.path.startswith("/loki/") else "tempo" if parsed.path.startswith("/api/search") or parsed.path.startswith("/api/traces") else "prometheus"
                if source in owner.failed or (parsed.path.endswith("/trace-2") and owner.partial_trace):
                    self.send_error(503)
                    return
                if parsed.path == "/api/search":
                    payload = {"traces": [] if owner.empty else [{"traceID": "trace-1"}] + ([{"traceID": "trace-2"}] if owner.partial_trace else [])}
                elif parsed.path == "/api/traces/trace-1":
                    payload = {"batches": []} if owner.invalid_trace else trace_payload(owner.callee)["data"]
                elif parsed.path == "/api/v1/series":
                    payload = {"status": "success", "data": [{"service_name": "checkout", "__name__": f"requests_{index}"} for index in range(owner.series_count)], "warnings": ["incomplete shard"] if owner.warning else []}
                elif parsed.path == "/loki/api/v1/query_range":
                    payload = {"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"service_name": "checkout"}, "values": [["1700000000000000000", "PRIVATE-123"]]}]}}
                else:
                    self.send_error(404)
                    return
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


@pytest.fixture
def refresh_app(tmp_path: Any) -> Any:
    telemetry = Telemetry()
    app = Harness(tmp_path)
    app.env.update(FAULTLENS_TEMPO_URL=telemetry.url, FAULTLENS_PROMETHEUS_URL=telemetry.url,
                   FAULTLENS_LOKI_URL=telemetry.url, FAULTLENS_MAX_INPUT_TOKENS="8192",
                   FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768",
                   FAULTLENS_MAX_RESPONSE_BYTES="32768")
    try:
        yield app, telemetry
    finally:
        app.close()
        telemetry.close()


def request_body(**changes: Any) -> dict[str, Any]:
    return {"scope": "production", "target": "checkout", "sources": ["tempo", "prometheus", "loki"],
            "start": "2023-11-14T22:13:00+00:00", "end": "2023-11-14T22:14:00+00:00", "limit": 3, **changes}


def read_rows(app: Harness, table: str) -> list[dict[str, Any]]:
    # Table names are test constants, never request input.
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
        order = "recorded_at,id" if table in {"topology_observations", "service_mapping_versions", "service_mapping_refreshes", "topology_refresh_evidence"} else "id"
        return list(conn.execute("SELECT * FROM " + table + " ORDER BY " + order).fetchall())


def test_investigation_acquisition_rejects_missing_or_unbounded_saved_windows() -> None:
    from datetime import datetime, timezone, timedelta
    from faultlens.refresh import RefreshRequest, _acquired

    class Connection:
        def __init__(self, row: dict[str, Any]) -> None:
            self.row = row
        def __enter__(self) -> "Connection": return self
        def __exit__(self, *args: Any) -> None: return None
        def execute(self, query: str, params: Any) -> Any:
            return self
        def fetchone(self) -> dict[str, Any]:
            return {"id": uuid4(), "tool_name": "tempo_read_trace", "status": "succeeded",
                    "arguments": {"trace_id": "trace-1"}, "result": {"status": "success"}}
        def fetchall(self) -> list[dict[str, Any]]: return [self.row]

    class Pool:
        def __init__(self, row: dict[str, Any]) -> None: self.row = row
        def connection(self) -> Connection: return Connection(self.row)

    start = datetime(2023, 11, 14, tzinfo=timezone.utc)
    base = {"id": uuid4(), "connection_id": "http://tempo", "value": trace_payload()["data"],
            "target": "trace:trace-1", "query": None, "completeness": "complete", "warnings": [],
            "observed_start": start, "observed_end": start + timedelta(hours=1)}
    settings = SimpleNamespace(tempo_url="http://tempo", prometheus_url=None, loki_url=None)
    request = RefreshRequest("investigation", None, None, ("tempo",), None, None)
    for bad in [dict(base, observed_start=None), dict(base, observed_start=start.replace(tzinfo=None)),
                dict(base, observed_end=start + timedelta(hours=24, seconds=1))]:
        outcomes = _acquired(Pool(bad), settings, None, request,
                             [{"source": "tempo", "call_id": "call", "model_round": 1}], uuid4())
        assert outcomes[0]["items"] == []
        assert "observation_window_unavailable_or_unbounded" in outcomes[0]["errors"]


def test_parse_clips_topology_edges_to_requested_window() -> None:
    from datetime import datetime, timezone
    from faultlens.refresh import RefreshRequest, _parse

    item = {"kind": "trace", "target": "trace:trace-1", "value": trace_payload(),
            "completeness": "complete", "warnings": []}
    request = RefreshRequest("manual", "production", "checkout", ("tempo",),
        datetime(2023, 11, 14, 22, 13, 20, 2000, tzinfo=timezone.utc),
        datetime(2023, 11, 14, 22, 13, 20, 8000, tzinfo=timezone.utc))
    _parse(item, "tempo", request)
    assert len(item["edges"]) == 1
    assert item["edges"][0]["observed_start"] == "2023-11-14T22:13:20.002000+00:00"
    assert item["edges"][0]["observed_end"] == "2023-11-14T22:13:20.008000+00:00"
    assert item["completeness"] == "partial"
    assert "edge_window_clipped" in item["limitations"]


def test_manual_refresh_clips_topology_edges_to_requested_window(refresh_app: Any) -> None:
    app, _ = refresh_app
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body(
        sources=["tempo"], start="2023-11-14T22:13:20.002000+00:00",
        end="2023-11-14T22:13:20.008000+00:00"))
    assert response.status_code == 201, response.text
    observation = read_rows(app, "topology_observations")[0]
    from datetime import timezone
    assert observation["observed_start"].astimezone(timezone.utc).isoformat() == "2023-11-14T22:13:20.002000+00:00"
    assert observation["observed_end"].astimezone(timezone.utc).isoformat() == "2023-11-14T22:13:20.008000+00:00"
    edge = observation["edges"][0]
    assert edge["observed_start"] == "2023-11-14T22:13:20.002000+00:00"
    assert edge["observed_end"] == "2023-11-14T22:13:20.008000+00:00"
    assert "edge_window_clipped" in observation["limitations"]


def test_requested_source_without_acquisition_is_failed_not_success() -> None:
    from faultlens.refresh import RefreshRequest, _acquired, _append

    class EmptyConnection:
        def __enter__(self) -> "EmptyConnection":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def transaction(self) -> "EmptyConnection":
            return self

        def execute(self, *args: Any) -> None:
            return None

    class EmptyPool:
        def connection(self) -> EmptyConnection:
            return EmptyConnection()

    settings = SimpleNamespace(tempo_url="http://tempo", prometheus_url="http://prometheus", loki_url=None)
    outcomes = _acquired(EmptyPool(), settings, None, RefreshRequest("investigation", None, None,
        ("tempo", "prometheus", "loki"), None, None), [], uuid4())
    assert {item["source"]: item["status"] for item in outcomes} == {
        "tempo": None, "prometheus": None, "loki": "unavailable",
    }
    assert outcomes[0]["errors"] == ["no_acquisition"]
    assert outcomes[1]["errors"] == ["no_acquisition"]
    result = _append(EmptyPool(), RefreshRequest("investigation", None, None,
        ("tempo", "prometheus", "loki"), None, None), outcomes)
    assert result["status"] == "failed"
    assert result["sources"]["tempo"]["status"] == "failed"
    assert result["sources"]["prometheus"]["status"] == "failed"
    assert result["sources"]["loki"]["status"] == "unavailable"


def test_manual_refresh_retains_scoped_evidence_without_diagnosis(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body())
    assert response.status_code == 201, response.text
    result = response.json()
    assert result["status"] == "succeeded"
    assert {key: value["status"] for key, value in result["sources"].items()} == dict.fromkeys(["tempo", "prometheus", "loki"], "succeeded")
    assert [path for path, _ in telemetry.calls] == ["/api/search", "/api/traces/trace-1", "/api/v1/series", "/loki/api/v1/query_range"]
    assert telemetry.calls[0][1]["query"] == ['{ resource.service.name = "checkout" }']
    assert telemetry.calls[2][1]["match[]"] == ['{service_name="checkout"}']
    assert telemetry.calls[3][1]["query"] == ['{service_name="checkout"}']
    assert telemetry.calls[3][1]["limit"] == ["3"]
    assert app.calls == []
    assert read_rows(app, "investigations") == []
    assert read_rows(app, "investigation_reports") == []
    observations = read_rows(app, "topology_observations")
    assert len(observations) == 1
    assert observations[0]["edges"][0]["callee"] == "database"
    assert observations[0]["scope"] == "production"
    assert observations[0]["trigger"] == "manual"
    assert observations[0]["evidence_id"] is not None
    mappings = read_rows(app, "service_mapping_versions")
    assert {item["source"] for item in mappings} == {"tempo", "prometheus", "loki"}
    assert all(item["status"] == "candidate" and item["evidence_id"] for item in mappings)
    for source in result["sources"].values():
        for evidence_id in source["evidence_ids"]:
            evidence = app.client.get(f"/api/topology/refreshes/{result['id']}/evidence/{evidence_id}")
            assert evidence.status_code == 200, evidence.text
            assert "PRIVATE-123" not in evidence.text
            assert evidence.json()["connection_id"] == telemetry.url
    assert len(telemetry.calls) == 4  # Reading evidence never re-queries.
    sample_evidence = result["sources"]["tempo"]["evidence_ids"][0]
    assert app.client.get(f"/api/topology/refreshes/{uuid4()}/evidence/{sample_evidence}").status_code == 404
    auth = app.client.auth
    app.client.auth = None
    assert app.client.get(f"/api/topology/refreshes/{result['id']}/evidence/{sample_evidence}").status_code == 401
    app.client.auth = auth
    history = app.client.get("/api/topology/refreshes", params={"scope": "production", "target": "checkout"}).json()["refreshes"]
    assert len(history) == 1 and history[0]["result"] == result
    assert app.client.get("/api/topology/refreshes", params={"scope": "staging", "target": "checkout"}).json() == {"refreshes": []}


def test_refresh_keeps_complete_acquired_series_as_evidence_but_limits_mappings(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    telemetry.series_count = 3
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body(
        sources=["prometheus"], limit=1))
    assert response.status_code == 201, response.text
    result = response.json()
    evidence = read_rows(app, "topology_refresh_evidence")
    assert len(evidence) == 1
    assert len(evidence[0]["value"]["data"]) == 3
    mappings = read_rows(app, "service_mapping_versions")
    assert len(mappings) == 1


@pytest.mark.parametrize("changes", [
    {"target": ""}, {"target": 'checkout\" } || { true'}, {"sources": ["tempo", "tempo"]},
    {"sources": ["arbitrary"]}, {"sources": []}, {"limit": True}, {"limit": 26},
    {"start": "2023-11-14T22:13:00"}, {"end": "2023-11-16T22:14:00+00:00"},
    {"query": '{ true }'}, {"connection_id": "http://elsewhere.invalid"}, {"scope": " "},
])
def test_invalid_or_unbounded_refresh_does_not_touch_upstream(refresh_app: Any, changes: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body(**changes))
    assert response.status_code == 422, response.text
    assert telemetry.calls == [] and app.calls == []
    assert read_rows(app, "service_mapping_refreshes") == []


def test_authentication_origin_and_history_limits(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    auth = app.client.auth
    app.client.auth = None
    assert app.client.post("/api/topology/refreshes", json=request_body()).status_code == 401
    assert app.client.get("/api/topology/refreshes", params={"scope": "production", "target": "checkout"}).status_code == 401
    app.client.auth = auth
    assert app.client.post("/api/topology/refreshes", json=request_body(), headers={"Origin": "http://evil.invalid"}).status_code == 403
    assert app.client.get("/api/topology/refreshes", params={"scope": "production", "target": "checkout", "limit": 201}).status_code == 422
    assert telemetry.calls == [] and app.calls == []


def test_partial_and_failed_runs_preserve_prior_knowledge(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    first = app.client.post("/api/topology/refreshes", json=request_body()).json()
    assert first.get("status") == "succeeded", first
    old_observations = read_rows(app, "topology_observations")
    old_mappings = read_rows(app, "service_mapping_versions")
    telemetry.failed.add("loki")
    telemetry.partial_trace = True
    second = app.client.post("/api/topology/refreshes", json=request_body()).json()
    assert second["status"] == "partial", second
    assert second["sources"]["tempo"]["status"] == "partial"
    assert second["sources"]["loki"]["status"] == "failed"
    assert second["sources"]["prometheus"]["status"] == "succeeded"
    assert second["sources"]["tempo"]["evidence_ids"]
    telemetry.failed.update({"tempo", "prometheus"})
    third = app.client.post("/api/topology/refreshes", json=request_body()).json()
    assert third["status"] == "failed", third
    assert read_rows(app, "topology_observations")[:len(old_observations)] == old_observations
    assert read_rows(app, "service_mapping_versions")[:len(old_mappings)] == old_mappings
    assert len(read_rows(app, "topology_observations")) == 2
    history = app.client.get("/api/topology/refreshes", params={"scope": "production", "target": "checkout", "limit": 2}).json()["refreshes"]
    assert [item["status"] for item in history] == ["failed", "partial"]
    assert app.calls == []


def test_unconfigured_source_and_egress_denial_are_visible(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.env.pop("FAULTLENS_LOKI_URL")
    app.env["FAULTLENS_MODEL_ALLOW_EGRESS"] = "false"
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body())
    assert response.status_code == 201, response.text
    result = response.json()
    assert result["status"] == "failed"
    assert result["sources"]["loki"]["status"] == "unavailable"
    assert result["sources"]["tempo"]["error"] == "egress_denied"
    assert telemetry.calls == [] and app.calls == []


def test_scheduled_cli_runs_same_collection_and_emits_visible_result(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    body = request_body()
    args = [sys.executable, "-s", "-m", "faultlens.refresh_cli", "--trigger", "scheduled", "--scope", body["scope"],
            "--target", body["target"], "--sources", "tempo,prometheus,loki", "--start", body["start"], "--end", body["end"], "--limit", "3"]
    completed = subprocess.run(args, cwd=ROOT, env=app.env, capture_output=True, timeout=30)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    result = json.loads(completed.stdout)
    assert result["status"] == "succeeded"
    assert len(telemetry.calls) == 4 and app.calls == []
    history = app.client.get("/api/topology/refreshes", params={"scope": "production", "target": "checkout"}).json()["refreshes"]
    assert history[0]["trigger"] == "scheduled" and history[0]["result"] == result
    assert read_rows(app, "investigations") == []

def tool_reply(calls: list[tuple[str, str, dict[str, Any]]]) -> Any:
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None,
        "tool_calls": [{"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}} for call_id, name, arguments in calls]}}]}


def test_case_parquet_drives_normal_refresh_to_warm_artifact(refresh_app: Any, tmp_path: Any) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_topology_refresh import build_case_artifact

    app, _ = refresh_app
    app.start()
    case_dir = tmp_path / "anonymous-case"
    case_dir.mkdir()
    source_id = "re2-ob-" + "a" * 32
    (case_dir / "task.json").write_text(json.dumps({
        "case_id": source_id, "standard_window": {"start": 1700000000, "end": 1700000060},
        "label": "DO_NOT_READ_OR_EXPORT", "answer": {"root_cause": "secret-answer"},
    }))
    table = pa.table({
        "traceID": pa.array(["trace-case-1", "trace-case-1", "trace-case-1"], type=pa.large_string()),
        "spanID": pa.array(["span-root", "span-a", "span-b"], type=pa.large_string()),
        "parentSpanID": pa.array([None, "span-root", "span-a"], type=pa.large_string()),
        "serviceName": pa.array(["frontend", "checkout", "database"], type=pa.large_string()),
        "startTime": pa.array([1700000000000000, 1700000001000000, 1700000002000000], type=pa.int64()),
        "duration": pa.array([1000000, 1000000, 1000000], type=pa.int64()),
        "label": ["DO_NOT_READ_OR_EXPORT"] * 3,
    })
    traces_path = case_dir / "traces.parquet"
    pq.write_table(table, traces_path)
    split_path = tmp_path / "split.json"
    split_path.write_text(json.dumps({"splits": {"development": [source_id], "validation": [], "test": []}}))

    class Pool:
        def connection(self) -> Any:
            return psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row)

    settings = SimpleNamespace(tempo_url=None, tempo_username=None, tempo_password=None,
        tempo_bearer_token=None, tempo_timeout=2, tempo_max_response=32768, tempo_max_traces=100,
        allow_egress=True, allow_insecure_monitoring_http=False, prometheus_url=None, loki_url=None,
        dsn="dbname=faultlens_test", auth_password=None, model_key=None, sensitive_secrets=(),
        sensitive_fields=(), sensitive_patterns=())
    artifact_path = tmp_path / "warm.json"
    artifact = build_case_artifact(case_dir=case_dir, output_path=artifact_path,
        settings=settings, pool=Pool(), split_path=split_path, limit=10)
    assert {(edge["caller"], edge["callee"]) for edge in artifact["topology"]} == {
        ("frontend", "checkout"), ("checkout", "database")}
    assert artifact["provenance"]["source_case_id"] == source_id
    assert artifact["provenance"]["trace_sha256"] == __import__("hashlib").sha256(traces_path.read_bytes()).hexdigest()
    assert artifact["provenance"]["refresh_evidence"]
    assert "label" not in artifact["provenance"] and "answer" not in artifact["provenance"]
    assert "DO_NOT_READ_OR_EXPORT" not in artifact_path.read_text()
    assert "secret-answer" not in artifact_path.read_text()
    assert len(read_rows(app, "topology_observations")) == 3



def test_empty_search_is_unknown_and_does_not_erase_history(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    first = app.client.post("/api/topology/refreshes", json=request_body(sources=["tempo"])).json()
    before = read_rows(app, "topology_observations")
    assert first["status"] == "succeeded" and len(before) == 1
    telemetry.empty = True
    result = app.client.post("/api/topology/refreshes", json=request_body(sources=["tempo"])).json()
    assert result["status"] == "succeeded" and result["sources"]["tempo"]["observations"] == 0
    assert result["sources"]["tempo"]["evidence_ids"]
    assert read_rows(app, "topology_observations") == before
    assert len(telemetry.calls) == 3


def test_conflicting_observations_and_mapping_versions_remain_immutable(refresh_app: Any) -> None:
    app, telemetry = refresh_app
    app.start()
    for callee in ["database", "payments"]:
        telemetry.callee = callee
        response = app.client.post("/api/topology/refreshes", json=request_body(sources=["tempo"]))
        assert response.status_code == 201 and response.json()["status"] == "succeeded", response.text
    observations = read_rows(app, "topology_observations")
    assert [row["edges"][0]["callee"] for row in observations] == ["database", "payments"]
    mappings = read_rows(app, "service_mapping_versions")
    assert [row["version"] for row in mappings] == [1, 2]
    assert all(row["service"] == "checkout" for row in mappings)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as conn:
        for table in ["service_mapping_refreshes", "topology_refresh_evidence", "topology_observations", "service_mapping_versions"]:
            with pytest.raises(psycopg.errors.CheckViolation):
                conn.execute("DELETE FROM " + table)
    assert read_rows(app, "topology_observations") == observations


@pytest.mark.parametrize("source", ["tempo", "prometheus"])
def test_incomplete_source_is_not_reported_as_complete(refresh_app: Any, source: str) -> None:
    app, telemetry = refresh_app
    telemetry.invalid_trace = True
    telemetry.warning = source == "prometheus"
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body(sources=[source], start="2023-11-14T22:13:00.000001+00:00" if source == "tempo" else "2023-11-14T22:13:00+00:00"))
    assert response.status_code == 201, response.text
    result = response.json()
    assert result["status"] == "partial", result
    assert result["sources"][source]["status"] == "partial"
    assert result["sources"][source]["error"] == "incomplete_observation"


def test_refresh_output_is_the_warm_topology_source(refresh_app: Any, tmp_path: Any) -> None:
    from types import SimpleNamespace
    from faultlens.rcaeval_topology import capture_refresh_artifacts, worker_context

    app, telemetry = refresh_app
    app.env["FAULTLENS_TOKENIZER_PATH"] = os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41")
    app.start()
    response = app.client.post("/api/topology/refreshes", json=request_body(sources=["tempo"]))
    assert response.status_code == 201, response.text
    run = response.json()
    evidence_id = run["sources"]["tempo"]["evidence_ids"][1]
    class Pool:
        def connection(self) -> Any:
            return psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row)
    settings = SimpleNamespace(tempo_url=telemetry.url, prometheus_url=telemetry.url, loki_url=telemetry.url)
    source_id = "re2-ob-" + "1" * 32
    eval_id = "re2-ob-" + "2" * 32
    smoke = [source_id, eval_id, *["re2-ob-" + f"{i:032x}" for i in range(3, 7)]]
    split = tmp_path / "split.json"
    split.write_text(json.dumps({"splits": {"development": smoke, "validation": [], "test": []}, "smoke": smoke}))
    artifact_path = tmp_path / "refresh-topology.json"
    artifact = capture_refresh_artifacts(pool=Pool(), settings=settings,
        refresh_evidence=[(run["id"], evidence_id)], source_case_id=source_id,
        split_path=split, output_path=artifact_path)
    assert artifact["provenance"]["generation"] == "faultlens-refresh-topology-v1"
    assert artifact["topology"][0]["callee"] == "database"
    assert "database" in worker_context(artifact_path)
    assert source_id not in worker_context(artifact_path)
    assert artifact["provenance"]["refresh_id"] == run["id"]
    case_dir = tmp_path / "blind-case"
    case_dir.mkdir()
    (case_dir / "task.json").write_text(json.dumps({
        "case_id": eval_id, "dataset": "re2-ob", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {},
    }))
    app.replies = [{"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [{
            "id": "report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps({
                "coverage": "historical topology only", "certainty": "inconclusive",
                "conclusion": "Current trace still required", "evidence": [], "alternatives": ["unknown"],
                "gaps": ["current evidence unavailable"], "recommendations": ["collect current trace"],
                "risks": ["historical sample"], "recovery_status": "not verified"})},
        }]}}]}]
    created = app.client.post("/api/investigations", json={"question": "blind evaluation", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    app.env.update(
        FAULTLENS_RCAEVAL_INVESTIGATION=created.json()["id"], FAULTLENS_RCAEVAL_CASE=str(case_dir),
        FAULTLENS_RCAEVAL_ID=eval_id, FAULTLENS_RCAEVAL_SPLIT=str(split),
        FAULTLENS_RCAEVAL_TOPOLOGY_CONDITION="warm",
        FAULTLENS_RCAEVAL_TOPOLOGY_ARTIFACT=str(artifact_path),
    )
    app.spawn("rcaeval-worker", ["-m", "faultlens.rcaeval_worker"])
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{created.json()['id']}").json()
        if detail["status"] not in {"queued", "running"}:
            break
        threading.Event().wait(0.05)
    assert detail["status"] == "completed_inconclusive", detail
    assert any("Historical topology (not current evidence)" in message.get("content", "")
               for message in app.calls[-1]["body"]["messages"])
    assert source_id not in json.dumps(app.calls[-1]["body"]["messages"])
    assert artifact["provenance"]["source_case_id"] == source_id


def start_gated_worker_refresh(app: Harness) -> tuple[str, threading.Event]:
    first_reply = app.replies[0]
    model_ready, release_reply = threading.Event(), threading.Event()

    def wait_for_gate(_: dict[str, Any]) -> Any:
        model_ready.set()
        assert release_reply.wait(10)
        return first_reply

    app.replies[0] = wait_for_gate
    app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "15"
    app.start(worker=True)
    response = app.client.post("/api/investigations", json={"question": "check checkout", "submission_id": str(uuid4())})
    assert response.status_code == 202, response.text
    assert model_ready.wait(30), app.log_text()
    return response.json()["id"], release_reply


@pytest.mark.parametrize("callee", ["database", "checkout"], ids=["inter-service", "same-service"])
def test_worker_refresh_reuses_saved_evidence_across_sources_and_keeps_partial(refresh_app: Any, callee: str) -> None:
    app, telemetry = refresh_app
    telemetry.failed.add("loki")
    telemetry.callee = callee
    app.replies = [tool_reply([
        ("trace", "tempo_read_trace", {"trace_id": "trace-1"}),
        ("series", "prometheus_discover", {"operation": "series", "match": ['{service_name="checkout"}'], "start": request_body()["start"], "end": request_body()["end"]}),
        ("logs", "loki_query_logs", {"query": '{service_name="checkout"}', "start": request_body()["start"], "end": request_body()["end"], "limit": 3}),
    ]), tool_reply([("report", "submit_report", {"coverage": "partial", "certainty": "inconclusive", "conclusion": "Need more evidence", "evidence": [], "alternatives": ["unknown"], "gaps": ["Loki unavailable"], "recommendations": ["review"], "risks": ["sampling"], "recovery_status": "unknown"})])]
    identifier, release_reply = start_gated_worker_refresh(app)
    # Delay only this derived write at the database boundary, without holding
    # the investigation/report lock or replacing any Worker/pipeline code.
    operation_key = json.dumps([[1, "trace"], [1, "series"], [1, "logs"]])
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as gate:
        gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (identifier + ":" + operation_key,))
        release_reply.set()
        acquisition_deadline = time.monotonic() + 5
        while len(telemetry.calls) < 3 and time.monotonic() < acquisition_deadline:
            threading.Event().wait(.05)
        assert len(telemetry.calls) == 3, app.log_text()
        report_deadline = time.monotonic() + 5
        while time.monotonic() < report_deadline:
            detail = app.client.get(f"/api/investigations/{identifier}").json()
            if detail["status"] in {"completed_inconclusive", "failed"}:
                break
            threading.Event().wait(.05)
        assert detail["status"] == "completed_inconclusive", "Derived refresh blocked the next model round or report"
        assert app.client.get("/api/topology/refreshes", params={"investigation_id": identifier}).json() == {"refreshes": []}
        prompt_tools = [item for item in app.calls[1]["body"]["messages"] if item["role"] == "tool"]
        assert [item["tool_call_id"] for item in prompt_tools] == ["trace", "series", "logs"]
        results = [json.loads(item["content"]) for item in prompt_tools]
        assert [result["status"] for result in results] == ["success", "success", "failed"]
        assert results[2] == {"status": "failed", "error_code": "loki_http_error",
                              "evidence_ids": [], "requeried": False}
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        history = app.client.get("/api/topology/refreshes", params={"investigation_id": identifier}).json()["refreshes"]
        if history:
            break
        threading.Event().wait(.05)
    runs = read_rows(app, "service_mapping_refreshes")
    assert len(runs) == 1, runs
    assert runs[0]["trigger"] == "investigation" and runs[0]["status"] == "partial", str(runs[0]) + app.log_text()
    assert runs[0]["scope"] is None  # Do not invent an environment from the question/query.
    history = app.client.get("/api/topology/refreshes", params={"investigation_id": identifier}).json()["refreshes"]
    assert len(history) == 1 and history[0]["id"] == str(runs[0]["id"])
    assert history[0]["scope"] is None and history[0]["target"] is None
    assert app.client.get("/api/topology/refreshes", params={"investigation_id": str(uuid4())}).json() == {"refreshes": []}
    assert {source["status"] for source in runs[0]["result"]["sources"].values()} == {"succeeded", "failed"}
    assert "loki_http_error" in {source["error"] for source in runs[0]["result"]["sources"].values()}
    assert len(telemetry.calls) == 3  # No repeat collection for refresh.
    assert {call[0] for call in telemetry.calls} == {"/api/traces/trace-1", "/api/v1/series", "/loki/api/v1/query_range"}
    assert len(read_rows(app, "topology_observations")) == 1
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
        observation, = query_observations(conn, connection_id=telemetry.url, scope=None)
        assert query_observations(conn, connection_id=telemetry.url, scope="production") == []
    tempo_snapshot, = (item for item in detail["evidence"] if item["source"] == "tempo")
    assert tempo_snapshot["target"] == "trace:trace-1"
    assert str(observation["investigation_id"]) == identifier
    assert str(observation["evidence_id"]) == tempo_snapshot["id"]
    assert observation["evidence_available"] is True
    assert observation["connection_id"] == telemetry.url and observation["scope"] is None
    assert observation["source"] == "tempo" and observation["trigger"] == "investigation"
    assert observation["trace_id"] == "trace-1" and observation["absence"] == "unknown"
    assert "sampled_trace_not_complete_topology" in observation["limitations"]
    if callee == "checkout":
        assert observation["edges"] == []
    else:
        assert observation["edges"] == [{"caller": "checkout", "callee": callee, "trace_id": "trace-1",
                                         "caller_span_id": "root", "callee_span_id": "child"}]
    evidence = read_rows(app, "topology_refresh_evidence")
    assert {row["source"] for row in evidence} == {"tempo", "prometheus"}
    assert all(row["investigation_evidence_id"] for row in evidence)
    assert {row["connection_id"] for row in evidence} == {telemetry.url}
    assert {str(row["investigation_evidence_id"]) for row in evidence} == {
        item["id"] for item in detail["evidence"] if item["source"] in {"tempo", "prometheus"}
    }
    assert len(app.calls) == 2 and not app.reply_overflow


@pytest.mark.parametrize("gate_outcome", ["write_failure", "cancelled", "stale_owner"])
def test_worker_refresh_is_best_effort_and_rechecks_batch_owner(refresh_app: Any, gate_outcome: str) -> None:
    app, telemetry = refresh_app
    next_model, release_model = threading.Event(), threading.Event()
    failure_text = "SYNTHETIC-REFRESH-ERROR-DO-NOT-LOG"

    def final_reply(_: dict[str, Any]) -> Any:
        next_model.set()
        release_model.wait(10)
        return tool_reply([("report", "submit_report", {
            "coverage": "trace", "certainty": "inconclusive", "conclusion": "Need more evidence",
            "evidence": [], "alternatives": ["unknown"], "gaps": ["more samples"], "recommendations": ["review"],
            "risks": ["sampling"], "recovery_status": "unknown",
        })])

    app.replies = [tool_reply([("trace", "tempo_read_trace", {"trace_id": "trace-1"})]), final_reply]
    identifier, release_reply = start_gated_worker_refresh(app)
    operation_key = json.dumps([[1, "trace"]])
    try:
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as gate:
            if gate_outcome == "write_failure":
                # Fail the derived write at the DB boundary, not the committed tool batch.
                gate.execute(f"""CREATE FUNCTION fail_derived_write() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION '{failure_text}'; END $$""")
                gate.execute("""CREATE TRIGGER fail_derived_write BEFORE INSERT ON service_mapping_refreshes
                    FOR EACH ROW EXECUTE FUNCTION fail_derived_write()""")
                gate.commit()
            gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (identifier + ":" + operation_key,))
            release_reply.set()
            assert next_model.wait(5), "Derived refresh blocked use of the saved batch"
            if gate_outcome == "cancelled":
                response = app.client.post(f"/api/investigations/{identifier}/cancel")
                assert response.status_code == 202 and response.json()["status"] == "cancelling"
            elif gate_outcome == "stale_owner":
                # Inject different current ownership while the old job's derived
                # write is stopped. Do not change or run the recovery workflow.
                with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
                    conn.execute("UPDATE investigations SET worker_run_id=NULL WHERE id=%s", (identifier,))
    finally:
        release_model.set()
    if gate_outcome == "write_failure":
        assert app.independent_detail(identifier)["status"] == "completed_inconclusive"
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        failure_logs = [json.loads(line) for line in app.log_text().splitlines()
                        if '"background_topology_refresh_failed"' in line]
        if failure_logs:
            break
        threading.Event().wait(.05)
    assert len(failure_logs) == 1
    assert {k: failure_logs[0][k] for k in ("investigation_id", "model_round", "error_code")} == {
        "investigation_id": identifier, "model_round": 1, "error_code": "refresh_failed",
    }
    assert failure_text not in app.log_text()
    assert app.client.get("/api/topology/refreshes", params={"investigation_id": identifier}).json() == {"refreshes": []}
    assert read_rows(app, "topology_refresh_evidence") == []
    assert len(telemetry.calls) == 1 and len(app.calls) == 2 and not app.reply_overflow
