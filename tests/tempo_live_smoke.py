"""Explicitly opt-in, GET-only Tempo smoke; never collected by the default suite.

Run with pytest against this file and FAULTLENS_RUN_TEMPO_SSH_SMOKE=1.
Uses the Conversation Turn Worker, authenticated investigation history reads,
a stub model, and real PostgreSQL.
At most five remote GETs; no remote writes, tunnels, repeat SSH requests, or paid model calls.
Persistent results: <repository root>/.scratch/tempo-smoke-summary.json.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from test_conversation_http import Harness


@pytest.mark.skipif(os.environ.get("FAULTLENS_RUN_TEMPO_SSH_SMOKE") != "1", reason="explicit live authorization required")
def test_real_tempo_persisted_snapshot(tmp_path: Path) -> None:
    target = os.environ["FAULTLENS_TEMPO_SSH_TARGET"]
    assert re.fullmatch(r"[A-Za-z0-9._-]+@cnb\.space", target)
    allowed = {"/api/status/buildinfo", "/api/search/tags", "/api/search/tag/service.name/values", "/api/search"}
    calls: list[dict[str, Any]] = []
    lock = threading.Lock()
    stopped = threading.Event()
    # The wire window itself is no longer than seven days, even after rounding.
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(days=7)
    expected_search = {"query": ["{}"], "start": [str(int(start.timestamp()))], "end": [str(int(end.timestamp()))], "limit": ["2"]}
    summary_path = Path(__file__).resolve().parents[1] / ".scratch" / "tempo-smoke-summary.json"
    repo_root = Path(__file__).resolve().parents[1]
    summary_path.parent.mkdir(exist_ok=True)
    summary: dict[str, Any] = {
        "remote_requests": calls, "paid_model_calls": 0,
        "base_sha": subprocess.check_output(["git", "-C", str(repo_root), "rev-parse", "HEAD"], text=True).strip(),
        "branch": subprocess.check_output(["git", "-C", str(repo_root), "branch", "--show-current"], text=True).strip(),
        "interpreter": sys.executable,
        "python_no_user_site": sys.flags.no_user_site,
        "tokenizer": os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH"),
        "dependencies": {"model": "local HTTP stub", "tempo": "real SSH GET-only relay", "postgresql": "real isolated test schema"},
        "requested_start": start.isoformat(), "requested_end": end.isoformat(),
        "remote_request_limit": 5, "trace_limit": 2, "window_seconds": 604800,
        "microservice_coverage_verified": False, "result": "not_completed",
    }

    class Relay(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            with lock:
                valid_query = parse_qs(parsed.query) == expected_search if parsed.path == "/api/search" else not parsed.query
                if (stopped.is_set() or parsed.path not in allowed or len(calls) >= 5
                        or parsed.fragment or parsed.scheme or parsed.netloc or not valid_query
                        or any(item["path"] == parsed.path for item in calls)):
                    self.send_error(403)
                    return
                entry: dict[str, Any] = {"path": parsed.path, "query": parsed.query}
                calls.append(entry)
            command = "docker exec grafana /usr/bin/curl --silent --show-error --globoff --request GET --connect-timeout 5 --max-time 12 --max-filesize 1000000 --header 'Accept: application/json' --write-out '\\n%{http_code}' " + shlex.quote("http://tempo:3200" + self.path)
            try:
                result = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o", "ConnectionAttempts=1", target, command], capture_output=True, timeout=22)
                entry["ssh_exit_code"] = result.returncode
                if result.returncode:
                    entry["failure_stage"] = "ssh_transport" if result.returncode == 255 else "remote_curl"
                    raise RuntimeError("ssh_or_curl_failed")
                body, code = result.stdout.rsplit(b"\n", 1)
                status = int(code)
                entry.update(status=status, bytes=len(body))
                if status != 200:
                    stopped.set()
                    entry["error"] = body.decode(errors="replace")[:300]
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (OSError, subprocess.TimeoutExpired, RuntimeError, ValueError) as exc:
                stopped.set()
                entry.update(status="relay_failure", error_type=type(exc).__name__)
                self.send_error(502)

        def log_message(self, format: str, *args: Any) -> None:
            return

    relay = ThreadingHTTPServer(("127.0.0.1", 0), Relay)
    thread = threading.Thread(target=relay.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{relay.server_port}"
    app: Harness | None = None

    def tool(name: str, arguments: dict[str, Any], call_id: str) -> dict[str, Any]:
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]}}]}

    def last_tool(body: dict[str, Any]) -> dict[str, Any]:
        assert not stopped.is_set(), "Remote failure latched; no further SSH requests allowed"
        result = json.loads(next(message["content"] for message in reversed(body["messages"]) if message.get("role") == "tool"))
        assert isinstance(result, dict)
        assert result["status"] == "success", result
        return result

    def values(body: dict[str, Any]) -> dict[str, Any]:
        data = last_tool(body)["data"]["data"]
        tags = data.get("tagNames", [])
        summary["tag_count"] = len(tags)
        if not tags:
            summary["service_names"] = []
            summary["tag_discovery_empty"] = True
            return tool("tempo_search", {"query": "{}", "start": start.isoformat(), "end": end.isoformat(), "limit": 2}, "search")
        return tool("tempo_discover", {"operation": "tag_values", "tag": "service.name"}, "values")

    def search(body: dict[str, Any]) -> dict[str, Any]:
        result = last_tool(body)["data"]
        if "traces" in result["data"]:
            return read_trace(result)
        tag_values = result["data"]
        summary["service_names"] = tag_values.get("tagValues", tag_values.get("values", []))
        assert "quickpizza" in summary["service_names"]
        return tool("tempo_search", {"query": "{}", "start": start.isoformat(), "end": end.isoformat(), "limit": 2}, "search")

    def read_trace(result: dict[str, Any]) -> dict[str, Any]:
        traces = result["data"]["traces"]
        assert traces, "Bounded search returned no traces; do not read a stale trace ID"
        assert len(traces) <= 2
        trace_id = traces[0]["traceID"]
        assert re.fullmatch(r"[0-9a-fA-F]{1,32}", trace_id)
        summary.update(selected_trace_id=trace_id, search_trace_count=len(traces), search_completeness=result["completeness"],
                       search_range=result["search_range"], search_compatible=True)
        with lock:
            allowed.add(f"/api/traces/{trace_id}")
        return tool("tempo_read_trace", {"trace_id": trace_id}, "trace")

    def after_search_or_trace(body: dict[str, Any]) -> dict[str, Any]:
        last_message = next(message for message in reversed(body["messages"]) if message["role"] == "tool")
        if last_message["tool_call_id"] == "trace":
            return report_from_trace(body)
        return read_trace(last_tool(body)["data"])

    report_text = "A bounded trace snapshot was acquired; no root cause, recovery, or microservice coverage claim."

    def report_from_trace(body: dict[str, Any]) -> dict[str, Any]:
        # A large retained trace may be represented by a card in the model
        # request. Validate the full span payload through the saved HTTP read.
        assert len(last_tool(body)["evidence_ids"]) == 1
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report_text}}]}

    try:
        build = httpx.get(url + "/api/status/buildinfo", timeout=30, trust_env=False)
        summary["build_status"] = build.status_code
        assert build.status_code == 200, "Read-only SSH relay unavailable; stop before further remote requests"
        info = build.json()
        summary["build"] = {key: info.get(key) for key in ("version", "revision")}
        app = Harness(tmp_path)
        app.env.update(FAULTLENS_TEMPO_URL=url, FAULTLENS_TEMPO_TIMEOUT_SECONDS="30", FAULTLENS_MAX_INPUT_TOKENS="16384", FAULTLENS_MODEL_CONTEXT_TOKENS="16544", FAULTLENS_MAX_CONTEXT_BYTES="65536", FAULTLENS_MAX_RESPONSE_BYTES="65536")
        app.replies = [tool("tempo_discover", {"operation": "tags"}, "tags"), values, search,
                       after_search_or_trace, report_from_trace]
        app.start(worker=True)
        app.wait_for_worker_startup(timeout=30)
        conversation = app.create()
        accepted = app.send(
            conversation, "Read one Tempo trace with metadata and bounded search; do not infer microservice coverage",
        )
        assert accepted.status_code == 202, accepted.text
        deadline = time.monotonic() + 100
        while True:
            turn, = app.history(conversation)["turns"]
            if stopped.is_set() or turn["status"] in {"handed_off", "failed", "cancelled", "succeeded"}:
                break
            assert time.monotonic() < deadline, app.log_text()
            threading.Event().wait(0.1)
        assert turn["id"] == accepted.json()["id"] and turn.get("result_type") == "report", app.log_text()
        investigation_id = turn["investigation_id"]
        summary["investigation_id"] = investigation_id
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        summary["investigation_status"] = detail["status"]
        assert detail["status"] == "completed" and detail["report"] == report_text, app.log_text()
        evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence").json()["evidence"]
        summary["evidence"] = [{key: item.get(key) for key in ("id", "source", "target", "completeness", "status")} for item in evidence]
        trace_evidence = next(item for item in evidence if item["target"] == "trace")
        search_evidence = next(item for item in evidence if item["target"] == "search")
        final_tool_results = [json.loads(message["content"]) for message in app.calls[-1]["body"]["messages"]
                              if message.get("role") == "tool"]
        observed_ids = {item for result in final_tool_results for item in result.get("evidence_ids", [])}
        assert {trace_evidence["id"], search_evidence["id"]} <= observed_ids
        before = len(calls)
        # Disable the relay before readback: stored evidence must not re-query Tempo.
        stopped.set()
        relay.shutdown()
        snapshot = app.client.get(f"/api/investigations/{investigation_id}/evidence/{trace_evidence['id']}")
        assert snapshot.status_code == 200
        value = snapshot.json()["value"]
        spans = [span for batch in value["data"]["batches"] for scope in batch.get("scopeSpans", []) for span in scope.get("spans", [])]
        search_snapshot = app.client.get(f"/api/investigations/{investigation_id}/evidence/{search_evidence['id']}")
        assert search_snapshot.status_code == 200
        assert search_snapshot.json()["value"]["data"]["traces"][0]["traceID"] == summary["selected_trace_id"]
        summary.update(snapshot_readback=True, search_snapshot_readback=True, snapshot_completeness=snapshot.json()["completeness"], span_count=len(spans), span_ids=[span.get("spanId") for span in spans], parent_span_ids=[span.get("parentSpanId") for span in spans], report_turn_links_snapshot=True, readback_remote_requests=len(calls) - before)
        assert spans and len(calls) == before
        expected_model_calls = 4 if summary.get("tag_discovery_empty") else 5
        assert len(app.calls) == expected_model_calls and not app.reply_overflow
        assert 4 <= len(calls) <= 5 and all(item["status"] == 200 for item in calls)
        summary["result"] = "passed"
    finally:
        stopped.set()
        relay.shutdown()
        relay.server_close()
        thread.join(timeout=2)
        if app is not None:
            summary["stub_model_calls"] = len(app.calls)
            app.close()
        summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print("TEMPO_SMOKE_SUMMARY=" + json.dumps(summary))
