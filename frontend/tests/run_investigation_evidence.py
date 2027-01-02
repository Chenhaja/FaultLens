"""Run the linked Investigation View browser tracer against isolated native processes."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
from faultlens.investigations import cleanup_evidence  # noqa: E402
from test_conversation_http import DSN, Harness  # noqa: E402
from test_prometheus_http import PrometheusFixture, configure_conversation_metric, conversation_metric_reply  # noqa: E402
from test_recovery_http import ONCE, supervised  # noqa: E402

REPORT = "已检查 Prometheus 的一次即时观测。单次采样不足以判断服务持续可用性。"
QUERY_PATH = "/api/v1/query?query=up"


def wait_for_browser(browser: subprocess.Popen, marker: Path) -> None:
    deadline = time.monotonic() + 75
    while not marker.exists():
        code = browser.poll()
        if code is not None:
            raise RuntimeError(f"Playwright exited {code} before signaling {marker.name}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Playwright did not signal {marker.name}")
        time.sleep(0.05)


def run() -> None:
    dsn = conninfo_to_dict(DSN)
    if dsn.get("host") != "127.0.0.1" or dsn.get("hostaddr", "127.0.0.1") != "127.0.0.1":
        raise ValueError("Set FAULTLENS_TEST_DSN to the loopback test PostgreSQL instance")
    cli = ROOT / "frontend/node_modules/@playwright/test/cli.js"
    if not cli.is_file() or not (ROOT / "frontend/dist/index.html").is_file():
        raise RuntimeError("Install frontend dependencies and run the frontend build before acceptance")

    with tempfile.TemporaryDirectory(prefix="faultlens-browser-evidence-") as directory:
        app = Harness(Path(directory))
        prometheus = PrometheusFixture()
        browser = worker = None
        try:
            configure_conversation_metric(app, prometheus)
            app.env.update(FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS="2", FAULTLENS_MAX_RESPONSE_BYTES="32768")
            observation = {"status": "success", "data": {"resultType": "vector", "result": [{
                "metric": {"job": "browser-evidence-series", "private_field": "fixture-private-label"},
                "value": [1700000000, "1"],
            }]}}
            prometheus.reply = lambda: ((200, observation) if prometheus.calls == [QUERY_PATH] else (400, {}))
            app.replies = [conversation_metric_reply(), {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": REPORT,
            }}]}]
            app.start()
            env = dict(os.environ, FAULTLENS_BROWSER_URL=app.origin,
                       FAULTLENS_AUTH_USER=app.env["FAULTLENS_AUTH_USER"],
                       FAULTLENS_AUTH_PASSWORD=app.env["FAULTLENS_AUTH_PASSWORD"],
                       FAULTLENS_BROWSER_EVIDENCE_FIXTURE=directory)
            browser = subprocess.Popen([
                "node", str(cli), "test", "tests/investigation-evidence.spec.ts", "--retries=0",
            ], cwd=ROOT / "frontend", env=env)

            # Let the real composer enqueue first. The supervised native Worker
            # then uses Procrastinate's drain option and exits on an empty queue.
            wait_for_browser(browser, app.tmp / "queued")
            worker = supervised(app, ONCE + "\nworker.main()\n")
            wait_for_browser(browser, app.tmp / "snapshot-read")
            assert worker.wait(timeout=20) == 0, app.log_text()
            with ConnectionPool(app.env["FAULTLENS_DATABASE_DSN"]) as pool:
                with pool.connection() as conn:
                    assert conn.execute("""
                        SELECT child_started, exit_code, reconciled_at IS NOT NULL, supervisor_id IS NOT NULL
                        FROM worker_runs
                    """).fetchall() == [(True, 0, True, True)]
                # Drive real retention without sleeping or changing the served API.
                cleanup_evidence(pool, retention_seconds=3600, max_bytes=0)
            (app.tmp / "retired").touch()
            assert browser.wait(timeout=45) == 0, "Playwright acceptance failed after retirement"

            assert len(app.calls) == 2 and not app.reply_overflow, f"Expected two model stub calls, got {len(app.calls)}"
            assert prometheus.calls == [QUERY_PATH], f"Expected one instant query, got {prometheus.calls}"
        finally:
            print(json.dumps({"model_stub_calls": len(app.calls), "model_stub_overflow": app.reply_overflow,
                              "prometheus_stub_calls": len(prometheus.calls), "paid_model_calls": 0}), flush=True)
            try:
                if browser is not None and browser.poll() is None:
                    try:
                        browser.wait(timeout=65)
                    except subprocess.TimeoutExpired:
                        browser.terminate()
                        browser.wait(timeout=10)
                if worker is not None and worker.poll() is None:
                    worker.wait(timeout=20)
            finally:
                prometheus.close()
                app.close()


if __name__ == "__main__":
    run()
