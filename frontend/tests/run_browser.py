"""复用产品测试环境运行浏览器，不替换 HTTP、业务或 Worker。"""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
from legacy_handoff_fixture import LegacyEvidence, seed_legacy_completed_investigation  # noqa: E402
from test_conversation_http import Harness, runtime_items  # noqa: E402
from test_prometheus_http import PrometheusFixture, configure_conversation_metric, conversation_metric_reply  # noqa: E402
from test_recovery_http import ONCE, supervised  # noqa: E402


def run_large_answer(app: Harness, env: dict[str, str], cli: Path, config: Path, expired_sequence: int | None = None) -> None:
    """通过浏览器确认临时正文完整或显式失效后才释放正式成功事务。

    Args:
        app: 已启动的隔离产品环境，响应字节限额须允许大正文。
        env: 浏览器进程环境。
        cli: 现有 Playwright 入口。
        config: 浏览器配置路径。
        expired_sequence: 可选过期编号，以真实 PG 写入故障模拟 TTL 缺口。

    Returns:
        无返回值；断线重播与正式接续不得额外调用模型替身。

    Raises:
        subprocess.CalledProcessError: 浏览器未按约定展示临时或正式正文。
        AssertionError: 模型调用数量不符合单次约束。
    """
    app.reply = {"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": '\u0001"\\\n中🙂' * 7000}}]}
    marker = app.tmp / f"release-large-answer-{expired_sequence}"
    calls_before = len(app.calls)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], autocommit=True) as gate:
        gate.execute("SELECT pg_advisory_lock(20201206)")
        gate.execute("CREATE FUNCTION pause_large_answer() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.role='assistant' THEN PERFORM pg_advisory_xact_lock(20201206); END IF; RETURN NEW; END $$")
        gate.execute("CREATE TRIGGER pause_large_answer BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION pause_large_answer()")
        if expired_sequence is not None:
            gate.execute("CREATE FUNCTION expire_fragment() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.sequence=TG_ARGV[0]::integer THEN NEW.expires_at=clock_timestamp()-interval '1 second'; END IF; RETURN NEW; END $$")
            gate.execute(psycopg.sql.SQL("CREATE TRIGGER expire_fragment BEFORE INSERT ON temporary_fragments FOR EACH ROW EXECUTE FUNCTION expire_fragment({})").format(psycopg.sql.Literal(str(expired_sequence))))
        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                pending = executor.submit(subprocess.run, ["node", str(cli), "test", "--config", str(config),
                    "--grep", "实时大正文" if expired_sequence is None else "实时过期片段"], cwd=ROOT / "frontend",
                    env=dict(env, FAULTLENS_BROWSER_RELEASE_FILE=str(marker),
                             FAULTLENS_BROWSER_EXPIRED_SEQUENCE=str(expired_sequence)), check=True)
                try:
                    deadline = time.monotonic() + 45
                    while not pending.done() and not marker.exists() and time.monotonic() < deadline:
                        threading.Event().wait(0.02)
                    if marker.exists():
                        assert gate.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event='advisory' AND query LIKE 'INSERT INTO messages%'").fetchone()[0] == 1
                finally:
                    gate.execute("SELECT pg_advisory_unlock(20201206)")
                pending.result(timeout=45)
        finally:
            if expired_sequence is not None:
                gate.execute("DROP TRIGGER expire_fragment ON temporary_fragments")
                gate.execute("DROP FUNCTION expire_fragment()")
            gate.execute("DROP TRIGGER pause_large_answer ON messages")
            gate.execute("DROP FUNCTION pause_large_answer()")
            gate.execute("SELECT pg_advisory_unlock_all()")
    assert len(app.calls) == calls_before + 1, "大正文接续不得重复调用模型"


def run_conversation_handoff(app: Harness, env: dict[str, str], cli: Path, config: Path) -> None:
    """Exercise a browser handoff and its continuation with exactly three model calls."""
    opening = "服务为什么变慢？"
    question = "超时从什么时候开始？"
    followup = "从 14:00 开始出现超时。"
    report = "用户反馈 14:00 起出现超时，现有信息不足以确定原因。\n建议核对该时段的队列等待时间。"
    read_call_id = "browser-read-original"
    release_file = app.tmp / "release-clarification-turn"

    def read_original(request: dict[str, Any]) -> dict[str, Any]:
        assert request["messages"][-3:] == [
            {"role": "user", "content": opening},
            {"role": "assistant", "content": question},
            {"role": "user", "content": followup},
        ]
        scope, = runtime_items(request, "running_investigation")
        investigation_id = scope["data"]["investigation_id"]
        # Message IDs are omitted from provider history; use the public view's origin ID.
        response = app.client.get(f"/api/investigations/{investigation_id}")
        response.raise_for_status()
        message_id = response.json()["source_message_id"]
        deadline = time.monotonic() + 25
        while not release_file.exists() and time.monotonic() < deadline:
            threading.Event().wait(0.05)
        assert release_file.exists(), "Browser did not verify the accepted input before the reply"
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": read_call_id, "type": "function", "function": {"name": "read_context_message", "arguments": json.dumps({
                "message_id": message_id, "offset": 0,
            })},
        }]}}]}

    calls_before = len(app.calls)
    app.replies = [
        {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": [{
            "id": "browser-ask-user", "type": "function", "function": {"name": "ask_user", "arguments": json.dumps({
                "question": question, "missing_information_significance": "用于限定核查时段。",
            })},
        }]}}]},
        read_original,
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": report}}]},
    ]
    subprocess.run(["node", str(cli), "test", "--config", str(config),
                    "--grep", "自然语言问题可交接调查并阅读正式报告后返回会话$"],
                   cwd=ROOT / "frontend", env=dict(env, FAULTLENS_BROWSER_RELEASE_FILE=str(release_file)),
                   check=True, timeout=120)
    assert len(app.calls) == calls_before + 3 and not app.reply_overflow, (
        f"会话调查交接与续接应恰好调用模型替身 3 次，实际 {len(app.calls) - calls_before} 次"
    )
    tool_result = app.calls[-1]["body"]["messages"][-1]
    assert (tool_result["role"], tool_result["tool_call_id"]) == ("tool", read_call_id)
    original = json.loads(tool_result["content"])
    assert (original["kind"], original["source"], original["content"], original["complete"]) == (
        "original_message", "user", opening, True,
    )


def run_shared_entry(app: Harness, env: dict[str, str], cli: Path, config: Path) -> None:
    """Verify that an ordinary reply through the shared entry sends one unmodified message."""
    calls_before = len(app.calls)
    app.replies = [{"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": "延迟分位数表示给定比例的请求在多长时间内完成。",
    }}]}]
    subprocess.run(["node", str(cli), "test", "--config", str(config),
                    "--grep", "独立入口使用共享输入框原样发送普通消息且不关联调查$"],
                   cwd=ROOT / "frontend", env=env, check=True, timeout=120)
    assert len(app.calls) == calls_before + 1 and not app.reply_overflow
    assert app.calls[-1]["body"]["messages"][-1] == {
        "role": "user", "content": "  请解释什么是延迟分位数。\n只需概念说明。  ",
    }


def run_legacy_details(app: Harness, prometheus: PrometheusFixture, env: dict[str, str], cli: Path, config: Path) -> None:
    """Read completed pre-cutover reports and snapshots without running a legacy job."""
    calls_before = len(app.calls)
    investigation_id = seed_legacy_completed_investigation(app, "服务为什么变慢？", report={
        "coverage": "仅有用户描述", "certainty": "inconclusive", "conclusion": "现有信息不足以确定原因",
        "alternatives": ["其他原因未知"], "gaps": ["缺少现场观测"], "recommendations": ["补充指标与日志"],
        "risks": ["不构成根因确认"], "recovery_status": "未验证",
    })
    subprocess.run(["node", str(cli), "test", "--config", str(config),
                    "--grep", "旧版独立调查详情可刷新读取报告且不生成会话消息$"],
                   cwd=ROOT / "frontend", env=dict(env, FAULTLENS_BROWSER_LEGACY_INVESTIGATION_ID=investigation_id),
                   check=True, timeout=120)
    assert len(app.calls) == calls_before and not app.reply_overflow
    assert not prometheus.calls
    snapshot = LegacyEvidence(
        tool_name="prometheus_query", source="prometheus", target="query", query="up",
        value={"status": "success", "data": {"resultType": "vector", "result": [
            {"metric": {"job": "historical-browser"}, "value": [1700000000, "1"]},
        ]}},
    )
    investigation_id = seed_legacy_completed_investigation(app, "服务为什么变慢？", evidence=[snapshot], report={
        "coverage": "Prometheus 即时查询", "certainty": "conclusive", "conclusion": "快照支持当前判断",
        "alternatives": ["其他原因"], "gaps": ["缺少区间趋势"], "recommendations": ["继续观察"],
        "risks": ["快照有限"], "recovery_status": "未验证",
    })
    subprocess.run(["node", str(cli), "test", "--config", str(config),
                    "--grep", "Prometheus证据报告提供可点击历史快照$"],
                   cwd=ROOT / "frontend", env=dict(env, FAULTLENS_BROWSER_LEGACY_INVESTIGATION_ID=investigation_id),
                   check=True, timeout=120)
    assert len(app.calls) == calls_before and not app.reply_overflow
    assert not prometheus.calls, "Reading historical snapshots must not query Prometheus"


def run_tool_progress(interrupted: bool) -> None:
    """Run the real Chrome progress scenario with a supervised native Worker."""
    with tempfile.TemporaryDirectory(prefix="faultlens-browser-tool-progress-") as directory:
        app = Harness(Path(directory))
        upstream = PrometheusFixture()
        browser = worker = None
        release = threading.Event()
        try:
            configure_conversation_metric(app, upstream)
            app.env.update(FAULTLENS_CONVERSATION_CONCURRENCY="2", FAULTLENS_PROMETHEUS_TIMEOUT_SECONDS="45")
            first = conversation_metric_reply("slow_metric", "slow-wire")
            first["choices"][0]["message"]["tool_calls"].extend(
                conversation_metric_reply("fast_metric", "fast-wire")["choices"][0]["message"]["tool_calls"],
            )
            app.replies = [first, *([] if interrupted else [{"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": "两项读取已结束。",
            }}]}])]
            upstream.payload = {"status": "success", "data": {"resultType": "vector", "result": [{
                "metric": {"job": "hidden_observation_output"}, "value": [1700000000, "1"],
            }]}}

            def hold_slow(path: str) -> None:
                if "query=slow_metric" in path:
                    release.wait(40)

            upstream.on_request = hold_slow
            app.start()
            env = dict(os.environ, FAULTLENS_BROWSER_URL=app.origin,
                       FAULTLENS_AUTH_USER=app.env["FAULTLENS_AUTH_USER"],
                       FAULTLENS_AUTH_PASSWORD=app.env["FAULTLENS_AUTH_PASSWORD"],
                       FAULTLENS_TOOL_PROGRESS_FIXTURE=directory)
            browser = subprocess.Popen([
                "node", str(ROOT / "frontend/node_modules/@playwright/test/cli.js"), "test", "tests/realtime.spec.ts",
                "--grep", "中断后刷新保留" if interrupted else "快工具独立更新", "--retries=0",
            ], cwd=ROOT / "frontend", env=env)
            def wait_for_browser_marker(name: str, seconds: int) -> None:
                deadline = time.monotonic() + seconds
                while not (app.tmp / name).exists():
                    assert browser is not None and browser.poll() is None, f"Chrome stopped before {name}"
                    assert time.monotonic() < deadline, f"Chrome did not reach {name}\n{app.log_text()}"
                    threading.Event().wait(0.05)

            wait_for_browser_marker("queued", 20)
            child = ONCE
            if interrupted:
                # Exit the Worker only after the slow query comes back from the
                # local stub; Supervisor supplies the real confirmed-exit proof.
                child += '''
import os
from faultlens.prometheus import PrometheusAdapter
request = PrometheusAdapter._request
def exit_after_slow(self, endpoint, params):
    result = request(self, endpoint, params)
    if isinstance(params, dict) and params.get("query") == "slow_metric":
        os._exit(74)
    return result
PrometheusAdapter._request = exit_after_slow
'''
            worker = supervised(app, child + "\nworker.main()\n")
            wait_for_browser_marker("release", 35)
            release.set()
            assert worker.wait(timeout=25) == (74 if interrupted else 0), app.log_text()
            (app.tmp / "settled").touch()
            assert browser.wait(timeout=35) == 0, "Real Chrome tool progress scenario failed"
            if interrupted:
                assert app.log_text().count('"event": "turn.started"') == 1
                assert '"event": "turn.finished"' not in app.log_text()
            assert len(app.calls) == (1 if interrupted else 2) and not app.reply_overflow
            assert sorted(upstream.calls) == ["/api/v1/query?query=fast_metric", "/api/v1/query?query=slow_metric"]
            print(json.dumps({"scenario": "interrupted" if interrupted else "completed", "model_stub_calls": len(app.calls),
                              "observation_stub_calls": len(upstream.calls), "paid_model_calls": 0}), flush=True)
        finally:
            release.set()
            try:
                if worker is not None and worker.poll() is None:
                    worker.wait(timeout=50)  # Let the supervisor reap its own child.
                if browser is not None and browser.poll() is None:
                    browser.terminate()
                    browser.wait(timeout=10)
            finally:
                upstream.close()
                app.close()


def run() -> None:
    """启动隔离产品环境，逐个外部模型场景执行浏览器验收。

    Raises:
        subprocess.CalledProcessError: 任一浏览器场景不通过。
        AssertionError: 实际模型调用或敏感字段检查不符合预期。
    """
    os.environ.setdefault("PGPASSFILE", str(Path.home() / ".pgpass"))
    if os.environ.get("FAULTLENS_BROWSER_TOOL_PROGRESS_ONLY") == "1":
        for interrupted in (False, True):
            run_tool_progress(interrupted)
        return
    with tempfile.TemporaryDirectory(prefix="faultlens-browser-") as directory:
        app = Harness(Path(directory))
        prometheus = PrometheusFixture()
        try:
            context_only = os.environ.get("FAULTLENS_BROWSER_CONTEXT_ONLY") == "1"
            shared_composer_only = os.environ.get("FAULTLENS_BROWSER_SHARED_COMPOSER_ONLY") == "1"
            app.env["FAULTLENS_MAX_RESPONSE_BYTES"] = "262144"
            # Handoff browser checks hold a single model response until after refresh.
            if not context_only:
                app.env["FAULTLENS_MODEL_TIMEOUT_SECONDS"] = "30"
            app.env["FAULTLENS_MAX_INPUT_TOKENS"] = "1800" if context_only else "8192"
            app.env["FAULTLENS_MODEL_CONTEXT_TOKENS"] = "2400" if context_only else "8320"
            app.env["FAULTLENS_MAX_CONTEXT_BYTES"] = "100000" if context_only else "32768"
            if not context_only:
                app.env["FAULTLENS_PROMETHEUS_URL"] = prometheus.url
                if not shared_composer_only:
                    app.env["FAULTLENS_LOKI_URL"] = prometheus.url
            if context_only:
                app.env.pop("FAULTLENS_PROMETHEUS_URL", None)
                app.env.pop("FAULTLENS_LOKI_URL", None)
                def context_reply(request: dict[str, Any]) -> dict[str, Any]:
                    if not request.get("tools"):
                        content = "User statements: release 1.2 was corrected to release 1.3; not observed evidence."
                    else:
                        content = "Acknowledged. " + "ordinary background detail " * 40
                    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}]}
                app.reply = context_reply
            ui_only = os.environ.get("FAULTLENS_BROWSER_UI_ONLY") == "1"
            http_health_only = os.environ.get("FAULTLENS_BROWSER_HTTP_HEALTH_ONLY") == "1"
            legacy_history_only = os.environ.get("FAULTLENS_BROWSER_LEGACY_HISTORY_ONLY") == "1"
            app.start(worker=not (ui_only or http_health_only or legacy_history_only))
            env = dict(os.environ, FAULTLENS_BROWSER_URL=app.origin,
                       FAULTLENS_AUTH_USER=app.env["FAULTLENS_AUTH_USER"],
                       FAULTLENS_AUTH_PASSWORD=app.env["FAULTLENS_AUTH_PASSWORD"])
            cli = ROOT / "frontend/node_modules/@playwright/test/cli.js"
            config = ROOT / "frontend/playwright.config.ts"
            if shared_composer_only:
                run_shared_entry(app, env, cli, config)
                run_conversation_handoff(app, env, cli, config)
                run_legacy_details(app, prometheus, env, cli, config)
                assert len(app.calls) == 4 and not app.reply_overflow
                print(json.dumps({"event": "shared_composer_browser_completed", "scenarios": 4,
                                  "model_stub_calls": len(app.calls), "prometheus_stub_calls": len(prometheus.calls),
                                  "paid_model_calls": 0}), flush=True)
                return
            if os.environ.get("FAULTLENS_BROWSER_HANDOFF_ONLY") == "1":
                run_conversation_handoff(app, env, cli, config)
                assert not prometheus.calls
                return
            if legacy_history_only:
                run_legacy_details(app, prometheus, env, cli, config)
                return
            if http_health_only:
                subprocess.run(["node", str(cli), "test", "--config", str(config),
                                "--grep", "HTTP health approval binds"], cwd=ROOT / "frontend", env=env, check=True, timeout=120)
                assert app.calls == [], "HTTP health authorization UI must not call the model"
                return
            if ui_only:
                subprocess.run(["node", str(cli), "test", "--config", str(config),
                                "--grep", "持久纳入回执|运行中的轮次忽略|旧版补充丢失回执|历史调查问题|旧问题回答可显式重传|旧版未确认提交|取消调查显示取消进度"],
                               cwd=ROOT / "frontend", env=env, check=True, timeout=120)
                assert not app.calls, "Mocked UI checks must not call the model"
                return
            if context_only:
                subprocess.run(["node", str(cli), "test", "--config", str(config),
                                "--grep", "长普通会话压缩"], cwd=ROOT / "frontend", env=env, check=True, timeout=120)
                assert len([call for call in app.calls if not call["body"].get("tools")]) > 0
                assert any(
                    message.get("role") == "user" and str(message.get("content", "")).startswith("Summarize historical context,")
                    for call in app.calls for message in call["body"]["messages"]
                ), "Long ordinary conversation must use the summary generation path"
                assert not app.reply_overflow
                return
            if os.environ.get("FAULTLENS_BROWSER_EXPIRED_ONLY") == "1":
                for sequence in (1, 2, 3):
                    run_large_answer(app, env, cli, config, expired_sequence=sequence)
                return
            if os.environ.get("FAULTLENS_BROWSER_LARGE_ONLY") == "1":
                run_large_answer(app, env, cli, config)
                return
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "刷新后读取"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 1, "刷新或页面交互导致重复模型请求"
            assert app.calls[0]["body"]["messages"][-1]["content"] == "请简要介绍可观测性"
            app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": None}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "缺失必要回答"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 2, "失败被隐式重试或刷新重新调用了模型"
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "网络断开时保留草稿"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 2, "断网后出现自动补发"
            app.reply = {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": '<script>window.faultlensInjected = true</script>\n' + "历史长材料\n" * 70}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "窄矮视口"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 3
            app.reply = {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": "模型审计回答"}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "实时双标签"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 4, "实时订阅不得重复调用模型"
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "实时收到变化|实时游标失效|实时切换视图|实时解析|实时半帧|实时认证"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 5, "读取失败或切换视图不得新增模型调用"
            app.delay = 1.2
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "实时临时进展"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 6, "临时展示不得启动新的模型尝试"
            app.delay = 0
            app.reply = {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": "历史长材料\n" * 70}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "实时离底"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 8, "阅读交互不得重复生成"
            run_large_answer(app, env, cli, config)
            for sequence in (1, 2, 3):
                run_large_answer(app, env, cli, config, expired_sequence=sequence)
            assert len(app.calls) == 12, "20号实时场景计数发生变化"
            realtime_calls = len(app.calls)
            app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "模型审计回答"}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "断网重发"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 16, "结果不明主动重传重复执行了模型"
            app.delay = 1
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "双标签服务端拒收"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 17, "拒收后出现自动补发"
            app.reply = {}
            app.delay = 0.7
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "主动重试"], cwd=ROOT / "frontend", env=env, check=True)
            assert 19 <= len(app.calls) <= 20, "重试或取消产生了额外模型调用"
            before = len(app.calls)
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "敏感正文不残留"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == before, "拒收或结果不明后出现自动补发"
            issue21_calls = len(app.calls)
            run_legacy_details(app, prometheus, env, cli, config)
            run_conversation_handoff(app, env, cli, config)
            assert not prometheus.calls, "Reading historical reports and continuing the canonical investigation must not query Prometheus"
            loki_calls_before = len(app.calls)
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "Loki connection capabilities"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == loki_calls_before, "Loki capability UI must not trigger model calls"
            shared_composer_calls_before = len(app.calls)
            run_shared_entry(app, env, cli, config)
            assert not prometheus.calls, "A plain conversation must not query Prometheus"
            assert not app.reply_overflow
            print(json.dumps({"event": "browser_acceptance_completed", "scenarios": 41,
                              "issue20_scenarios": 18, "issue21_scenarios": 20, "issue23_scenarios": 2, "issue24_scenarios": 1, "issue25_scenarios": 3, "shared_scenarios": 4,
                              "issue76_candidate_scenarios": 1,
                              "model_stub_calls": len(app.calls), "shared_baseline_stub_calls": 3,
                              "issue20_additional_stub_calls": realtime_calls - 3,
                              "issue21_additional_stub_calls": issue21_calls - realtime_calls,
                              "issue23_additional_stub_calls": shared_composer_calls_before - issue21_calls,
                              "issue76_candidate_stub_calls": len(app.calls) - shared_composer_calls_before,
                              "paid_model_calls": 0}, ensure_ascii=False), flush=True)
        finally:
            prometheus.close()
            app.close()


if __name__ == "__main__":
    run()
