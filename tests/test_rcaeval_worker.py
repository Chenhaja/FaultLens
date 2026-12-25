import json
import hashlib
import os
import time
from pathlib import Path
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app
from faultlens.investigations import SUBMIT_REPORT_TOOL


def run_case(app, tmp_path, responses, *, max_input_tokens=8192, topology_artifact=None, topology_source_id=None, worker_source=None):
    case = tmp_path / "case"
    case.mkdir()
    cid = "re2-ob-" + "4" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    split = tmp_path / "split.json"
    source_id = "re2-ob-" + "5" * 32
    smoke = [cid, source_id, *["re2-ob-" + f"{i:032x}" for i in range(3, 7)]]
    split.write_text(json.dumps({"splits": {"development": smoke, "validation": [], "test": []}, "smoke": smoke}))
    if topology_artifact:
        artifact_data = json.loads(topology_artifact.read_text())
        artifact_data["provenance"].update({
            "source_case_id": topology_source_id or source_id,
            "trace_sha256": "a" * 64,
            "observation_start_us": 1,
            "observation_end_us": 2,
            "split_sha256": hashlib.sha256(split.read_bytes()).hexdigest(),
            "generation": "faultlens-refresh-topology-v1",
        })
        topology_artifact.write_text(json.dumps(artifact_data))
    app.replies = responses
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS=str(max_input_tokens),
        FAULTLENS_MAX_OUTPUT_TOKENS="128", FAULTLENS_MODEL_CONTEXT_TOKENS=str(max_input_tokens + 128),
        FAULTLENS_TOKEN_RESERVE="1", FAULTLENS_MAX_CONTEXT_BYTES="262144", FAULTLENS_MAX_RESPONSE_BYTES="32768",
        FAULTLENS_TOKENIZER_PATH=os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"))
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    iid = created.json()["id"]
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split),
        FAULTLENS_RCAEVAL_TOPOLOGY_CONDITION="warm" if topology_artifact else "cold",
        **({"FAULTLENS_RCAEVAL_TOPOLOGY_ARTIFACT": str(topology_artifact)}
           if topology_artifact else {}))
    app.worker(worker_source or "import faultlens.rcaeval_worker as worker; worker.main()")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        row = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()
    assert row is not None, (detail, app.log_text())
    return detail, row[0]


def test_cold_evaluator_has_no_topology_context(tmp_path: Path, app: Harness):
    detail, result = run_case(app, tmp_path, [report_reply()])
    assert detail["status"] == "completed_inconclusive"
    messages = app.calls[0]["body"]["messages"]
    context = "\n".join(message.get("content", "") for message in messages)
    assert "Historical topology (not current evidence)" not in context
    assert result["topology_condition"] == "cold"


@pytest.mark.parametrize("source_digit", ["4", "5", "9"])
def test_warm_evaluator_receives_case_id_agnostic_topology(tmp_path: Path, app: Harness, source_digit: str):
    source_id = "re2-ob-" + source_digit * 32
    artifact = tmp_path / "historical-topology.json"
    artifact.write_text(json.dumps({
        "schema_version": 1, "system": "Online Boutique",
        "topology": [{"caller": "frontend", "callee": "checkout", "observations": 2}],
        "limitations": ["historical_not_current_evidence"],
        "provenance": {"source_case_id": "re2-ob-" + "9" * 32},
    }))
    detail, result = run_case(app, tmp_path, [report_reply()], topology_artifact=artifact,
                             topology_source_id=source_id)
    assert detail["status"] == "completed_inconclusive"
    messages = app.calls[0]["body"]["messages"]
    context = "\n".join(message.get("content", "") for message in messages)
    assert "Historical topology (not current evidence)" in context
    assert "frontend" in context and "checkout" in context
    assert source_id not in context
    # Generic evidence-provenance instructions are stable prompt text, not a
    # leak of the private topology artifact's serialized metadata.
    for private_key in ("provenance", "source_case_id", "trace_sha256", "observation_start_us",
                        "observation_end_us", "split_sha256", "generation"):
        assert json.dumps(private_key) not in context
    assert result["topology_condition"] == "warm"


def report_reply():
    return reply("submit_report", coverage="描述受限", certainty="inconclusive", conclusion="无法确定",
        evidence=[], alternatives=["未知"], gaps=["缺日志"], recommendations=["补充数据"], risks=["未验证"], recovery_status="未知")


def report_with_fragmented_sse(report):
    arguments = report["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
    call = {"index": 0, "id": "call-report-large", "type": "function",
            "function": {"name": "submit_report", "arguments": ""}}
    chunks = [{"choices": [{"index": 0, "delta": {"role": "assistant", "tool_calls": [call]}, "finish_reason": None}]}]
    chunks.extend({"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "function": {"arguments": char}}]}, "finish_reason": None}]}
                 for char in arguments)
    chunks.append({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})
    return ("".join("data: " + json.dumps(chunk, ensure_ascii=False) + "\n\n" for chunk in chunks)
            + "data: [DONE]\n\n").encode()


def test_invalid_report_repair_is_submit_only(app: Harness, tmp_path: Path):
    detail, result = run_case(app, tmp_path, [reply("submit_report"), reply("describe_case")])
    assert detail["status"] == "failed"
    assert result["delivery_status"] == "no_report"
    assert result["termination_reason"] == "observation_not_allowed"
    assert result["total_api_calls"] == len(app.calls) == 2
    assert [tool["function"]["name"] for tool in app.calls[1]["body"]["tools"]] == ["submit_report"]
    assert not app.reply_overflow


def test_input_token_limit_failure_persists_context_before_model_request(app: Harness, tmp_path: Path):
    detail, result = run_case(app, tmp_path, [], max_input_tokens=100)

    assert detail["status"] == "failed"
    assert result["termination_reason"] == "input_token_limit"
    assert app.calls == []
    snapshot = result["failure_context_snapshot"]
    assert snapshot["diagnostics"]["stage"] == "context_preparation"
    assert snapshot["diagnostics"]["failure_code"] == "input_token_limit"
    assert snapshot["diagnostics"]["durable_message_count"] == len(snapshot["durable_messages"])
    assert snapshot["diagnostics"]["request_message_count"] == len(snapshot["model_request_messages"])
    assert snapshot["diagnostics"]["estimated_input_tokens"] > snapshot["diagnostics"]["max_input_tokens"]
    assert snapshot["diagnostics"]["token_reserve"] == 1
    assert snapshot["diagnostics"]["compaction_completed"] is False
    assert [(item["role"], item.get("content")) for item in snapshot["durable_messages"]] == [
        (item["role"], item.get("content")) for item in snapshot["model_request_messages"]
    ]
    assert any("anonymous offline evaluator case" in message.get("content", "")
               for message in snapshot["model_request_messages"])


def test_denied_evaluator_tool_persists_only_hashed_diagnostic(app: Harness, tmp_path: Path):
    denied_name = "unauthorized_tool_name"
    detail, result = run_case(app, tmp_path, [reply(denied_name)])
    assert detail["status"] == "failed", (detail, app.log_text())
    assert result["termination_reason"] == "evaluator_tool_denied"
    assert result["denied_tool_name_diagnostics"] == [{
        "sha256": hashlib.sha256(denied_name.encode()).hexdigest(),
        "length": len(denied_name),
    }]
    assert denied_name not in json.dumps(result)
    snapshot = result["failure_context_snapshot"]
    assert snapshot["diagnostics"]["stage"] == "model_request"
    assert snapshot["diagnostics"]["request_message_count"] == len(snapshot["model_request_messages"])
    assert any("anonymous offline evaluator case" in message.get("content", "")
               for message in snapshot["model_request_messages"])
    assert denied_name not in json.dumps(snapshot)


def test_parallel_allowed_evaluator_tools_execute_as_one_decision_round(app: Harness, tmp_path: Path):
    batch = reply("list_metrics")
    batch["choices"][0]["message"]["tool_calls"].append({
        "id": "call-call-graph", "type": "function",
        "function": {"name": "call_graph", "arguments": "{}"},
    })

    def submit_report(body: dict[str, object]) -> dict[str, object]:
        evidence_ids = [
            evidence_id
            for message in body["messages"]
            if message.get("role") == "tool"
            for evidence_id in json.loads(message["content"]).get("evidence_ids", [])
        ]
        return reply("submit_report", coverage="匿名案例", certainty="inconclusive",
            conclusion="固定案例的批量只读工具结果已检查，但不能确认根因。",
            evidence=evidence_ids, alternatives=["其他原因未知"], gaps=["stub 数据不代表真实诊断"],
            recommendations=["检查现场观测"], risks=["不构成根因确认"], recovery_status="未验证")

    detail, result = run_case(app, tmp_path, [batch, submit_report])
    assert detail["status"] == "completed_inconclusive", (detail, app.log_text())
    assert len(app.calls) == 2 and not app.reply_overflow
    assert result["termination_reason"] == "report_submitted"
    assert result["decision_rounds"] == 2
    assert result["total_api_calls"] == 2
    assert result["tool_calls"] == 2
    assert result["evidence_count"] == 2
    assert result["model_call_events"][0]["decision_round"] == 1
    assert result["model_call_events"][0]["response_tool_names"] == ["list_metrics", "call_graph"]
    assert result["model_call_events"][0]["tool_call_count"] == 2
    assert result["model_call_events"][1]["final_submission"] is False
    first_results = [message for message in app.calls[1]["body"]["messages"]
                     if message.get("role") == "tool"]
    assert [message["tool_call_id"] for message in first_results] == ["call-list_metrics", "call-call-graph"]
    assert len(detail["report"]["evidence"]) == 2
    assert not result.get("denied_tool_call_reason")


def test_case_timeout_is_terminal_without_retry_or_submission(app: Harness, tmp_path: Path):
    """The real Worker persists a 900-second timeout without a retry or final report call."""
    case = tmp_path / "timeout-case"
    case.mkdir()
    cid = "re2-ob-" + "5" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    split = tmp_path / "timeout-split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    app.env.update(
        FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS="8192",
        FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="262144",
        FAULTLENS_MAX_RESPONSE_BYTES="32768",
    )
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    assert created.status_code == 202, created.text
    iid = created.json()["id"]
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker("import inspect, time; import faultlens.rcaeval_worker as worker; "
        "namespace = {}; exec(\"class Clock:\\n    started_case = False\\n    def monotonic(self):\\n        frame = inspect.currentframe()\\n        while frame is not None:\\n            if frame.f_code.co_name == 'execute_investigation_attempt':\\n                if not self.started_case:\\n                    self.started_case = True\\n                    return 0.0\\n                return 901.0\\n            frame = frame.f_back\\n        return time.monotonic()\", {'inspect': inspect, 'time': time}, namespace); "
        "worker.time = namespace['Clock'](); worker.main()")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    assert detail["status"] == "failed", detail
    assert app.calls == [], app.log_text()
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()
    assert result is not None
    persisted = result[0]
    assert persisted["case_timeout_seconds"] == 900
    assert persisted["case_id"] == cid
    assert persisted["elapsed_seconds"] >= 0
    assert persisted["estimated_input_tokens_total"] > 0
    assert persisted["budget_trigger"] == "timeout"
    assert persisted["termination_reason"] == "case_timeout"
    assert persisted["delivery_status"] == "no_report"
    assert persisted["outcome"] == "timeout"
    assert persisted["total_api_calls"] == 0
    assert persisted["model_calls"] == 0
    assert persisted["submit_calls"] == 0
    assert not app.reply_overflow


def reply(name, **args):
    return {'choices': [{'finish_reason': 'tool_calls', 'message': {'role': 'assistant', 'content': None, 'tool_calls': [
        {'id': 'call-' + name, 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(args)}}]}}]}


@pytest.mark.parametrize('ranking', [['frontend'], None], ids=['ranked', 'omitted'])
def test_blind_worker(app: Harness, tmp_path: Path, ranking):
    case = tmp_path / 'PRIVATE_PATH_SENTINEL'
    case.mkdir()
    cid = 're2-ob-' + '1' * 32
    (case / 'task.json').write_text(json.dumps({'case_id': cid, 'dataset': 're2-ob', 'schema_version': 1,
        'system': 'Online Boutique', 'inject_time': 1700000000, 'standard_window': {'start': 1699999400, 'end': 1700000600}, 'files': {}}))
    app.replies = [reply('describe_case'), reply('search_logs'), reply('submit_report', coverage='仅案例描述', certainty='inconclusive', conclusion='无法确定', evidence=[], alternatives=['未知'], gaps=['缺日志'], recommendations=['补充日志'], risks=['未验证'], recovery_status='未知', **({} if ranking is None else {'service_ranking': ranking}))]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS='8192', FAULTLENS_MODEL_CONTEXT_TOKENS='8320', FAULTLENS_MAX_CONTEXT_BYTES='32768', FAULTLENS_MAX_RESPONSE_BYTES='32768')
    app.start()
    result = app.client.post('/api/investigations', json={'submission_id': str(uuid4()), 'question': 'PRIVATE_ANSWER_SENTINEL'})
    assert result.status_code == 202
    iid = result.json()['id']
    split = tmp_path / 'split.private.json'
    split.write_text(json.dumps({'splits': {'development': [cid], 'validation': [], 'test': []}}))
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case), FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker("import faultlens.rcaeval_worker as worker; worker.main()")
    url = '/api/investigations/' + iid
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        detail = app.client.get(url).json()
        if detail['status'] not in ('queued', 'running'):
            break
        time.sleep(.05)
    assert app.calls, str(detail) + app.log_text()
    for call in app.calls:
        assert {t['function']['name'] for t in call['body']['tools']} == {'describe_case', 'list_metrics', 'get_metric', 'search_logs', 'trace_summary', 'call_graph', 'submit_report'}
        assert 'PRIVATE_' not in json.dumps(call['body'])
    assert "at most one tool call in each assistant response" not in app.calls[0]["body"]["messages"][0]["content"]
    assert detail['status'] == 'completed_inconclusive', detail
    assert 'unavailable' in json.dumps(app.calls[2]['body']['messages'])
    assert 'rcaeval' in app.client.get(url + '/evidence').text
    from faultlens.rcaeval_run import official_prediction_row
    assert len(app.calls) == 3 and not app.reply_overflow
    assert ('service_ranking' in detail['report']) == (ranking is not None)
    expected = {'case_id': cid, 'ranks': ranking or []}
    assert official_prediction_row(cid, detail['report']) == expected
    import psycopg
    with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
        prediction = conn.execute('SELECT case_id,prediction FROM rcaeval_predictions WHERE investigation_id=%s', (iid,)).fetchone()
    assert prediction == (cid, expected)
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()
    assert result is not None
    assert result[0]["model_calls"] == 3
    assert result[0]["total_api_calls"] == 3
    assert result[0]["decision_rounds"] == 3
    assert result[0]["submit_calls"] == 1
    assert result[0]["tool_calls"] == 2
    assert result[0]["evidence_count"] == 2
    assert result[0]["evidence_complete_count"] + result[0]["evidence_partial_count"] + result[0]["evidence_failed_count"] == 2
    assert result[0]["elapsed_seconds"] >= 0
    assert result[0]["estimated_input_tokens_total"] > 0
    assert result[0]["peak_input_tokens"] > 0
    assert result[0]["peak_context_pressure"] > 0
    assert result[0]["compaction_calls"] == 0
    assert result[0]["estimated_cost_usd"] is None
    assert result[0]["cost_status"] == "unknown"
    assert result[0]["outcome"] == ("empty_ranking" if ranking is None else "delivered")
    assert result[0]["termination_reason"] == "report_submitted"
    assert result[0]["model"] == "deepseek-flash"
    assert result[0]["prompt_sha256"]
    assert result[0]["tools"] == ["describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary", "call_graph", "submit_report"]
    assert result[0]["data_revision"] == "3c3e25f3f50a511beb777117b63ead4acb8fdf5a"


def decision_limit_replies(app: Harness, final_reply):
    """Respond by request kind so summary timing cannot consume a decision reply."""
    counts = {"observations": 0, "summaries": 0, "reports": 0}

    def respond(request):
        tools = request.get("tools", [])
        if not tools:
            counts["summaries"] += 1
            return {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": "保留早期调查上下文摘要。"}}]}
        if tools == [SUBMIT_REPORT_TOOL]:
            counts["reports"] += 1
            return final_reply
        observation = reply("describe_case")
        observation["choices"][0]["message"]["tool_calls"][0]["id"] = f"call-observe-{counts['observations']}"
        counts["observations"] += 1
        return observation

    app.reply = respond
    return counts


# Leave room for the stable prompt layers in the no-compaction fixture;
# the constrained fixture still exercises compaction without changing budgets.
@pytest.mark.parametrize("max_input_tokens", [16384, 7168], ids=["without-compaction", "with-compaction"])
def test_decision_limit_requires_final_report_tool_call(app: Harness, tmp_path: Path, max_input_tokens: int):
    case = tmp_path / "report-only-stop-case"
    case.mkdir()
    cid = "re2-ob-" + "6" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    split = tmp_path / "report-only-stop-split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    counts = decision_limit_replies(app, {"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": "调查受限。"}}]})
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS=str(max_input_tokens),
        FAULTLENS_MODEL_CONTEXT_TOKENS=str(max_input_tokens + 128), FAULTLENS_MAX_CONTEXT_BYTES="262144",
        FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    iid = created.json()["id"]
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker("import faultlens.rcaeval_worker as worker; worker.main()")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    assert detail["status"] == "failed"
    assert len(app.calls) == 31 + counts["summaries"]
    assert counts["observations"] == 30 and counts["reports"] == 1
    assert (counts["summaries"] > 0) == (max_input_tokens == 7168)
    assert [tool["function"]["name"] for tool in app.calls[-1]["body"]["tools"]] == ["submit_report"]
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()[0]
        prediction_count = conn.execute("SELECT count(*) FROM rcaeval_predictions WHERE investigation_id=%s", (iid,)).fetchone()[0]
    assert result["decision_rounds"] == 30
    assert result["budget_trigger"] == "decision_round_limit"
    assert result["submit_calls"] == 0
    assert result["delivery_status"] == "no_report"
    assert result["termination_reason"] == "final_report_not_submitted"
    assert result["budget_model_calls"] == 31
    assert result["compaction_calls"] == counts["summaries"]
    assert result["total_api_calls"] == len(app.calls)
    assert prediction_count == 0


# Leave room for the stable prompt layers in the no-compaction fixture;
# the constrained fixture still exercises compaction without changing budgets.
@pytest.mark.parametrize("max_input_tokens", [16384, 7168], ids=["without-compaction", "with-compaction"])
def test_decision_round_limit_allows_only_one_report_call(app: Harness, tmp_path: Path, max_input_tokens: int):
    case = tmp_path / "round-limit-case"
    case.mkdir()
    cid = "re2-ob-" + "3" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000, "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    report = reply("submit_report", coverage="描述受限", certainty="inconclusive", conclusion="无法确定 " + "x" * 5000,
        evidence=[], alternatives=["未知"], gaps=["缺日志"], recommendations=["补充数据"], risks=["未验证"], recovery_status="未知")
    counts = decision_limit_replies(app, report)
    final_wire = report_with_fragmented_sse(report)
    report_arguments = report["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
    assert len(report_arguments.encode()) < 32768 < len(final_wire) < 1_048_576
    app.raw_reply = lambda request_body: final_wire if request_body["tools"] == [SUBMIT_REPORT_TOOL] else None
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS=str(max_input_tokens), FAULTLENS_MODEL_CONTEXT_TOKENS=str(max_input_tokens + 128),
        FAULTLENS_MAX_CONTEXT_BYTES="262144", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    iid = created.json()["id"]
    split = tmp_path / "split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker("import faultlens.rcaeval_worker as worker; worker.main()")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    assert detail["status"] == "completed_inconclusive", (detail, app.log_text())
    assert len(app.calls) == 31 + counts["summaries"]
    assert counts["observations"] == 30 and counts["reports"] == 1
    assert (counts["summaries"] > 0) == (max_input_tokens == 7168)
    assert [tool["function"]["name"] for tool in app.calls[-1]["body"]["tools"]] == ["submit_report"]
    assert app.calls[-1]["body"]["tool_choice"] == {
        "type": "function", "function": {"name": "submit_report"}}
    assert app.calls[0]["body"]["tool_choice"] == "auto"
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()[0]
    assert result["decision_rounds"] == 30
    assert result["submit_calls"] == 1
    assert result["total_api_calls"] == 31 + counts["summaries"]
    assert result["budget_model_calls"] == 31
    assert result["compaction_calls"] == counts["summaries"]
    assert len(result["model_call_events"]) == len(app.calls)
    assert result["model_call_events"][-1]["final_submission"] is True
    assert result["model_call_events"][-1]["response_tool_names"] == ["submit_report"]
    assert result["budget_trigger"] == "decision_round_limit"


@pytest.mark.parametrize("replay", [False, True], ids=["fresh-response", "recovered-response"])
def test_evaluator_response_batch_has_bounded_reader_concurrency(app: Harness, tmp_path: Path, replay: bool):
    """Observe actual dispatch overlap, not merely accepted multi-call responses."""
    audit = tmp_path / "batch-audit.json"
    source = """
import json
import threading
import time
from pathlib import Path
import faultlens.rcaeval_worker as worker
from faultlens.rcaeval_reader import CaseReader
original = CaseReader.dispatch
lock = threading.Lock()
barrier = threading.Barrier(4, timeout=3)
active = peak = entered = 0
finished = []
def dispatch(self, name, arguments):
    global active, peak, entered
    with lock:
        entered += 1
        position = entered
        active += 1
        peak = max(peak, active)
    try:
        if position <= 4:
            barrier.wait()
        time.sleep(0.12 if name == 'describe_case' else 0.03)
        if name == 'search_logs':
            raise RuntimeError('private reader failure sentinel')
        return original(self, name, arguments)
    finally:
        with lock:
            active -= 1
            finished.append(name)
CaseReader.dispatch = dispatch
try:
    worker.main()
finally:
    Path(AUDIT_PATH).write_text(json.dumps({'peak': peak, 'entered': entered, 'active': active, 'finished': finished}))
""".replace("AUDIT_PATH", repr(str(audit)))
    names = ["describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary", "call_graph"]
    batch = {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [
            {"id": f"batch-{index}", "type": "function", "function": {
                "name": name, "arguments": json.dumps({"name": "frontend_cpu"} if name == "get_metric" else {}),
            }} for index, name in enumerate(names)
        ],
    }}]}
    if replay:
        # Simulate a crash after a single durable receipt, before the complete
        # response transition; the remaining calls still need execution.
        recovery = """
original_claim = worker.investigations.claim
def recover(pool, iid, job_id, run_id):
    claimed = original_claim(pool, iid, job_id, run_id)
    if claimed is None:
        return None
    assistant = BATCH_MESSAGE
    worker.investigations.save_pending_tool_call(pool, iid, job_id, assistant, 1, worker_run_id=run_id)
    worker.investigations.set_tool_lifecycle(pool, iid, 1, 'batch-0', 'running', job_id=job_id, worker_run_id=run_id)
    reader = CaseReader(worker.rcaeval_run.EvaluatorRun.load().case_dir, worker.rcaeval_run.EvaluatorRun.load().case_id)
    result = worker.rcaeval_run.record_result(pool, iid, job_id, run_id, 'batch-0', 'describe_case', {}, original(reader, 'describe_case', {}), 1, reader._case_id)
    worker.investigations.set_tool_lifecycle(pool, iid, 1, 'batch-0', 'completed', result, job_id=job_id, worker_run_id=run_id)
    claimed['pending_tool_call'] = assistant
    claimed['model_round'] = 1
    return claimed
worker.investigations.claim = recover
""".replace("BATCH_MESSAGE", repr(batch["choices"][0]["message"]))
        source = source.replace("try:\n    worker.main()", recovery + "\ntry:\n    worker.main()")
    responses = [report_reply()] if replay else [batch, report_reply()]
    detail, result = run_case(app, tmp_path, responses, worker_source=source)
    child = app.processes[-1]
    assert child.wait(timeout=15) == 0, app.log_text()
    observed = json.loads(audit.read_text())
    assert observed["peak"] == 4, observed
    assert observed["entered"] == (5 if replay else 6) and observed["active"] == 0
    assert observed["finished"][0] != "describe_case", observed
    assert detail["status"] == "completed_inconclusive", (detail, app.log_text())
    assert result["tool_calls"] == result["evidence_count"] == 6
    assert result["evidence_complete_count"] == 1
    assert result["evidence_failed_count"] == 5
    assert result["decision_rounds"] == result["total_api_calls"] == len(app.calls) == (1 if replay else 2)
    assert not app.reply_overflow
    results = [message for message in app.calls[-1]["body"]["messages"] if message.get("role") == "tool"]
    assert [message["tool_call_id"] for message in results] == [f"batch-{index}" for index in range(6)]
    failed = json.loads(results[3]["content"])
    assert failed["error_code"] == "tool_execution_failed" and len(failed["evidence_ids"]) == 1
    assert "private reader failure sentinel" not in json.dumps(results)
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        lifecycle = conn.execute(
            "SELECT call_id,state,result FROM investigation_tool_lifecycle WHERE investigation_id=%s AND call_id LIKE 'batch-%%' ORDER BY call_id",
            (detail["id"],),
        ).fetchall()
        assert len(lifecycle) == 6
        assert lifecycle[0][1] == "completed"
        assert lifecycle[3][1] == "failed"
        assert all(row[2]["evidence_ids"] for row in lifecycle)
        assert conn.execute("SELECT count(*) FROM investigation_evidence WHERE investigation_id=%s", (detail["id"],)).fetchone()[0] == 6


def test_evaluator_batch_does_not_swallow_lifecycle_ownership_failure(app: Harness, tmp_path: Path):
    source = """
import faultlens.rcaeval_worker as worker
original = worker.investigations.set_tool_lifecycle
def fenced(*args, **kwargs):
    if args[4] == 'running':
        raise ValueError('evaluator attempt no longer owned')
    return original(*args, **kwargs)
worker.investigations.set_tool_lifecycle = fenced
worker.main()
"""
    batch = reply("list_metrics")
    batch["choices"][0]["message"]["tool_calls"].append({
        "id": "call-graph-fenced", "type": "function",
        "function": {"name": "call_graph", "arguments": "{}"},
    })
    detail, result = run_case(app, tmp_path, [batch], worker_source=source)
    assert app.processes[-1].wait(timeout=15) == 0, app.log_text()
    assert detail["status"] == "failed"
    assert len(app.calls) == 1 and not app.reply_overflow
    assert result["tool_calls"] == result["evidence_count"] == 0
    assert result["delivery_status"] == "no_report"
