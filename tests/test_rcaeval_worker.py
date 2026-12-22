import json
import hashlib
import os
import time
from pathlib import Path
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app
from faultlens.investigations import SUBMIT_REPORT_TOOL


def run_case(app, tmp_path, responses, *, max_input_tokens=8192, topology_artifact=None, topology_source_id=None,
             with_metrics=False):
    case = tmp_path / "case"
    case.mkdir()
    cid = "re2-ob-" + "4" * 32
    files = {"metrics": "metrics.csv"} if with_metrics else {}
    if with_metrics:
        (case / "metrics.csv").write_text("time,cart_cpu,cart_latency-50,cart_latency-90\n"
                                          "1699999999,1,1,2\n1700000000,3,1,4\n1700000001,5,1,8\n")
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": files}))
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
    app.worker()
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


def test_worker_can_request_distinct_metrics_in_one_bounded_tool_call(app: Harness, tmp_path: Path):
    batch = reply("get_metrics", metrics=[
        {"name": "cart_cpu", "start": 1699999900, "end": 1700000100, "points": 2},
        {"name": "cart_latency", "start": 1699999900, "end": 1700000100, "points": 2},
    ])
    detail, result = run_case(app, tmp_path, [batch, report_reply()], with_metrics=True)

    assert detail["status"] == "completed_inconclusive", (detail, app.log_text())
    assert [tool["function"]["name"] for tool in app.calls[0]["body"]["tools"]].count("get_metrics") == 1
    tool_results = [message for message in app.calls[1]["body"]["messages"] if message.get("role") == "tool"]
    assert len(tool_results) == 1
    metric_results = json.loads(tool_results[0]["content"])["metrics"]
    assert [item["name"] for item in metric_results] == ["cart_cpu", "cart_latency"]
    assert metric_results[0]["series"] == [[1699999999., 1.], [1700000000., 4.]]
    assert metric_results[0]["before_inject"] == {"mean": 1., "max": 1.}
    assert metric_results[0]["after_inject"] == {"mean": 4., "max": 5.}
    assert result["termination_reason"] == "report_submitted"
    assert result["total_api_calls"] == 2
    assert result["tool_calls"] == 1
    assert result["submit_calls"] == 1
    assert not app.reply_overflow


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
    assert "provenance" not in context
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
    assert snapshot["diagnostics"]["durable_message_count"] == 2
    assert snapshot["diagnostics"]["request_message_count"] == 2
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
    app.worker("import inspect, time; import faultlens.worker as worker; "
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
    app.worker()
    url = '/api/investigations/' + iid
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        detail = app.client.get(url).json()
        if detail['status'] not in ('queued', 'running'):
            break
        time.sleep(.05)
    assert app.calls, str(detail) + app.log_text()
    for call in app.calls:
        assert {t['function']['name'] for t in call['body']['tools']} == {'describe_case', 'list_metrics', 'get_metric', 'get_metrics', 'search_logs', 'trace_summary', 'call_graph', 'submit_report'}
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
    assert result[0]["tools"] == ["describe_case", "list_metrics", "get_metric", "get_metrics", "search_logs", "trace_summary", "call_graph", "submit_report"]
    assert result[0]["data_revision"] == "3c3e25f3f50a511beb777117b63ead4acb8fdf5a"


def test_decision_limit_requires_final_report_tool_call(app: Harness, tmp_path: Path):
    case = tmp_path / "report-only-stop-case"
    case.mkdir()
    cid = "re2-ob-" + "6" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    split = tmp_path / "report-only-stop-split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    responses = []
    for index in range(29):
        response = reply("describe_case")
        response["choices"][0]["message"]["tool_calls"][0]["id"] = f"call-observe-{index}"
        responses.append(response)
    responses.append({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "保留早期调查上下文摘要。"}}]})
    response = reply("describe_case")
    response["choices"][0]["message"]["tool_calls"][0]["id"] = "call-observe-29"
    responses.append(response)
    responses.append({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "调查受限。"}}]})
    app.replies = responses
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS="8192",
        FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="262144",
        FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    iid = created.json()["id"]
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker()
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    assert detail["status"] == "failed"
    assert len(app.calls) == 32 and not app.reply_overflow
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
    assert prediction_count == 0


def test_decision_round_limit_allows_only_one_report_call(app: Harness, tmp_path: Path):
    case = tmp_path / "round-limit-case"
    case.mkdir()
    cid = "re2-ob-" + "3" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000, "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    report = reply("submit_report", coverage="描述受限", certainty="inconclusive", conclusion="无法确定 " + "x" * 5000,
        evidence=[], alternatives=["未知"], gaps=["缺日志"], recommendations=["补充数据"], risks=["未验证"], recovery_status="未知")
    app.replies = []
    for index in range(29):
        observation = reply("describe_case")
        observation["choices"][0]["message"]["tool_calls"][0]["id"] = f"call-describe-{index}"
        app.replies.append(observation)
    app.replies.append({"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "保留早期调查上下文摘要。"}}]})
    observation = reply("describe_case")
    observation["choices"][0]["message"]["tool_calls"][0]["id"] = "call-describe-29"
    app.replies.append(observation)
    app.replies.append(report)
    final_wire = report_with_fragmented_sse(report)
    report_arguments = report["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
    assert len(report_arguments.encode()) < 32768 < len(final_wire) < 1_048_576
    app.raw_reply = lambda request_body: final_wire if request_body["tools"] == [SUBMIT_REPORT_TOOL] else None
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="262144", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"submission_id": str(uuid4()), "question": "匿名评测"})
    iid = created.json()["id"]
    split = tmp_path / "split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case),
        FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker()
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get("/api/investigations/" + iid).json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(.05)
    assert detail["status"] == "completed_inconclusive", (detail, app.log_text())
    assert len(app.calls) == 32 and not app.reply_overflow
    assert [tool["function"]["name"] for tool in app.calls[-1]["body"]["tools"]] == ["submit_report"]
    assert app.calls[-1]["body"]["tool_choice"] == {
        "type": "function", "function": {"name": "submit_report"}}
    assert app.calls[0]["body"]["tool_choice"] == "auto"
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()[0]
    assert result["decision_rounds"] == 30
    assert result["submit_calls"] == 1
    assert result["total_api_calls"] == 32
    assert result["compaction_calls"] == 1
    assert len(result["model_call_events"]) == 32
    assert result["model_call_events"][-1]["final_submission"] is True
    assert result["model_call_events"][-1]["response_tool_names"] == ["submit_report"]
    assert result["budget_trigger"] == "decision_round_limit"
