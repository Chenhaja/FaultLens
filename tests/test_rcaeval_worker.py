import json
import hashlib
import time
from pathlib import Path
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app


def run_case(app, tmp_path, responses):
    case = tmp_path / "case"
    case.mkdir()
    cid = "re2-ob-" + "4" * 32
    (case / "task.json").write_text(json.dumps({"case_id": cid, "dataset": "re2-ob", "schema_version": 1,
        "system": "Online Boutique", "inject_time": 1700000000,
        "standard_window": {"start": 1699999400, "end": 1700000600}, "files": {}}))
    split = tmp_path / "split.json"
    split.write_text(json.dumps({"splits": {"development": [cid], "validation": [], "test": []}, "smoke": [cid]}))
    app.replies = responses
    app.env.update(FAULTLENS_MAX_INPUT_BYTES="131072", FAULTLENS_MAX_INPUT_TOKENS="8192",
        FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="262144", FAULTLENS_MAX_RESPONSE_BYTES="32768")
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
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        row = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()
    assert row is not None, (detail, app.log_text())
    return detail, row[0]


def report_reply():
    return reply("submit_report", coverage="描述受限", certainty="inconclusive", conclusion="无法确定",
        evidence=[], alternatives=["未知"], gaps=["缺日志"], recommendations=["补充数据"], risks=["未验证"], recovery_status="未知")


def test_invalid_report_repair_is_submit_only(app: Harness, tmp_path: Path):
    detail, result = run_case(app, tmp_path, [reply("submit_report"), reply("describe_case")])
    assert detail["status"] == "failed"
    assert result["delivery_status"] == "no_report"
    assert result["termination_reason"] == "observation_not_allowed"
    assert result["total_api_calls"] == len(app.calls) == 2
    assert [tool["function"]["name"] for tool in app.calls[1]["body"]["tools"]] == ["submit_report"]
    assert not app.reply_overflow


def test_denied_evaluator_tool_persists_only_hashed_diagnostic(app: Harness, tmp_path: Path):
    denied_name = "unauthorized_tool_name"
    detail, result = run_case(app, tmp_path, [reply(denied_name)])
    assert detail["status"] == "failed", (detail, app.log_text())
    assert result["termination_reason"] == "evaluator_tool_denied"
    assert result["denied_tool_name_diagnostics"] == [{
        "sha256": hashlib.sha256(denied_name.encode()).hexdigest(),
        "length": len(denied_name),
    }]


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
        assert {t['function']['name'] for t in call['body']['tools']} == {'describe_case', 'list_metrics', 'get_metric', 'search_logs', 'trace_summary', 'call_graph', 'submit_report'}
        assert 'PRIVATE_' not in json.dumps(call['body'])
    assert "at most one tool call in each assistant response" in app.calls[0]["body"]["messages"][0]["content"]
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
    for index in range(30):
        response = reply("describe_case")
        response["choices"][0]["message"]["tool_calls"][0]["id"] = f"call-observe-{index}"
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
    assert len(app.calls) == 31 and not app.reply_overflow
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
    report = reply("submit_report", coverage="描述受限", certainty="inconclusive", conclusion="无法确定",
        evidence=[], alternatives=["未知"], gaps=["缺日志"], recommendations=["补充数据"], risks=["未验证"], recovery_status="未知")
    app.replies = []
    for index in range(30):
        observation = reply("describe_case")
        observation["choices"][0]["message"]["tool_calls"][0]["id"] = f"call-describe-{index}"
        app.replies.append(observation)
    app.replies.append(report)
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
    assert len(app.calls) == 31 and not app.reply_overflow
    assert [tool["function"]["name"] for tool in app.calls[-1]["body"]["tools"]] == ["submit_report"]
    assert app.calls[-1]["body"]["tool_choice"] == {
        "type": "function", "function": {"name": "submit_report"}}
    assert app.calls[0]["body"]["tool_choice"] == "auto"
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        result = conn.execute("SELECT result FROM rcaeval_case_results WHERE investigation_id=%s", (iid,)).fetchone()[0]
    assert result["decision_rounds"] == 30
    assert result["submit_calls"] == 1
    assert result["total_api_calls"] == 31
    assert result["budget_trigger"] == "decision_round_limit"
