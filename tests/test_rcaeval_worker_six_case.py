from __future__ import annotations

import json
import os
from pathlib import Path
import time
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app
from faultlens.rcaeval_baseline import run_baseline
from faultlens.rcaeval_execute import execute_cases, validate_inputs


from faultlens.rcaeval_paths import eval_data_root, tracked_split_path

FIXTURE_DIR = eval_data_root() / "re2-ob-v3"
FREEZE_DIR = FIXTURE_DIR
EXPORT_DIR = FIXTURE_DIR / "exports"
SPLIT_PATH = tracked_split_path()
_PRIVATE_FIXTURES_AVAILABLE = (
    SPLIT_PATH.is_file()
    and (FREEZE_DIR / "inventory.private.json").is_file()
    and (FREEZE_DIR / "answers.smoke.private.jsonl").is_file()
    and len(list(EXPORT_DIR.glob("case-*"))) == 6
)
pytestmark = pytest.mark.skipif(
    not _PRIVATE_FIXTURES_AVAILABLE,
    reason="private frozen six-case evaluator fixtures are not installed",
)


def test_frozen_smoke_covers_every_development_fault_category() -> None:
    split = json.loads(SPLIT_PATH.read_text(encoding="utf-8"))
    inventory = json.loads((FREEZE_DIR / "inventory.private.json").read_text(encoding="utf-8"))
    smoke = set(split["smoke"])
    development = set(split["splits"]["development"])
    cases = inventory["cases"]
    available = {case["fault"] for case in cases if case["case_id"] in development}
    selected = {case["fault"] for case in cases if case["case_id"] in smoke}
    assert len(smoke) == 6
    assert smoke <= development
    assert len(available) == 6
    assert selected == available


def tool_call(name: str, arguments: dict[str, object]) -> dict[str, object]:
    return {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [{
            "id": "call-" + name, "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)},
        }],
    }}]}


@pytest.mark.skipif(not SPLIT_PATH.is_file(), reason="frozen six-case split is not installed")
@pytest.mark.parametrize("case_dir", sorted(EXPORT_DIR.glob("case-*")), ids=lambda path: path.name)
def test_frozen_six_case_worker_runs_are_blind_and_persisted(app: Harness, case_dir: Path) -> None:
    """Run each frozen case through the real Worker with only a stub model."""
    split = json.loads(SPLIT_PATH.read_text(encoding="utf-8"))
    task = json.loads((case_dir / "task.json").read_text(encoding="utf-8"))
    case_id = task["case_id"]
    assert case_id in split["smoke"]
    assert case_id in split["splits"]["development"]
    assert len(split["smoke"]) == 6

    app.env.update(
        FAULTLENS_TOKENIZER_PATH=os.environ.get(
            "FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"),
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
        FAULTLENS_RCAEVAL_CASE=str(case_dir), FAULTLENS_RCAEVAL_ID=case_id,
        FAULTLENS_RCAEVAL_SPLIT=str(SPLIT_PATH),
    )
    app.replies = [
        tool_call("describe_case", {}),
        tool_call("list_metrics", {}),
        tool_call("submit_report", {
            "coverage": "匿名遥测检查", "certainty": "inconclusive",
            "conclusion": "本测试使用固定 stub 响应，不代表根因判断。", "evidence": [],
            "alternatives": ["未验证的其他原因"], "gaps": ["stub Worker 回归"],
            "recommendations": ["不用于基线结论"], "risks": ["固定测试响应"],
            "recovery_status": "未知", "service_ranking": ["frontend"],
        }),
    ]
    app.start()
    created = app.client.post("/api/investigations", json={
        "submission_id": str(uuid4()), "question": "检查匿名开发案例的运行遥测。",
    })
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    app.env["FAULTLENS_RCAEVAL_INVESTIGATION"] = investigation_id
    app.worker()

    deadline = time.monotonic() + 30
    detail: dict[str, object] = {}
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(0.05)
    assert detail["status"] == "completed_inconclusive", detail
    assert len(app.calls) == 3 and not app.reply_overflow
    for index, call in enumerate(app.calls):
        serialized = json.dumps(call["body"], ensure_ascii=False)
        assert str(case_dir) not in serialized
        if index == 0:
            assert case_id not in serialized
        assert "inventory.private" not in serialized
    assert detail["report"]["service_ranking"] == ["frontend"]

    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        prediction = conn.execute(
            "SELECT case_id,prediction FROM rcaeval_predictions WHERE investigation_id=%s",
            (investigation_id,),
        ).fetchone()
        result = conn.execute(
            "SELECT result FROM rcaeval_case_results WHERE investigation_id=%s",
            (investigation_id,),
        ).fetchone()
    assert prediction == (case_id, {"case_id": case_id, "ranks": ["frontend"]})
    assert result is not None
    assert result[0]["delivery_status"] == "delivered"
    assert result[0]["total_api_calls"] == len(app.calls)
    assert result[0]["decision_rounds"] == 3
    assert result[0]["submit_calls"] == 1
    assert result[0]["cost_status"] == "unknown"


@pytest.mark.skipif(not SPLIT_PATH.is_file() or len(list(EXPORT_DIR.glob("case-*"))) != 6,
                    reason="frozen six-case exports are not installed")
def test_evaluator_runner_stops_after_denied_tool_without_repeating_calls(app: Harness) -> None:
    app.env.update(
        FAULTLENS_API_USERNAME="test-user", FAULTLENS_API_PASSWORD="test-password-secret",
        FAULTLENS_TOKENIZER_PATH=os.environ.get(
            "FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"),
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
    )
    cases = validate_inputs(SPLIT_PATH, EXPORT_DIR, app.env)

    def denied_reply(body: dict[str, object]) -> dict[str, object]:
        messages = body.get("messages", [])
        if isinstance(messages, list) and any(
            isinstance(message, dict) and message.get("role") == "tool" for message in messages
        ):
            return tool_call("unauthorized_tool_name", {})
        return tool_call("describe_case", {})

    app.reply = denied_reply
    app.replies = None
    app.start()
    with pytest.raises(RuntimeError, match="evaluator_tool_denied"):
        execute_cases(api_url=app.origin, cases=cases[:2], split_path=SPLIT_PATH, env=app.env)
    assert len(app.calls) == 2 and not app.reply_overflow
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        count = conn.execute("SELECT count(*) FROM investigations").fetchone()[0]
        result = conn.execute("SELECT result FROM rcaeval_case_results").fetchone()
    assert count == 1
    assert result is not None
    assert result[0]["termination_reason"] == "evaluator_tool_denied"
    diagnostic = result[0]["denied_tool_name_diagnostics"][0]
    assert diagnostic["length"] == len("unauthorized_tool_name")
    assert len(diagnostic["sha256"]) == 64


def test_evaluator_runner_returns_when_investigation_is_conclusively_completed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    import faultlens.rcaeval_execute as evaluator

    class Response:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict[str, str]:
            return {"id": "investigation-1"}

    class Client:
        def __init__(self, **kwargs: object) -> None:
            pass

        def __enter__(self) -> "Client":
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def post(self, *args: object, **kwargs: object) -> Response:
            return Response()

        def get(self, *args: object, **kwargs: object) -> Response:
            response = Response()
            response.json = lambda: {"status": "completed_conclusive"}  # type: ignore[method-assign]
            return response

    class Process:
        def poll(self) -> None:
            return None

        def wait(self, timeout: int) -> int:
            return 0

    monkeypatch.setattr(evaluator.httpx, "Client", Client)
    monkeypatch.setattr(evaluator.subprocess, "Popen", lambda *args, **kwargs: Process())
    monkeypatch.setattr(evaluator, "_assert_exclusive_case", lambda *args: None)
    monkeypatch.setattr(evaluator.time, "sleep", lambda _: None)

    split_path = tmp_path / "split.json"
    split_path.write_text("{}", encoding="utf-8")
    results = evaluator.execute_cases(
        api_url="http://127.0.0.1:8000", cases=[("case-1", tmp_path)],
        split_path=split_path, env={
            "FAULTLENS_API_USERNAME": "user", "FAULTLENS_API_PASSWORD": "password",
            "FAULTLENS_DATABASE_DSN": "test-dsn",
        }, timeout=0.01,
    )
    assert results[0]["status"] == "completed_conclusive"
    assert results[0]["investigation_id"] == "investigation-1"


def test_evaluator_cli_executes_all_six_exports_then_aggregates_persisted_results(app: Harness, tmp_path: Path) -> None:
    """Exercise the CLI, authenticated API, native Worker and isolated DB with stub model calls."""
    app.env.update(
        FAULTLENS_API_USERNAME="test-user", FAULTLENS_API_PASSWORD="test-password-secret",
        FAULTLENS_TOKENIZER_PATH=os.environ.get(
            "FAULTLENS_TEST_TOKENIZER_PATH", "D:/Repo/FaultLens/.local/deepseek-v41"),
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
    )
    cases = validate_inputs(SPLIT_PATH, EXPORT_DIR, app.env)
    assert len(cases) == 6
    assert len({case_id for case_id, _ in cases}) == 6
    stub_actions: list[tuple[str, str]] = []

    def stub_reply(body: dict[str, object]) -> dict[str, object]:
        messages = body.get("messages", [])
        previous_tool = ""
        if isinstance(messages, list):
            for message in messages:
                if not isinstance(message, dict):
                    continue
                tool_calls = message.get("tool_calls")
                if message.get("role") == "assistant" and isinstance(tool_calls, list) and tool_calls:
                    function = tool_calls[-1].get("function")
                    if isinstance(function, dict):
                        previous_tool = str(function.get("name", ""))
        if not previous_tool:
            stub_actions.append((previous_tool, "describe_case"))
            return tool_call("describe_case", {})
        if previous_tool == "describe_case":
            stub_actions.append((previous_tool, "list_metrics"))
            return tool_call("list_metrics", {})
        stub_actions.append((previous_tool, "submit_report"))
        return tool_call("submit_report", {
            "coverage": "stub", "certainty": "inconclusive",
            "conclusion": "本测试使用固定 stub 响应，不代表根因判断。", "evidence": [],
            "alternatives": ["未验证的其他原因"], "gaps": ["stub Worker 回归"],
            "recommendations": ["不用于基线结论"], "risks": ["固定测试响应"],
            "recovery_status": "未知", "service_ranking": ["frontend"],
        })

    app.reply = stub_reply
    app.replies = None
    app.start()
    execute_cases(api_url=app.origin, cases=cases, split_path=SPLIT_PATH, env=app.env)
    assert len(app.calls) >= 18 and not app.reply_overflow
    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        predictions = conn.execute(
            "SELECT case_id,prediction FROM rcaeval_predictions ORDER BY case_id").fetchall()
        records = conn.execute(
            "SELECT result->>'case_id',result FROM rcaeval_case_results ORDER BY result->>'case_id'").fetchall()
        evidence_count = conn.execute("SELECT count(*) FROM investigation_evidence").fetchone()[0]
    assert len(predictions) == len(records) == 6, {
        "stub_actions": stub_actions,
        "outcomes": [(row[1].get("termination_reason"), row[1].get("decision_rounds"),
                      row[1].get("total_api_calls")) for row in records],
    }
    assert evidence_count >= 12
    assert all(row[1]["delivery_status"] == "delivered" for row in records)
    assert sum(row[1]["total_api_calls"] for row in records) == len(app.calls)
    output_path = tmp_path / "baseline.stub.test.json"
    report = run_baseline(
        dsn=app.env["FAULTLENS_DATABASE_DSN"], split_path=SPLIT_PATH,
        answers_path=FIXTURE_DIR / "answers.smoke.private.jsonl", output_path=output_path,
        metadata={"model": "stub-only", "code_revision": "offline-test"},
    )
    assert report["official_scores"]["n_cases"] == 6
    assert report["official_scores"]["service"]["n"] == 6
    assert isinstance(report["official_scores"]["service"]["AC@1"], (int, float))
    assert isinstance(report["official_scores"]["service"]["AC@3"], (int, float))
    assert report["delivery"] == {
        "delivered": 6, "undelivered": 0, "delivery_rate": 1.0, "missing_results": 0,
        "missing_predictions": 0, "undelivered_reasons": {},
    }
    assert report["metadata"]["model"] == "stub-only"
    assert output_path.is_file()
    assert "checkoutservice_cpu" not in output_path.read_text(encoding="utf-8")
    output_path.unlink()

    import psycopg
    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute("DELETE FROM rcaeval_predictions WHERE case_id=%s", (cases[0][0],))
    missing_output = tmp_path / "baseline.stub.missing.test.json"
    missing_report = run_baseline(
        dsn=app.env["FAULTLENS_DATABASE_DSN"], split_path=SPLIT_PATH,
        answers_path=FIXTURE_DIR / "answers.smoke.private.jsonl", output_path=missing_output,
        metadata={"model": "stub-only", "code_revision": "offline-test"},
    )
    assert missing_report["official_scores"]["n_cases"] == 6
    assert missing_report["official_scores"]["service"]["n"] == 6
    assert missing_report["official_scores"]["service"]["AC@1"] <= report["official_scores"]["service"]["AC@1"]
    assert missing_report["official_scores"]["service"]["AC@3"] <= report["official_scores"]["service"]["AC@3"]
    assert missing_report["delivery"]["missing_predictions"] == 1
    missing_output.unlink()

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        conn.execute(
            "UPDATE rcaeval_case_results SET result=jsonb_set(result,'{case_id}',to_jsonb(%s::text)) "
            "WHERE result->>'case_id'=%s",
            (cases[0][0], cases[1][0]),
        )
    duplicate_output = tmp_path / "baseline.stub.duplicate.test.json"
    with pytest.raises(ValueError, match="multiple case results"):
        run_baseline(
            dsn=app.env["FAULTLENS_DATABASE_DSN"], split_path=SPLIT_PATH,
            answers_path=FIXTURE_DIR / "answers.smoke.private.jsonl", output_path=duplicate_output,
            metadata={"model": "stub-only", "code_revision": "offline-test"},
        )
