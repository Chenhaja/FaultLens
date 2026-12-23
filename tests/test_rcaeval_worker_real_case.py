"""Opt-in end-to-end worker smoke over the frozen anonymous development case."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

import pytest

from faultlens.rcaeval_paths import eval_data_root, project_root, rcaeval_root, tracked_split_path

# RCAEval source and scorer-only dependencies live outside the app/test environment.
SOURCE_ROOT = project_root() / "src"
SCORER_ROOT = rcaeval_root()
SCORER_DEPS = Path(os.environ.get(
    "RCAEVAL_DEPS", "C:/Users/chen/AppData/Local/Temp/rcaeval-scorer-deps"))
if str(SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(SOURCE_ROOT))

from test_conversation_http import Harness, app


CASE_DIR = eval_data_root() / "re2-ob-v3" / "exports" / "case-01"
SPLIT_PATH = tracked_split_path()


def tool_call(name: str, arguments: dict) -> dict:
    return {"choices": [{"finish_reason": "tool_calls", "message": {
        "role": "assistant", "content": None, "tool_calls": [{
            "id": "call-" + name, "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)},
        }],
    }}]}


@pytest.mark.skipif(not CASE_DIR.is_dir(), reason="frozen anonymous development export is absent")
@pytest.mark.skipif(not SPLIT_PATH.is_file(), reason="public frozen split is absent")
def test_worker_reads_frozen_blind_case_and_persists_official_prediction(app: Harness, tmp_path: Path) -> None:
    """A stubbed model exercises serialization using a literal test-only reply."""
    task = json.loads((CASE_DIR / "task.json").read_text(encoding="utf-8"))
    case_id = task["case_id"]
    split = json.loads(SPLIT_PATH.read_text(encoding="utf-8"))
    development_ids = split["splits"]["development"]
    assert isinstance(development_ids, list)
    smoke_ids = split.get("smoke", development_ids[:6])
    if case_id not in smoke_ids:
        pytest.skip("current export is not a member of frozen six-case development smoke")

    # This literal is an explicit test-only Agent reply, not a ranking inferred from telemetry.
    ranking = ["adservice", "cartservice", "checkoutservice"]


    app.env.update(
        FAULTLENS_TOKENIZER_PATH="D:/Repo/FaultLens/.local/deepseek-v41",
        FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320",
        FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768",
        FAULTLENS_RCAEVAL_INVESTIGATION="00000000-0000-0000-0000-000000000001",
        FAULTLENS_RCAEVAL_CASE=str(CASE_DIR), FAULTLENS_RCAEVAL_ID=case_id,
        FAULTLENS_RCAEVAL_SPLIT=str(SPLIT_PATH),
    )
    app.replies = [
        tool_call("describe_case", {}),
        tool_call("list_metrics", {}),
        tool_call("submit_report", {
            "coverage": "匿名遥测检查", "certainty": "inconclusive",
            "conclusion": "观测到候选服务，需更多验证。", "evidence": [],
            "alternatives": ["未验证的其他原因"], "gaps": ["仅为开发集冒烟评估"],
            "recommendations": ["继续核验候选服务"], "risks": ["排名并非因果证明"],
            "recovery_status": "未知", "service_ranking": ranking,
        }),
    ]
    app.start()
    created = app.client.post("/api/investigations", json={
        "submission_id": str(uuid4()), "question": "请检查匿名开发案例的运行遥测。",
    })
    assert created.status_code == 202, created.text
    investigation_id = created.json()["id"]
    app.env["FAULTLENS_RCAEVAL_INVESTIGATION"] = investigation_id
    app.worker()

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        detail = app.client.get(f"/api/investigations/{investigation_id}").json()
        if detail["status"] not in ("queued", "running"):
            break
        time.sleep(0.05)
    assert detail["status"] == "completed_inconclusive", detail
    assert len(app.calls) == 3 and not app.reply_overflow

    from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES

    for call in app.calls:
        body = call["body"]
        assert {item["function"]["name"] for item in body["tools"]} == BENCHMARK_TOOL_NAMES | {"submit_report"}
        serialized = json.dumps(body, ensure_ascii=False)
        assert str(CASE_DIR) not in serialized
        assert "PRIVATE_ANSWER" not in serialized and "inventory" not in serialized.lower()
    assert case_id not in json.dumps(app.calls[0]["body"], ensure_ascii=False)

    evidence = app.client.get(f"/api/investigations/{investigation_id}/evidence")
    assert evidence.status_code == 200, evidence.text
    evidence_text = evidence.text
    assert "rcaeval" in evidence_text and "describe_case" in evidence_text and "list_metrics" in evidence_text

    # Validate the persisted Worker row with the pinned official loader, without loading answers.
    expected = {"case_id": case_id, "ranks": ranking}
    from faultlens.rcaeval_run import official_prediction_row

    assert official_prediction_row(case_id, detail["report"]) == expected
    predictions_path = tmp_path / "worker-predictions.jsonl"
    predictions_path.write_text(json.dumps(expected) + "\n", encoding="utf-8")
    scorer_env = dict(os.environ)
    scorer_env["PYTHONPATH"] = str(SCORER_DEPS) + ";" + str(SCORER_ROOT)
    checked = subprocess.run(
        [sys.executable, "-s", "-c", (
            "import sys; from RCAEval.agent.predictions import load_predictions; "
            "print(load_predictions(sys.argv[1], [sys.argv[2]]))"
        ), str(predictions_path), case_id],
        env=scorer_env, capture_output=True, text=True,
    )
    assert checked.returncode == 0, checked.stderr
    assert case_id in checked.stdout

    import psycopg

    with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"]) as conn:
        saved = conn.execute(
            "SELECT case_id,prediction FROM rcaeval_predictions WHERE investigation_id=%s",
            (investigation_id,),
        ).fetchone()
    assert saved == (case_id, expected)
    assert "PRIVATE_ANSWER" not in json.dumps(detail, ensure_ascii=False)
