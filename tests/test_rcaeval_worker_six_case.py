from __future__ import annotations

import json
import os
from pathlib import Path
import time
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app


FREEZE_DIR = Path("D:/FaultLens-eval-cache/re2ob-freeze-v3")
EXPORT_DIR = Path("D:/FaultLens-eval-cache/re2ob-blind-v3")
SPLIT_PATH = FREEZE_DIR / "split.json"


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
