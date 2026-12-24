from __future__ import annotations

from pathlib import Path
from uuid import UUID

from faultlens.rcaeval_run import EvaluatorRun
from faultlens.rcaeval_worker import RCAEvalOrchestrator, create_orchestrator
from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES
from faultlens.tool_registry import RCA_EVAL_TOOLSET, build_default_registry


def test_production_worker_has_no_evaluator_control_flow():
    worker_source = (Path(__file__).parents[1] / "src" / "faultlens" / "worker.py").read_text()

    forbidden = (
        "EvaluatorRun",
        "evaluator_authorization",
        "evaluator_run",
        "evaluator_metrics",
        "rcaeval_policy",
        "rcaeval_topology",
        "rcaeval_reader",
        "RCAEVAL",
    )
    assert not any(token in worker_source for token in forbidden)


def run() -> EvaluatorRun:
    return EvaluatorRun(
        UUID("00000000-0000-0000-0000-000000000001"),
        Path("/tmp/anonymous-case"),
        "re2-ob-" + "a" * 32,
    )


def test_rcaeval_orchestrator_has_independent_prompt_and_bounded_tools():
    orchestrator = create_orchestrator(run(), model_name="deepseek-flash", code_revision="test")

    assert orchestrator.toolset is RCA_EVAL_TOOLSET
    assert orchestrator.tool_names == BENCHMARK_TOOL_NAMES | {"submit_report"}
    assert [tool["function"]["name"] for tool in orchestrator.schemas()] == [
        "describe_case", "list_metrics", "get_metric", "search_logs",
        "trace_summary", "call_graph", "submit_report",
    ]
    messages = orchestrator.prompt([{"role": "user", "content": "anonymous case"}])
    assert messages[0]["role"] == "system"
    assert "RCAEval mode" in messages[1]["content"]
    assert messages[-1]["content"] == "anonymous case"


def test_rcaeval_orchestrator_reuses_stable_contracts_without_executing_tools():
    orchestrator = RCAEvalOrchestrator(run(), "deepseek-flash", code_revision="test")
    registry = build_default_registry()

    orchestrator.validate_toolset(registry)
    metrics = orchestrator.initial_metrics()
    assert metrics["case_id"] == run().case_id
    assert metrics["code_revision"] == "test"
    assert orchestrator.official_prediction(run().case_id, {"service_ranking": []}) == {
        "case_id": run().case_id, "ranks": [],
    }
