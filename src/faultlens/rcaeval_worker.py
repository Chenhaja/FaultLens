"""Independent RCAEval orchestration and Worker control flow.

Only the model client, report validation, ToolSet/pipeline admission and durable
investigation APIs are shared with the production Worker. This module owns the
evaluator prompt, case reader, budget loop and anonymous result accounting.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass, replace
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Mapping, Sequence
from uuid import UUID

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from faultlens import investigations, rcaeval_policy, rcaeval_run, rcaeval_topology
from faultlens.config import Settings
from faultlens.context import compact_messages, prepare_context, protocol_messages
from faultlens.db import create_pool
from faultlens.investigation_graph import InvestigationState, build_investigation_graph, execution_config
from faultlens.logging import configure_logging
from faultlens.model import complete, ModelFailure, validate_response
from faultlens.prompt import assemble_prompt
from faultlens.queue import create_queue
from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES, BENCHMARK_TOOLS, CaseReader, tool_declarations as reader_declarations
from faultlens.safety import SensitivePolicy
from faultlens.supervisor import register_worker
from faultlens.tool_pipeline import CallState, ToolCall, execute_batch, execute_call
from faultlens.tool_registry import AgentTool, ExecutionMode, RCA_EVAL_TOOLSET, ToolRegistry, ToolSet, validate_tool_call


@dataclass(frozen=True)
class RCAEvalOrchestrator:
    """Evaluator-only control plane for one authorized anonymous case."""

    run: rcaeval_run.EvaluatorRun
    model_name: str
    code_revision: str = "unknown"

    @property
    def toolset(self) -> ToolSet:
        return RCA_EVAL_TOOLSET

    @property
    def tool_names(self) -> frozenset[str]:
        return self.toolset.tool_names

    def schemas(self) -> list[dict[str, Any]]:
        return [*BENCHMARK_TOOLS, investigations.SUBMIT_REPORT_TOOL]

    def toolset_for(self, schemas: Sequence[Mapping[str, Any]]) -> ToolSet:
        """Select a turn subset without escaping the evaluator capability bound."""
        names = frozenset(item.get("function", {}).get("name") for item in schemas)
        if not names or not names <= self.tool_names:
            raise ValueError("RCAEval turn tools exceed the bounded ToolSet")
        return ToolSet("rcaeval", names)

    def validate_toolset(self, registry: ToolRegistry) -> None:
        self.toolset.validate(registry)
        if {item["function"]["name"] for item in self.schemas()} != self.tool_names:
            raise ValueError("RCAEval ToolSet and advertisements disagree")

    def prompt(self, runtime: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return assemble_prompt(rcaeval=True, runtime=[dict(item) for item in runtime]).messages()

    def initial_metrics(self) -> dict[str, Any]:
        return rcaeval_policy.initial_metrics(
            case_id=self.run.case_id, condition=self.run.condition, model=self.model_name,
            report_instructions=investigations.REPORT_INSTRUCTIONS, code_revision=self.code_revision,
        )

    @staticmethod
    def official_prediction(case_id: str, report: dict[str, Any]) -> dict[str, Any]:
        return rcaeval_run.official_prediction_row(case_id, report)


def create_orchestrator(run: rcaeval_run.EvaluatorRun, *, model_name: str,
                        code_revision: str = "unknown") -> RCAEvalOrchestrator:
    return RCAEvalOrchestrator(run, model_name, code_revision)


def _registry(reader: CaseReader) -> ToolRegistry:
    declarations = [replace(tool, executor=reader.dispatch) for tool in reader_declarations()]
    declarations.append(AgentTool("submit_report", investigations.SUBMIT_REPORT_TOOL, lambda **_: None,
                                  "investigations", schema_validation=False, execution_mode=ExecutionMode.SERIAL))
    return ToolRegistry(declarations)


async def _run_attempt(pool: Any, settings: Settings, policy: SensitivePolicy,
                       worker_run_id: UUID, evaluator: rcaeval_run.EvaluatorRun,
                       investigation_id: UUID, job_id: int) -> None:
    claimed = investigations.claim(pool, investigation_id, job_id, worker_run_id)
    if claimed is None:
        return
    started = time.monotonic()
    draft: Any = None
    metrics: dict[str, Any] = {}
    last_request: list[dict[str, Any]] = []
    last_context: list[dict[str, Any]] = []
    last_diagnostics: dict[str, Any] = {}
    try:
        orchestrator = create_orchestrator(
            evaluator, model_name=settings.model_name,
            code_revision=os.environ.get("FAULTLENS_SOURCE_REVISION", "unknown"),
        )
        metrics = orchestrator.initial_metrics()
        reader = CaseReader(evaluator.case_dir, evaluator.case_id)
        registry = _registry(reader)
        orchestrator.validate_toolset(registry)
        messages = orchestrator.prompt([{
            "role": "user",
            "content": "Investigate this anonymous RCAEval case using only the six bounded read-only case tools. "
                       "Missing telemetry is unavailable, not an empty successful observation. Submit a complete "
                       "FaultLens report. Include an evidence-supported ordered service_ranking when possible; "
                       "otherwise omit it or use an empty list.",
        }])
        if evaluator.condition == "warm":
            if evaluator.topology_path is None:
                raise ModelFailure("evaluator_topology_not_authorized")
            messages.insert(1, {"role": "system", "content": rcaeval_topology.worker_context(evaluator.topology_path)})
        metrics["prompt_sha256"] = hashlib.sha256(json.dumps(messages, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
        metrics["tools"] = [item["function"]["name"] for item in orchestrator.schemas()]
        metrics["data_revision"] = rcaeval_policy.DATA_REVISION
        last_request = protocol_messages(messages)
        last_context = list(messages)
        last_diagnostics = {}
        model_round = int(claimed["model_round"])
        report_repair = False
        recovered_assistant = claimed.get("pending_tool_call")
        if recovered_assistant is not None:
            if not isinstance(recovered_assistant, dict) or not isinstance(recovered_assistant.get("tool_calls"), list):
                raise ModelFailure("invalid_pending_tool_checkpoint")
    except (ModelFailure, ValueError) as exc:
        code = exc.code if isinstance(exc, ModelFailure) else "rcaeval_initialization_failed"
        metrics.setdefault("failure_context_snapshot", {
            "durable_messages": last_context,
            "model_request_messages": last_request,
            "diagnostics": last_diagnostics,
        })
        investigations.fail(pool, investigation_id, job_id, code, draft,
                            evaluation_result=metrics, worker_run_id=worker_run_id)
        return
    except Exception:
        investigations.fail(
            pool, investigation_id, job_id, "rcaeval_initialization_failed", draft,
            evaluation_result={
                **metrics,
                "failure_context_snapshot": {
                    "durable_messages": last_context,
                    "model_request_messages": last_request,
                    "diagnostics": last_diagnostics,
                },
            },
            worker_run_id=worker_run_id,
        )
        return

    def estimate(candidate: list[dict[str, Any]], tools: list[dict[str, Any]]) -> int:
        payload: dict[str, Any] = {"model": settings.model_name, "messages": candidate, "tools": tools,
                                   "stream": True, "thinking": {"type": settings.thinking},
                                   "max_tokens": settings.max_output_tokens}
        if tools:
            payload["tool_choice"] = ({"type": "function", "function": {"name": "submit_report"}}
                                      if len(tools) == 1 and tools[0]["function"]["name"] == "submit_report" else "auto")
        return settings.token_counter.estimate(payload) + settings.token_reserve

    async def call_model(candidate: list[dict[str, Any]], tools: list[dict[str, Any]], *,
                         compaction: bool = False, final_submission: bool = False) -> dict[str, Any]:
        choice: str | dict[str, Any] = ({"type": "function", "function": {"name": "submit_report"}}
                                        if final_submission else "auto")
        estimated = estimate(candidate, tools)
        metrics["estimated_input_tokens_total"] += estimated
        metrics["peak_input_tokens"] = max(metrics["peak_input_tokens"], estimated)
        metrics["peak_context_pressure"] = max(metrics["peak_context_pressure"], estimated / settings.model_context_tokens)
        remaining = rcaeval_policy.CASE_TIMEOUT_SECONDS - (time.monotonic() - started)
        if remaining <= 0:
            metrics.update(termination_reason="case_timeout", budget_trigger="timeout")
            raise ModelFailure("rcaeval_case_timeout")
        if rcaeval_policy.model_call_limit_reached(metrics, compaction=compaction):
            metrics["termination_reason"] = "model_call_limit"
            raise ModelFailure("rcaeval_model_call_limit")
        metrics["total_api_calls"] += 1
        metrics["model_calls"] += 1
        metrics["total_model_api_calls"] += 1
        if not compaction:
            metrics["budget_model_calls"] += 1
        if compaction:
            metrics["compaction_calls"] += 1
            metrics["context_summary_calls"] += 1
        elif not final_submission:
            metrics["decision_rounds"] += 1
        event = {"call_index": metrics["total_api_calls"], "decision_round": metrics["decision_rounds"],
                 "estimated_input_tokens": estimated, "compaction": compaction,
                 "final_submission": final_submission,
                 "advertised_tool_names": [item["function"]["name"] for item in tools],
                 "tool_choice": choice}
        metrics["model_call_events"].append(event)
        if rcaeval_policy.decision_budget_exceeded(metrics):
            raise ModelFailure("rcaeval_budget_exceeded")
        task = asyncio.create_task(asyncio.wait_for(
            complete(settings, candidate, tools=tools, tool_choice=choice,
                     evaluator_budget_final=final_submission,
                     response_capture_path=Path(os.environ["FAULTLENS_MODEL_RESPONSE_CAPTURE_PATH"])
                     if os.environ.get("FAULTLENS_MODEL_RESPONSE_CAPTURE_PATH") else None), remaining))
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=0.05)
                if investigations.is_cancelled(pool, investigation_id):
                    raise ModelFailure("investigation_cancelled")
                if done:
                    response = validate_response(await task)
                    tool_calls = response["choices"][0]["message"].get("tool_calls") or []
                    names = [item["function"]["name"] for item in tool_calls]
                    allowed = set(event["advertised_tool_names"])
                    event.update(response_finish_reason=response["choices"][0].get("finish_reason"),
                                 response_content_bytes=len((response["choices"][0]["message"].get("content") or "").encode()),
                                 tool_call_count=len(tool_calls), response_tool_names=[name for name in names if name in allowed],
                                 response_tool_name_diagnostics=[{"sha256": hashlib.sha256(name.encode()).hexdigest(), "length": len(name)} for name in names if name not in allowed])
                    return response
        except TimeoutError as exc:
            metrics.update(termination_reason="case_timeout", budget_trigger="timeout")
            raise ModelFailure("rcaeval_case_timeout") from exc
        finally:
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def summarize(candidate: list[dict[str, Any]]) -> dict[str, Any]:
        return validate_response(await call_model(protocol_messages(candidate), [], compaction=True))

    async def fit(active_tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        nonlocal messages, last_request, last_context, last_diagnostics
        original = list(messages)
        try:
            prepared, summary = await prepare_context(
                messages, settings=settings, generate=summarize, tools=active_tools,
                anchor_message_id=None, request_local_messages=[], preserve_historical_tool_results=True,
            )
        except ModelFailure as exc:
            last_context, last_request = original, protocol_messages(original)
            last_diagnostics = {"stage": "context_preparation", "failure_code": exc.code,
                                "durable_message_count": len(original), "request_message_count": len(last_request),
                                "estimated_input_tokens": estimate(last_request, active_tools),
                                "max_input_tokens": settings.max_input_tokens, "token_reserve": settings.token_reserve,
                                "model_context_tokens": settings.model_context_tokens,
                                "tool_names": [item["function"]["name"] for item in active_tools],
                                "compaction_completed": False}
            raise
        messages = list(prepared)
        last_context, last_request = messages, protocol_messages(messages)
        last_diagnostics = {"stage": "model_request", "durable_message_count": len(messages),
                            "request_message_count": len(last_request), "estimated_input_tokens": estimate(last_request, active_tools),
                            "max_input_tokens": settings.max_input_tokens, "token_reserve": settings.token_reserve,
                            "model_context_tokens": settings.model_context_tokens,
                            "tool_names": [item["function"]["name"] for item in active_tools],
                            "compaction_completed": summary is not None, "summary_present": summary is not None}
        return last_request

    try:
        while True:
            if rcaeval_policy.report_only(metrics):
                metrics["budget_trigger"] = metrics.get("budget_trigger") or "decision_round_limit"
                metrics["termination_reason"] = "decision_round_limit_report_only"
                active_tools = [investigations.SUBMIT_REPORT_TOOL]
                messages.append({"role": "system", "content": rcaeval_policy.REPORT_ONLY_MESSAGE})
            elif report_repair:
                active_tools = [investigations.SUBMIT_REPORT_TOOL]
            else:
                active_tools = orchestrator.schemas()
            replaying = recovered_assistant is not None
            if recovered_assistant is None:
                request = await fit(active_tools)
                response = await call_model(request, active_tools,
                                            final_submission=active_tools == [investigations.SUBMIT_REPORT_TOOL])
                response, _ = policy.process(response)
                choice = response["choices"][0]
                assistant = choice["message"]
                assistant.setdefault("content", None)
            else:
                assistant = recovered_assistant
                recovered_assistant = None
                choice = {"finish_reason": "tool_calls", "message": assistant}
            if choice["finish_reason"] != "tool_calls":
                if metrics.get("budget_trigger") == "decision_round_limit" or report_repair:
                    metrics["termination_reason"] = "final_report_not_submitted"
                    raise ModelFailure("missing_agent_report")
                report_repair = True
                messages.extend([assistant, {"role": "user", "content": "请通过 submit_report 提交完整报告，不得新增观测。"}])
                model_round += 1
                continue
            calls = assistant["tool_calls"]
            if report_repair and any(item["function"]["name"] in BENCHMARK_TOOL_NAMES for item in calls):
                metrics["termination_reason"] = "observation_not_allowed"
                raise ModelFailure("observation_not_allowed")
            denial = rcaeval_policy.response_denial(calls, BENCHMARK_TOOL_NAMES)
            if denial is not None:
                metrics.update(denial)
                raise ModelFailure("evaluator_tool_denied")
            active_set = orchestrator.toolset_for(active_tools)
            for item in calls:
                args = json.loads(item["function"]["arguments"])
                validate_tool_call(registry, active_set, item["function"]["name"], args)
            if not replaying:
                investigations.save_pending_tool_call(pool, investigation_id, job_id, assistant, model_round, worker_run_id=worker_run_id)
            if all(item["function"]["name"] in BENCHMARK_TOOL_NAMES for item in calls):
                messages.append(assistant)
                tool_calls = [
                    ToolCall(item["id"], item["function"]["name"],
                             json.loads(item["function"]["arguments"]),
                             mode=registry.get(item["function"]["name"]).execution_mode)
                    for item in calls
                ]

                def record(event: Any) -> None:
                    # Receipt persistence owns terminal settlement. Recording a
                    # failed dispatch here would prevent settling its safe receipt.
                    if event.state in {CallState.RUNNING, CallState.UNKNOWN}:
                        investigations.set_tool_lifecycle(
                            pool, investigation_id, model_round, event.call_id, event.state.value,
                            event.result, job_id=job_id, worker_run_id=worker_run_id,
                        )

                admission_errors: list[Exception] = []
                replayed_ids: set[str] = set()

                async def run_one(call: ToolCall) -> ToolCall:
                    try:
                        if replaying:
                            # Reuse the case-bound durable receipt after recovery;
                            # completed lifecycle rows must never re-enter running.
                            with pool.connection() as conn:
                                previous = conn.execute(
                                    "SELECT tool_name,arguments,result FROM investigation_tool_calls "
                                    "WHERE investigation_id=%s AND model_round=%s AND call_id=%s",
                                    (investigation_id, model_round, call.call_id),
                                ).fetchone()
                            if previous is not None:
                                if previous["tool_name"] != call.name or previous["arguments"] != call.arguments:
                                    raise ValueError("evaluator tool identity conflict")
                                call.result = dict(previous["result"])
                                call.state = (CallState.FAILED if rcaeval_run.classify_result(call.result) == "failed"
                                              else CallState.COMPLETED)
                                replayed_ids.add(call.call_id)
                                return call
                        return await execute_call(
                            call, registry, active_set,
                            lambda current: asyncio.to_thread(reader.dispatch, current.name, current.arguments),
                            record=record, defer_settlement=True,
                        )
                    except Exception as exc:
                        # Scheduler isolation applies to tool failures, not lost
                        # ownership or broken durable lifecycle writes. Drain the
                        # siblings, then abort before exposing uncommitted results.
                        admission_errors.append(exc)
                        raise

                batch_task = asyncio.create_task(execute_batch(
                    tool_calls, lambda call: asyncio.sleep(0),
                    concurrency_limit=4, runner=run_one,
                ))
                try:
                    while True:
                        done, _ = await asyncio.wait({batch_task}, timeout=0.05)
                        if investigations.is_cancelled(pool, investigation_id):
                            raise ModelFailure("investigation_cancelled")
                        if time.monotonic() - started >= rcaeval_policy.CASE_TIMEOUT_SECONDS:
                            metrics.update(termination_reason="case_timeout", budget_trigger="timeout")
                            raise ModelFailure("rcaeval_case_timeout")
                        if done:
                            batch = await batch_task
                            break
                finally:
                    if not batch_task.done():
                        batch_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await batch_task
                if admission_errors:
                    raise admission_errors[0]
                call_ids: list[str] = []
                # Database ownership fencing, evidence and metrics stay outside
                # the scheduler's exception isolation and in model call order.
                for admitted in batch.calls:
                    result = await asyncio.to_thread(
                        rcaeval_run.record_result, pool, investigation_id, job_id, worker_run_id,
                        admitted.call_id, admitted.name, admitted.arguments, admitted.result,
                        model_round, evaluator.case_id,
                    )
                    if admitted.call_id not in replayed_ids:
                        investigations.set_tool_lifecycle(
                            pool, investigation_id, model_round, admitted.call_id,
                            "failed" if admitted.state is CallState.FAILED or rcaeval_run.classify_result(result) == "failed" else "completed",
                            result, job_id=job_id, worker_run_id=worker_run_id,
                        )
                    metrics["tool_calls"] += 1
                    metrics["evidence_count"] += 1
                    kind = rcaeval_run.classify_result(result, metrics=True)
                    metrics["evidence_failed_count" if kind == "failed" else "evidence_partial_count" if kind == "partial" else "evidence_complete_count"] += 1
                    messages.append({"role": "tool", "tool_call_id": admitted.call_id, "content": json.dumps(result, ensure_ascii=False)})
                    call_ids.append(admitted.call_id)
                investigations.save_tool_batch_transition(pool, investigation_id, job_id, messages, call_ids, 0, worker_run_id=worker_run_id)
                model_round += 1
                continue
            if len(calls) != 1 or calls[0]["function"]["name"] != "submit_report":
                raise ModelFailure("evaluator_tool_denied")
            metrics["submit_calls"] += 1
            draft = json.loads(calls[0]["function"]["arguments"])
            try:
                investigations.validate_report(draft, investigations.evidence_ids(pool, investigation_id))
                prediction = orchestrator.official_prediction(evaluator.case_id, draft)
            except ValueError:
                if report_repair or metrics.get("budget_trigger") == "decision_round_limit":
                    metrics.update(delivery_status="no_report", outcome="undelivered", termination_reason="invalid_report")
                    raise ModelFailure("invalid_report")
                report_repair = True
                metrics.update(delivery_status="no_report", outcome="undelivered", termination_reason="invalid_report")
                investigations.save_draft(pool, investigation_id, job_id, draft)
                messages.extend([assistant, {"role": "tool", "tool_call_id": calls[0]["id"], "content": "报告格式校验失败，请提交完整报告。"}])
                investigations.save_tool_transition(pool, investigation_id, job_id, messages, calls[0]["id"], 0,
                                                    lifecycle_state="failed", lifecycle_result={"status": "failed", "error_code": "report_validation_failed"},
                                                    worker_run_id=worker_run_id)
                model_round += 1
                continue
            metrics.update(delivery_status="delivered", outcome="empty_ranking" if not draft.get("service_ranking") else "delivered",
                           termination_reason="report_submitted", total_model_api_calls=metrics["total_api_calls"],
                           elapsed_seconds=round(time.monotonic() - started, 6))
            investigations.complete(pool, investigation_id, job_id, draft, investigations.evidence_ids(pool, investigation_id),
                                    evaluation_prediction=(evaluator.case_id, prediction), evaluation_result=metrics, worker_run_id=worker_run_id)
            return
    except (ModelFailure, ValueError) as exc:
        code = exc.code if isinstance(exc, ModelFailure) else "report_validation_failed"
        metrics.update(elapsed_seconds=round(time.monotonic() - started, 6), total_model_api_calls=metrics["total_api_calls"],
                       delivery_status="no_report", outcome="timeout" if code == "rcaeval_case_timeout" else "undelivered",
                       termination_reason="case_timeout" if code == "rcaeval_case_timeout" else metrics.get("termination_reason") or code,
                       failure_context_snapshot={"durable_messages": last_context, "model_request_messages": last_request, "diagnostics": last_diagnostics})
        investigations.fail(pool, investigation_id, job_id, code, draft, evaluation_result=metrics, worker_run_id=worker_run_id)


async def run() -> None:
    configure_logging()
    settings = Settings.load()
    evaluator = rcaeval_run.EvaluatorRun.load()
    if evaluator is None:
        raise ValueError("RCAEval Worker requires evaluator authorization")
    policy = SensitivePolicy(settings)
    pool = create_pool(settings)
    try:
        worker_run_id = register_worker(pool)
        async def execute_investigation_attempt(investigation_id: str, job_id: int) -> None:
            if UUID(investigation_id) != evaluator.investigation_id:
                raise ModelFailure("evaluator_investigation_mismatch")
            await _run_attempt(pool, settings, policy, worker_run_id, evaluator, UUID(investigation_id), job_id)
        queue, _, task = create_queue(settings, execute_investigation=execute_investigation_attempt)
        async with queue.open_async():
            await queue.run_worker_async(queues=["investigations"], concurrency=1, wait=False)
    finally:
        pool.close()


def main() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(run())


if __name__ == "__main__":
    main()
