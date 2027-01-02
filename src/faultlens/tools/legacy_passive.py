"""Passive tool compatibility for the retained legacy investigation queue."""
from __future__ import annotations

import asyncio
from typing import Any, Literal
from uuid import UUID

from psycopg_pool import ConnectionPool

from faultlens import investigations
from faultlens.config import Settings
from faultlens.loki import LokiFailure
from faultlens.prometheus import PrometheusFailure
from faultlens.refresh import Source
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.tempo import TempoFailure
from faultlens.tool_pipeline import CallState, ToolCall
from faultlens.tool_registry import ToolRegistry, ToolSet, validate_tool_call


def _source(name: str) -> Source | None:
    if name in investigations.TEMPO_TOOL_NAMES:
        return "tempo"
    if name in investigations.LOKI_TOOL_NAMES:
        return "loki"
    if name in investigations.PROMETHEUS_TOOL_NAMES:
        return "prometheus"
    return None


def handles(name: str) -> bool:
    return _source(name) is not None


def _failure(code: str) -> dict[str, Any]:
    return {"status": "failed", "error_code": code, "evidence_ids": [], "requeried": False}


async def execute(
    call: ToolCall, registry: ToolRegistry, toolset: ToolSet, pool: ConnectionPool[Any],
    investigation_id: UUID, settings: Settings, policy: SensitivePolicy,
    *, model_round: int, observations_allowed: bool,
) -> Any:
    """Dispatch the owning declaration using its legacy investigation contract."""
    declaration = validate_tool_call(registry, toolset, call.name, call.arguments)
    if not handles(call.name):
        raise ValueError("not a passive legacy investigation tool")
    try:
        return await asyncio.to_thread(
            declaration.executor, pool, investigation_id, call.call_id,
            call.name, call.arguments, settings, policy,
            model_round=model_round, observations_allowed=observations_allowed,
        )
    except (PrometheusFailure, LokiFailure, TempoFailure, SensitiveFailure, ValueError) as exc:
        code = exc.code if isinstance(exc, (PrometheusFailure, LokiFailure, TempoFailure)) else (
            "sensitive_processing_failed" if isinstance(exc, SensitiveFailure)
            else "invalid_observation_arguments"
        )
        return _failure(code)


def lifecycle_completion(call: ToolCall) -> tuple[Literal["failed", "completed"], dict[str, Any]] | None:
    """Select a legacy settlement without writing it or settling admission failures."""
    if call.state is not CallState.RUNNING or not handles(call.name):
        return None
    # Lifecycle rows historically use a smaller fallback than the model result.
    result = call.result if isinstance(call.result, dict) else {"status": "failed", "error_code": "tool_execution_failed"}
    state: Literal["failed", "completed"] = "failed" if result.get("status") in {"failed", "denied", "rejected"} else "completed"
    return state, result


def result_for_model(result: Any) -> dict[str, Any]:
    return result if isinstance(result, dict) else _failure("tool_execution_failed")


def refresh_acquisition(name: str, call_id: str) -> tuple[Source, str] | None:
    """Exclude evidence reads; keep failed acquisitions for partial refresh accounting."""
    source = _source(name)
    return (source, call_id) if source is not None and not name.endswith("_read_evidence") else None
