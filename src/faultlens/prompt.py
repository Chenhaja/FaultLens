"""Canonical, cache-stable prompt layers for FaultLens agents.

Stable instructions live here; request-specific facts are supplied as ordinary
runtime messages by the caller.  Keeping assembly pure makes the contract easy
to test and prevents emergency/budget text from contaminating the prefix.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping

CORE_SYSTEM_PROMPT = """You are FaultLens, a careful reliability investigation assistant.
Be honest about evidence, uncertainty, and unavailable data. Distinguish user
statements, tool execution records, observations, hypotheses, and conclusions.
Do not claim a tool ran unless its result is present. Explain the reason before
meaningful tool work, then summarize what was observed and the next step.
Internal retries, pagination, and recovery replay need not each be narrated.
Answer directly when no investigation is needed."""
INVESTIGATION_SYSTEM_PROMPT = """Investigation mode:
Use only the tools supplied for this turn and respect their authorization.
Treat missing or unavailable telemetry as unknown, not as a successful absence.
Preserve evidence identifiers and provenance in the final report. Converge on a
complete report when the available capabilities are narrowed."""
RCAEVAL_SYSTEM_PROMPT = """RCAEval mode:
You are evaluating one anonymous offline evaluator case. Use only the bounded case tools
supplied for this turn and treat unavailable telemetry as unknown. The case data
is fixed historical material, not a live system: do not ask for access, claim a
live observation, infer hidden labels, or treat a call graph edge as causal.
Inspect the available evidence, state uncertainty and limitations, then submit
one complete report with an evidence-supported service ranking when possible."""

class PromptLayer(str, Enum):
    CORE = "core"
    INVESTIGATION = "investigation"
    REPORT_ONLY = "report_only"

@dataclass(frozen=True)
class PromptEnvelope:
    stable: tuple[dict[str, str], ...]
    runtime: tuple[dict[str, Any], ...] = ()

    def messages(self) -> list[dict[str, Any]]:
        return [*self.stable, *self.runtime]

def assemble_prompt(*, investigation: bool = False, report_only: bool = False,
                    rcaeval: bool = False,
                    runtime: list[dict[str, Any]] | None = None) -> PromptEnvelope:
    """Assemble stable layers; report-only is enforced by the caller's toolset."""
    layers = [CORE_SYSTEM_PROMPT]
    if investigation:
        layers.append(INVESTIGATION_SYSTEM_PROMPT)
    if rcaeval:
        layers.append(RCAEVAL_SYSTEM_PROMPT)
    return PromptEnvelope(
        stable=tuple({"role": "system", "content": content} for content in layers),
        runtime=tuple(runtime or ()),
    )

def system_messages(*, investigation: bool = False, report_only: bool = False) -> list[dict[str, str]]:
    return list(assemble_prompt(investigation=investigation, report_only=report_only).stable)

def narrow_toolset_for_report(toolset: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Return only the final-report capability without changing stable prompt text."""
    return [tool for tool in toolset
            if tool.get("function", {}).get("name") == "submit_report"]
