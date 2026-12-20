"""Evaluator-private feasibility checks for a three-system paired protocol."""
from __future__ import annotations

from collections.abc import Iterable, Set
import re
from typing import Any

SYSTEMS = ("ob", "ss", "tt")


def preflight_three_system_protocol(
    cases: Iterable[dict[str, Any]], *, protected_source_keys: Set[str],
) -> dict[str, Any]:
    """Select one historical and two later cases per system without labels.

    The input is evaluator-private metadata. Only anonymous case IDs and safe
    structural statuses are returned. This function does not freeze a split or
    make any model call.
    """
    rows = list(cases)
    case_ids: set[str] = set()
    source_keys: set[str] = set()
    by_system: dict[str, list[dict[str, Any]]] = {system: [] for system in SYSTEMS}
    for case in rows:
        system = case.get("system")
        if system not in by_system:
            raise ValueError("unsupported benchmark system")
        source_key = case.get("source_key")
        case_id = case.get("case_id")
        if not isinstance(source_key, str) or not isinstance(case_id, str):
            raise ValueError("case identity is incomplete")
        if re.fullmatch(rf"re2-{system}-[0-9a-f]{{32}}", case_id) is None:
            raise ValueError("case ID is not anonymous for its system")
        if case_id in case_ids or source_key in source_keys:
            raise ValueError("duplicate source case identity")
        case_ids.add(case_id)
        source_keys.add(source_key)
        if source_key in protected_source_keys:
            continue
        starts = case.get("observation_start")
        ends = case.get("observation_end")
        if (type(starts) is not int or type(ends) is not int or starts >= ends):
            raise ValueError("invalid observation window")
        by_system[system].append(case)

    assignments: dict[str, dict[str, Any]] = {}
    unavailable: list[str] = []
    blocked: dict[str, list[str]] = {}
    for system in SYSTEMS:
        ordered = sorted(by_system[system], key=lambda case: (
            case["observation_start"], case["observation_end"], case["source_key"],
        ))
        reasons: list[str] = []
        if len(ordered) < 3:
            blocked[system] = ["fewer than three candidate cases"]
            continue
        history, first_evaluation, second_evaluation = ordered[:3]
        if any(not selected.get("integrity_verified", False)
               for selected in (history, first_evaluation, second_evaluation)):
            reasons.append("selected candidate integrity is not verified")
        if any(not selected.get("within_reader_limits", False)
               for selected in (history, first_evaluation, second_evaluation)):
            reasons.append("selected candidate is outside reader limits")
        if history["observation_end"] > first_evaluation["observation_start"]:
            reasons.append("history/evaluation observation windows overlap")
        if first_evaluation["observation_end"] > second_evaluation["observation_start"]:
            reasons.append("evaluation observation windows overlap")
        if any(not selected.get("topology_available", False)
               for selected in (history, first_evaluation, second_evaluation)):
            unavailable.append(system)
        assignments[system] = {
            "history": history["case_id"],
            "evaluation": [first_evaluation["case_id"], second_evaluation["case_id"]],
        }
        if reasons:
            blocked[system] = reasons

    return {
        "schema_version": 1,
        "protocol_version": "faultlens-re2-three-system-cold-warm-v1",
        "execution_ready": not unavailable and not blocked,
        "assignments": assignments,
        "blocked_systems": blocked,
        "topology_unavailable_systems": unavailable,
        "history_policy": "one oldest eligible case per system; two later cases",
        "answer_labels_used_for_selection": False,
    }
