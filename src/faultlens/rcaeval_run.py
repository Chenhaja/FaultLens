"""Evaluator-private activation and durable evidence for one development case.

No API request, model message, database context or tool argument can activate this
mode. The evaluator supplies a complete environment before starting the Worker.
Only the anonymous reader and its results cross into the model conversation.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any, Mapping
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb


@dataclass(frozen=True)
class EvaluatorRun:
    investigation_id: UUID
    case_dir: Path
    case_id: str
    condition: str = "cold"
    topology_path: Path | None = None

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None) -> EvaluatorRun | None:
        env = os.environ if env is None else env
        keys = ("FAULTLENS_RCAEVAL_INVESTIGATION", "FAULTLENS_RCAEVAL_CASE",
                "FAULTLENS_RCAEVAL_ID", "FAULTLENS_RCAEVAL_SPLIT")
        values = [env.get(key, "") for key in keys]
        condition = env.get("FAULTLENS_RCAEVAL_TOPOLOGY_CONDITION", "cold")
        topology_value = env.get("FAULTLENS_RCAEVAL_TOPOLOGY_ARTIFACT", "")
        if not any(values):
            if condition != "cold" or topology_value:
                raise ValueError("topology condition requires evaluator authorization")
            return None
        if not all(values):
            raise ValueError("incomplete evaluator authorization")
        if condition not in {"cold", "warm"} or bool(topology_value) != (condition == "warm"):
            raise ValueError("invalid evaluator topology condition")
        identifier, directory, case_id, split_path = values
        if re.fullmatch(r"re2-ob-[0-9a-f]{32}", case_id) is None:
            raise ValueError("invalid anonymous case identity")
        split = json.loads(Path(split_path).read_bytes())
        partitions = split["splits"]
        if (not isinstance(partitions.get("development"), list)
                or not isinstance(partitions.get("validation"), list)
                or not isinstance(partitions.get("test"), list)):
            raise ValueError("invalid frozen evaluator split")
        topology_path: Path | None = None
        if condition == "warm":
            from faultlens.rcaeval_topology import load_topology_artifact
            topology_path = Path(topology_value).resolve(strict=True)
            if not topology_path.is_file() or topology_path.is_symlink():
                raise ValueError("invalid evaluator topology artifact")
            artifact = load_topology_artifact(topology_path)
            if artifact["provenance"].get("generation") != "faultlens-refresh-topology-v1":
                raise ValueError("Warm evaluator requires a topology produced by FaultLens refresh")
            if artifact["provenance"].get("split_sha256") != hashlib.sha256(Path(split_path).read_bytes()).hexdigest():
                raise ValueError("evaluator topology freeze mismatch")
        if (case_id not in partitions["development"]
                or case_id in partitions["validation"] or case_id in partitions["test"]):
            raise ValueError("evaluator Worker only accepts a development case")
        if "smoke" in split and case_id not in split["smoke"]:
            raise ValueError("evaluator Worker only accepts a frozen smoke case")
        root = Path(directory).resolve(strict=True)
        if not root.is_dir() or root.is_symlink() or (root / "task.json").is_symlink():
            raise ValueError("invalid anonymous case directory")
        task = json.loads((root / "task.json").read_bytes())
        if task.get("case_id") != case_id or task.get("dataset") != "re2-ob":
            raise ValueError("anonymous case identity mismatch")
        return cls(UUID(identifier), root, case_id, condition,
                   topology_path if condition == "warm" else None)


def official_prediction_row(case_id: str, report: dict[str, Any]) -> dict[str, Any]:
    """Serialize the Agent's order verbatim in the pinned official ranks shape."""
    ranking = report.get("service_ranking", [])
    if (re.fullmatch(r"re2-ob-[0-9a-f]{32}", case_id) is None
            or not isinstance(ranking, list)
            or any(not isinstance(item, str) or not item.strip() for item in ranking)
            or len(ranking) != len(set(ranking))):
        raise ValueError("invalid case identity or service_ranking")
    return {"case_id": case_id, "ranks": list(ranking)}


def record_case_result(pool: Any, identifier: UUID, result: dict[str, Any]) -> None:
    """Persist one machine-readable evaluator outcome without changing product reports."""
    if not isinstance(result.get("case_id"), str) or re.fullmatch(r"re2-ob-[0-9a-f]{32}", result["case_id"]) is None:
        raise ValueError("invalid anonymous case result identity")
    with pool.connection() as conn:
        conn.execute(
            "INSERT INTO rcaeval_case_results(investigation_id,result) VALUES (%s,%s) "
            "ON CONFLICT (investigation_id) DO UPDATE SET result=EXCLUDED.result, created_at=now()",
            (identifier, Jsonb(result)),
        )


def classify_result(result: Mapping[str, Any], *, metrics: bool = False) -> str:
    """Classify evidence, preserving legacy metrics truthiness for non-bool flags."""
    if result.get("status") in {"unavailable", "failed"} or "error" in result:
        return "failed"
    partial = (bool(result.get("partial")) or bool(result.get("truncated"))) if metrics else (
        result.get("partial") is True or result.get("truncated") is True)
    return "partial" if partial or bool(result.get("warnings")) else "complete"


def record_result(pool: Any, identifier: UUID, job_id: int, worker_run_id: UUID,
                  call_id: str, name: str, arguments: dict[str, Any], result: dict[str, Any],
                  model_round: int, case_id: str) -> dict[str, Any]:
    """Save a case-bound tool receipt and evidence atomically before model visibility."""
    from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES
    if name not in BENCHMARK_TOOL_NAMES:
        raise ValueError("evaluator tool denied")
    eid, tid = uuid4(), uuid4()
    result = {**result, "evidence_ids": [str(eid)]}
    completeness = classify_result(result)
    unavailable = completeness == "failed"
    with pool.connection() as conn:
        with conn.transaction():
            owner = conn.execute(
                "SELECT i.id FROM investigations i JOIN worker_runs w ON w.id=i.worker_run_id "
                "WHERE i.id=%s AND i.job_id=%s AND i.worker_run_id=%s AND i.status='running' "
                "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF i",
                (identifier, job_id, worker_run_id),
            ).fetchone()
            if owner is None:
                raise ValueError("evaluator attempt no longer owned")
            previous = conn.execute(
                "SELECT tool_name,arguments,result FROM investigation_tool_calls "
                "WHERE investigation_id=%s AND model_round=%s AND call_id=%s",
                (identifier, model_round, call_id),
            ).fetchone()
            if previous is not None:
                if previous["tool_name"] != name or previous["arguments"] != arguments:
                    raise ValueError("evaluator tool identity conflict")
                return dict(previous["result"])
            conn.execute(
                "INSERT INTO investigation_tool_calls(id,investigation_id,model_round,call_id,tool_name,arguments,status,result) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (tid, identifier, model_round, call_id, name, Jsonb(arguments),
                 "failed" if unavailable else "succeeded", Jsonb(result)),
            )
            conn.execute(
                "INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,query,completeness,value) "
                "VALUES (%s,%s,%s,'rcaeval',%s,%s,%s,%s)",
                (eid, identifier, tid, case_id, name, completeness, Jsonb(result)),
            )
    return result
