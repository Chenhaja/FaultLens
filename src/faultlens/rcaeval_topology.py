"""Evaluator-private handoff for topology produced by FaultLens refresh."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
from typing import Any
from uuid import UUID

MAX_EDGES = 1_000
MAX_ARTIFACT_BYTES = 256 * 1024
SCHEMA_VERSION = 1


def capture_refresh_artifact(*, pool: Any, settings: Any, refresh_id: str,
                             evidence_id: str, source_case_id: str,
                             split_path: Path, output_path: Path) -> dict[str, Any]:
    """Backward-compatible capture of one normal refresh observation."""
    return capture_refresh_artifacts(
        pool=pool, settings=settings, refresh_evidence=[(refresh_id, evidence_id)],
        source_case_id=source_case_id, split_path=split_path, output_path=output_path)


def capture_refresh_artifacts(*, pool: Any, settings: Any,
                              refresh_evidence: list[tuple[str, str]],
                              source_case_id: str, split_path: Path, output_path: Path,
                              source_trace_sha256: str | None = None,
                              limitations: list[str] | None = None) -> dict[str, Any]:
    """Union saved caller/callee observations, never infer relationships from spans.

    Counts are distinct saved trace identities per relationship, not repeated
    service-target refreshes of the same trace. Source and evaluation may overlap.
    """
    from faultlens.refresh import read_refresh_evidence

    if re.fullmatch(r"re2-ob-[0-9a-f]{32}", source_case_id) is None:
        raise ValueError("invalid historical source identity")
    if not 1 <= len(refresh_evidence) <= 2500:
        raise ValueError("invalid refresh provenance count")
    if source_trace_sha256 is not None and not re.fullmatch(r"[0-9a-f]{64}", source_trace_sha256):
        raise ValueError("invalid source trace digest")
    observations: dict[str, dict[str, Any]] = {}
    references = []
    values = []
    for run_id, item_id in sorted(set(refresh_evidence)):
        try:
            run_uuid, evidence_uuid = UUID(run_id), UUID(item_id)
        except ValueError:
            raise ValueError("invalid refresh provenance") from None
        evidence = read_refresh_evidence(pool, settings, run_uuid, evidence_uuid)
        if evidence is None or evidence.get("source") != "tempo":
            raise ValueError("refresh Tempo evidence is unavailable")
        with pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM topology_observations WHERE evidence_id=%s AND source='tempo' ORDER BY id",
                (evidence_uuid,),
            ).fetchall()
        if len(rows) != 1:
            raise ValueError("refresh topology observation is unavailable")
        observation = dict(rows[0])
        if observation["observed_start"] is None or observation["observed_end"] is None:
            raise ValueError("refresh observation window is unavailable")
        observations[str(observation["id"])] = observation
        references.append({"refresh_id": str(run_uuid), "evidence_id": str(evidence_uuid),
                           "observation_id": str(observation["id"])})
        values.append(evidence.get("value"))
    relationships: dict[tuple[str, str], set[str]] = {}
    reasons = list(limitations or [])
    for observation in observations.values():
        reasons.extend(observation.get("limitations") or [])
        if observation.get("completeness") != "complete":
            reasons.append("refresh_observation_partial")
        for edge in observation.get("edges") or []:
            if (isinstance(edge, dict) and isinstance(edge.get("caller"), str)
                    and isinstance(edge.get("callee"), str)):
                key = (edge["caller"], edge["callee"])
                relationships.setdefault(key, set()).add(observation["trace_id"])
                if len(relationships) > MAX_EDGES:
                    raise ValueError("refresh topology contains too many edges")
    topology = [{"caller": caller, "callee": callee, "observations": len(traces)}
                for (caller, callee), traces in sorted(relationships.items())]
    if not topology:
        raise ValueError("refresh topology contains no edges")
    canonical = json.dumps(values[0] if len(values) == 1 else values, ensure_ascii=False,
                           sort_keys=True, separators=(",", ":")).encode()
    artifact = {
        "schema_version": SCHEMA_VERSION,
        "system": "Online Boutique",
        "topology": topology,
        "limitations": list(dict.fromkeys([*reasons, "historical_not_current_evidence"])),
        "provenance": {
            "source_case_id": source_case_id,
            "trace_sha256": source_trace_sha256 or hashlib.sha256(canonical).hexdigest(),
            "trace_sha256_kind": "source_traces_parquet" if source_trace_sha256 else "refresh_evidence_value",
            "observation_start_us": min(int(o["observed_start"].timestamp() * 1_000_000) for o in observations.values()),
            "observation_end_us": max(int(o["observed_end"].timestamp() * 1_000_000) for o in observations.values()),
            "split_sha256": hashlib.sha256(Path(split_path).read_bytes()).hexdigest(),
            "refresh_id": references[0]["refresh_id"],
            "evidence_id": references[0]["evidence_id"],
            "refresh_evidence": references,
            "generation": "faultlens-refresh-topology-v1",
        },
    }
    encoded = (json.dumps(artifact, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":")) + "\n").encode()
    if len(encoded) > MAX_ARTIFACT_BYTES:
        raise ValueError("historical topology artifact exceeds resource limit")
    Path(output_path).write_bytes(encoded)
    load_topology_artifact(Path(output_path))
    return artifact


def load_topology_artifact(path: Path) -> dict[str, Any]:
    """Load and validate private artifact provenance before Worker activation."""
    if Path(path).stat().st_size > MAX_ARTIFACT_BYTES:
        raise ValueError("historical topology artifact exceeds resource limit")
    artifact: dict[str, Any] = json.loads(Path(path).read_bytes())
    if (artifact.get("schema_version") != SCHEMA_VERSION
            or artifact.get("system") != "Online Boutique"
            or not isinstance(artifact.get("topology"), list)
            or not isinstance(artifact.get("provenance"), dict)):
        raise ValueError("invalid historical topology artifact")
    provenance = artifact["provenance"]
    if (not isinstance(provenance.get("source_case_id"), str)
            or not re.fullmatch(r"re2-ob-[0-9a-f]{32}", provenance["source_case_id"])
            or not isinstance(provenance.get("trace_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", provenance["trace_sha256"])
            or type(provenance.get("observation_start_us")) is not int
            or type(provenance.get("observation_end_us")) is not int
            or provenance["observation_start_us"] >= provenance["observation_end_us"]):
        raise ValueError("invalid historical topology provenance")
    load_topology_payload(path)
    return artifact


def load_topology_payload(path: Path) -> dict[str, Any]:
    """Load only Worker-facing topology; discard evaluator-private provenance."""
    if Path(path).stat().st_size > MAX_ARTIFACT_BYTES:
        raise ValueError("historical topology artifact exceeds resource limit")
    artifact: dict[str, Any] = json.loads(Path(path).read_bytes())
    if artifact.get("schema_version") != SCHEMA_VERSION or not isinstance(artifact.get("topology"), list):
        raise ValueError("invalid historical topology artifact")
    topology = artifact["topology"]
    if not 1 <= len(topology) <= MAX_EDGES or any(
        not isinstance(edge, dict)
        or set(edge) != {"caller", "callee", "observations"}
        or not all(isinstance(edge.get(key), str) for key in ("caller", "callee"))
        or type(edge.get("observations")) is not int or edge["observations"] < 1
        for edge in topology
    ):
        raise ValueError("invalid historical topology edges")
    return {"system": artifact.get("system"), "topology": topology,
            "limitations": artifact.get("limitations", [])}


def worker_context(path: Path) -> str:
    """Render topology without evaluator-private case identity or file provenance."""
    payload = load_topology_payload(path)
    context = {"kind": "historical_topology_not_current_evidence", **payload,
               "boundary": "Historical sampled relationships are advisory only. They are not current telemetry; missing edges mean unknown, not absent. Current-window claims require current case evidence."}
    return "Historical topology (not current evidence): " + json.dumps(
        context, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
