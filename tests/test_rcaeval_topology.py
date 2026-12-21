import json
from pathlib import Path

from faultlens.rcaeval_topology import load_topology_payload, worker_context


def test_worker_payload_strips_refresh_provenance(tmp_path: Path) -> None:
    source_id = "re2-ob-" + "7" * 32
    artifact = tmp_path / "topology.json"
    artifact.write_text(json.dumps({
        "schema_version": 1,
        "system": "Online Boutique",
        "topology": [{"caller": "frontend", "callee": "checkout", "observations": 1}],
        "limitations": ["sampled_trace_not_complete_topology", "historical_not_current_evidence"],
        "provenance": {"source_case_id": source_id},
    }))

    payload = load_topology_payload(artifact)
    context = worker_context(artifact)

    assert payload["topology"][0]["caller"] == "frontend"
    assert source_id not in context
    assert "historical_topology_not_current_evidence" in context


def test_worker_payload_rejects_oversized_edge_list(tmp_path: Path) -> None:
    artifact = tmp_path / "topology.json"
    artifact.write_text(json.dumps({
        "schema_version": 1,
        "system": "Online Boutique",
        "topology": [{"caller": "a", "callee": "b", "observations": 1}] * 1001,
    }))
    try:
        load_topology_payload(artifact)
    except ValueError as exc:
        assert str(exc) == "invalid historical topology edges"
    else:
        raise AssertionError("oversized edge list was accepted")
