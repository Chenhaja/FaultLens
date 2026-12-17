from typing import Any

import pytest

from test_topology import database, save_evidence, trace_payload


def test_historical_investigation_context_is_provenance_rich_and_leakage_free() -> None:
    from faultlens.worker import _historical_topology_context

    history = [{
        "id": "old-observation", "connection_id": "tempo-prod", "scope": None,
        "source": "tempo", "trace_id": "trace-old", "observed_start": "2024-01-01",
        "observed_end": "2024-01-02", "completeness": "complete", "trigger": "investigation",
        "reason": "trace_read", "evidence_id": "evidence-old", "evidence_available": True,
        "limitations": ["sampled_trace_not_complete_topology"], "absence": "unknown",
        "edges": [{"caller": "checkout", "callee": "payments"}],
    }]
    mappings = [{
        "service": "payments", "source": "tempo", "connection_id": "tempo-prod",
        "scope": None, "query_identifier": "service.name=payments", "status": "verified",
        "evidence_id": "evidence-map", "recorded_at": "2024-01-02", "uncertainty": "asserted",
    }, {
        "service": "payments", "source": "tempo", "connection_id": "tempo-prod",
        "scope": None, "query_identifier": "candidate-only", "status": "candidate",
        "evidence_id": None, "recorded_at": "2024-01-02", "uncertainty": "unverified",
    }]
    context = _historical_topology_context(
        request="Investigate checkout errors", connection_id="tempo-prod",
        observations=history, mappings=mappings, configured_connections={"tempo-prod"},
    )
    assert "historical" in context.lower()
    assert "trace-old" in context and "evidence-old" in context
    assert "unknown" in context and "sampled_trace_not_complete_topology" in context
    assert "service.name=payments" in context
    assert "candidate-only" not in context
    assert "Investigate checkout errors" not in context
    assert "current" in context.lower()
    assert "future-trace" not in context


def test_topology_context_never_suggests_unconfigured_neighbors() -> None:
    from faultlens.worker import _historical_topology_context

    context = _historical_topology_context(
        request="Investigate checkout", connection_id="unconfigured",
        observations=[{"edges": [{"caller": "checkout", "callee": "secret-neighbor"}]}],
        mappings=[], configured_connections=set(),
    )
    assert "secret-neighbor" not in context
    assert "unavailable" in context.lower()


from test_topology import database, save_evidence, trace_payload


def test_investigation_agent_has_a_mapping_submission_tool() -> None:
    from faultlens.investigations import SUBMIT_SERVICE_MAPPING_TOOL

    function = SUBMIT_SERVICE_MAPPING_TOOL["function"]
    assert function["name"] == "submit_service_mapping"
    assert function["parameters"]["properties"]["status"]["enum"] == ["candidate", "verified"]
    assert function["parameters"]["additionalProperties"] is False


def test_mapping_versions_preserve_candidates_and_unknown_scope(database: Any) -> None:
    from faultlens.service_mappings import append_mapping, list_mappings

    first = append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                           source="tempo", query_identifier="service.name=checkout",
                           status="candidate", evidence_id=None, uncertainty="identity unverified")
    second = append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                            source="tempo", query_identifier="service.name=payments",
                            status="candidate", evidence_id=None, uncertainty="conflicting candidate")
    rows = list_mappings(database, connection_id="tempo", scope=None)
    assert {row["id"] for row in rows} == {first, second}
    assert {row["version"] for row in rows} == {1, 2}
    assert {row["query_identifier"] for row in rows} == {
        "service.name=checkout", "service.name=payments"
    }
    assert all(row["scope"] is None for row in rows)


def test_agent_can_promote_only_its_saved_complete_successful_source_evidence(database: Any) -> None:
    from faultlens.service_mappings import append_mapping

    evidence_id = save_evidence(database, trace_payload())
    mapping_id = append_mapping(
        database, service="checkout", connection_id="tempo", scope=None,
        source="tempo", query_identifier="trace-1", status="verified",
        evidence_id=evidence_id, uncertainty="Agent semantic identity assertion; scope unknown",
    )
    assert mapping_id
    with pytest.raises(ValueError):
        append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                       source="prometheus", query_identifier="trace-1", status="verified",
                       evidence_id=evidence_id, uncertainty="wrong source")
    with pytest.raises(ValueError):
        append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                       source="tempo", query_identifier="not present", status="verified",
                       evidence_id=evidence_id, uncertainty="not linked")
    noise_payload = trace_payload()
    noise_payload["unrelated_note"] = "query-identifier-not-present appears in this annotation"
    unrelated_text_evidence = save_evidence(database, noise_payload)
    with pytest.raises(ValueError):
        append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                       source="tempo", query_identifier="query-identifier-not-present", status="verified",
                       evidence_id=unrelated_text_evidence, uncertainty="unrelated text is not evidence linkage")
    partial = save_evidence(database, trace_payload(), completeness="partial")
    with pytest.raises(ValueError):
        append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                       source="tempo", query_identifier="trace-1", status="verified",
                       evidence_id=partial, uncertainty="partial evidence")


def test_partial_refresh_records_source_failure_without_replacing_history(database: Any) -> None:
    from faultlens.service_mappings import append_mapping, list_mappings, list_refreshes, persist_refresh

    previous = append_mapping(database, service="checkout", connection_id="tempo", scope=None,
                               source="tempo", query_identifier="old", status="candidate",
                               evidence_id=None, uncertainty="earlier observation")
    run_id = persist_refresh(database, connection_id="tempo", scope=None, outcomes=[
        {"source": "tempo", "mappings": [{"service": "checkout", "source": "tempo",
         "query_identifier": "new", "status": "candidate", "evidence_id": None,
         "uncertainty": "new observation"}]},
        {"source": "prometheus", "error": "source unavailable"},
    ])
    assert {row["id"] for row in list_mappings(database, connection_id="tempo", scope=None)} >= {previous}
    refresh = [row for row in list_refreshes(database, connection_id="tempo", scope=None) if row["id"] == run_id]
    assert {row["source"]: row["status"] for row in refresh} == {
        "tempo": "succeeded", "prometheus": "failed"
    }


def test_mapping_refresh_input_is_bounded(database: Any) -> None:
    from faultlens.service_mappings import persist_refresh

    with pytest.raises(ValueError):
        persist_refresh(database, connection_id="tempo", scope=None,
                        outcomes=[{"source": f"source-{index}", "error": "failed"} for index in range(33)])
