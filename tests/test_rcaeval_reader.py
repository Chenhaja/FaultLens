"""Read-only benchmark seam contracts; synthetic data plus opt-in local blind smoke."""
import json
from pathlib import Path

import pytest

from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES, BENCHMARK_TOOLS, CaseReader

CASE_ID = "re2-ob-" + "a" * 32


@pytest.fixture
def blind(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    task = {"case_id": CASE_ID, "system": "Online Boutique", "inject_time": 1000,
            "standard_window": {"start": 400, "end": 1600},
            "files": {f"{m}.parquet": f"{m}.parquet" for m in ("metrics", "logs", "traces")},
            "answer": "PRIVATE_SENTINEL", "source": "PRIVATE_SENTINEL"}
    (tmp_path / "task.json").write_text(json.dumps(task))
    pq.write_table(pa.table({"time": [999, 1000, 1001], "cart_cpu": [1., 3., 5.],
                             "cart_latency-50": [1., 1., 1.],
                             "cart_latency-90": [2., 4., 8.]}), tmp_path / "metrics.parquet")
    pq.write_table(pa.table({"timestamp": [999000, 1000000, 1001000],
                             "service": ["cart"] * 3,
                             "message": ["timeout 1", "timeout 2", "ok"]}), tmp_path / "logs.parquet")
    pq.write_table(pa.table({"startTime": [999000000, 1000000000, 1001000000],
                             "traceID": ["t1", "t1", "t2"], "spanID": ["p", "c", "c"],
                             "parentSpanID": ["", "p", "p"],
                             "serviceName": ["front", "cart", "cart"],
                             "operationName": ["get"] * 3, "duration": [1000, 2000, 3000],
                             "statusCode": [0, 2, None]}), tmp_path / "traces.parquet")
    return tmp_path


def test_metric_timestamp_quality_is_unavailable_or_visibly_partial(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"time": ["bad", "also-bad"], "cart_cpu": [1., 2.]}),
                   blind / "metrics.parquet")
    reader = CaseReader(blind, CASE_ID)
    assert reader.dispatch("get_metric", {"name": "cart_cpu"})["status"] == "unavailable"

    pq.write_table(pa.table({"time": ["999", "bad", "1001"], "cart_cpu": [1., 50., 5.]}),
                   blind / "metrics.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("get_metric", {"name": "cart_cpu"})
    assert result["series"] == [[999., 1.], [1001., 5.]]
    assert result["partial"] is True
    assert result["warnings"]


def test_search_logs_and_trace_summary_report_limit_truncation(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"timestamp": [999, 1000], "service": ["cart", "cart"],
                             "message": ["timeout", "connection refused"]}), blind / "logs.parquet")
    pq.write_table(pa.table({"startTime": [999, 1000], "traceID": ["t1", "t1"],
                             "spanID": ["p", "c"], "parentSpanID": ["", "p"],
                             "serviceName": ["front", "cart"], "operationName": ["get", "post"],
                             "duration": [1000, 2000], "statusCode": [0, 2]}),
                   blind / "traces.parquet")
    logs = CaseReader(blind, CASE_ID).dispatch("search_logs", {"limit": 1})
    traces = CaseReader(blind, CASE_ID).dispatch("trace_summary", {"top_k": 1})
    assert logs["truncated"] is True
    assert traces["truncated"] is True


def test_metric_batch_preserves_each_metric_request_semantics(blind):
    reader = CaseReader(blind, CASE_ID)
    batch = reader.dispatch("get_metrics", {"metrics": [
        {"name": "cart_cpu", "start": 900, "end": 1100, "points": 2},
        {"name": "cart_latency", "start": 999, "end": 1001, "points": 1},
    ]})

    assert batch == {"metrics": [
        {"name": "cart_cpu", "series": [[999., 1.], [1000., 4.]],
         "before_inject": {"mean": 1., "max": 1.}, "after_inject": {"mean": 4., "max": 5.}},
        {"name": "cart_latency", "series": [[999., 3.]],
         "before_inject": {"mean": 2., "max": 2.}, "after_inject": {"mean": 4., "max": 4.}},
    ]}


def test_metric_batch_rejects_duplicate_names_and_out_of_bounds_requests(blind):
    reader = CaseReader(blind, CASE_ID)
    for requests in (
        [{"name": "cart_cpu"}, {"name": "cart_cpu", "points": 2}],
        [{"name": "cart_cpu", "points": 121}],
        [{"name": "cart_cpu", "start": 300}],
        [{"name": "cart_cpu"}] * 9,
        [],
    ):
        result = reader.dispatch("get_metrics", {"metrics": requests})
        assert result == {"error": "tool or arguments not permitted"}


def test_metric_batch_is_all_or_nothing_when_aggregate_output_exceeds_cap(blind, monkeypatch):
    import faultlens.rcaeval_reader as module

    monkeypatch.setattr(module, "MAX_OUTPUT_BYTES", 220)
    result = CaseReader(blind, CASE_ID).dispatch("get_metrics", {"metrics": [
        {"name": "cart_cpu"}, {"name": "cart_latency"},
    ]})
    assert result == {"error": "result exceeds output limit", "truncated": True}
    assert len(json.dumps(result, allow_nan=False).encode()) <= 220


def test_metric_batch_keeps_partial_and_unavailable_distinctions(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"time": ["999", "bad", "1001"], "cart_cpu": [1., 99., 5.],
                             "cart_latency-50": [1., 1., 1.], "cart_latency-90": [2., 4., 8.]}),
                   blind / "metrics.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("get_metrics", {"metrics": [
        {"name": "cart_cpu"}, {"name": "cart_latency"},
    ]})
    assert result["partial"] is True
    assert result["metrics"][0]["partial"] is True
    assert result["metrics"][0]["warnings"]
    assert result["metrics"][1]["partial"] is True
    pq.write_table(pa.table({"time": ["bad", "also-bad"], "cart_cpu": [1., 2.],
                             "cart_latency-50": [1., 1.], "cart_latency-90": [2., 4.]}),
                   blind / "metrics.parquet")
    assert CaseReader(blind, CASE_ID).dispatch("get_metrics", {"metrics": [
        {"name": "cart_cpu"}, {"name": "cart_latency"},
    ]})["status"] == "unavailable"


def test_schemas_expose_exactly_seven_tools():
    expected = {"describe_case", "list_metrics", "get_metric", "get_metrics", "search_logs", "trace_summary", "call_graph"}
    assert set(BENCHMARK_TOOL_NAMES) == expected
    assert len(BENCHMARK_TOOLS) == 7
    schema = next(tool["function"] for tool in BENCHMARK_TOOLS if tool["function"]["name"] == "get_metrics")
    assert schema["parameters"]["additionalProperties"] is False
    assert schema["parameters"]["properties"]["metrics"]["maxItems"] == 8
    for tool in BENCHMARK_TOOLS:
        assert tool["type"] == "function"
        assert tool["function"]["name"] in expected
        assert tool["function"]["parameters"]["additionalProperties"] is False


def test_describe_projects_safe_fields_and_derives_candidates(blind):
    result = CaseReader(blind, CASE_ID).dispatch("describe_case", {})
    assert result["case_id"] == CASE_ID
    assert result["candidate_services"] == ["cart"]
    assert result["telemetry"] == {m: "available" for m in ("metrics", "logs", "traces")}
    serialized = json.dumps(result, allow_nan=False)
    assert "PRIVATE_SENTINEL" not in serialized
    assert str(blind) not in serialized and "files" not in result


def test_metrics_normalized_and_aggregated(blind):
    reader = CaseReader(blind, CASE_ID)
    assert reader.dispatch("list_metrics", {"service": "cart"})["metrics"] == ["cart_cpu", "cart_latency"]
    result = reader.dispatch("get_metric", {"name": "cart_cpu", "points": 2})
    assert len(result["series"]) == 2
    assert result["series"] == [[999., 1.], [1000., 4.]]
    assert result["before_inject"] == {"mean": 1., "max": 1.}
    assert result["after_inject"] == {"mean": 4., "max": 5.}


def test_logs_trace_units_and_trace_scoped_parent_join(blind):
    # Epoch-scale timestamps allow automatic seconds/ms/us/ns detection.
    import pyarrow as pa
    import pyarrow.parquet as pq
    for name, column, scale in [("logs", "timestamp", 1000), ("traces", "startTime", 1000000)]:
        path = blind / f"{name}.parquet"
        table = pq.read_table(path)
        values = [1700000000 * scale + i * scale for i in (-1, 0, 1)]
        table = table.set_column(table.schema.get_field_index(column), column, pa.array(values))
        pq.write_table(table, path)
    task = json.loads((blind / "task.json").read_text())
    task.update(inject_time=1700000000, standard_window={"start": 1699999400, "end": 1700000600})
    (blind / "task.json").write_text(json.dumps(task))
    reader = CaseReader(blind, CASE_ID)
    logs = reader.dispatch("search_logs", {"pattern": "TIMEOUT"})
    assert logs["matches"] == 2
    assert logs["groups"][0]["before"] == logs["groups"][0]["after"] == 1
    rows = reader.dispatch("trace_summary", {"service": "cart"})["rows"]
    assert rows[0]["after"]["p50_ms"] == 2.5
    assert rows[0]["after"]["errors"] == 1
    assert reader.dispatch("call_graph", {})["edges"] == [{"caller": "front", "callee": "cart", "calls": 1}]


@pytest.mark.parametrize("name,args", [
    ("rank_anomalies", {}), ("ask_user", {}), ("submit", {}), ("shell", {}),
    ("__init__", {}), ("get_metric", {"name": "cart_cpu", "path": "../private"}),
    ("get_metric", {}), ("get_metric", {"name": "cart_cpu", "points": True}),
    ("get_metric", {"name": "cart_cpu", "points": 121}),
    ("search_logs", {"pattern": "(a+)+$"}),
    ("trace_summary", {"top_k": -1}), ("describe_case", []),
    ("get_metric", {"name": "cart_cpu", "start": 0}),
])
def test_dispatch_rejects_unsafe_requests(blind, name, args):
    # No unsafe request should get as far as data access or echo its arguments.
    reader = CaseReader(blind, CASE_ID)
    result = reader.dispatch(name, args)
    assert "error" in result
    assert "../private" not in json.dumps(result)


def test_missing_corrupt_and_empty_are_distinct(blind):
    (blind / "logs.parquet").unlink()
    (blind / "traces.parquet").write_bytes(b"invalid PRIVATE_SENTINEL")
    reader = CaseReader(blind, CASE_ID)
    assert reader.dispatch("search_logs", {})["status"] == "unavailable"
    corrupt = reader.dispatch("trace_summary", {})
    assert corrupt["status"] == "unavailable"
    assert "PRIVATE_SENTINEL" not in json.dumps(corrupt)
    assert reader.dispatch("get_metric", {"name": "cart_cpu", "start": 500, "end": 600})["series"] == []


def test_private_paths_and_wrong_case_rejected(blind):
    with pytest.raises(ValueError, match="case"):
        CaseReader(blind, "re2-ob-" + "b" * 32)
    task = json.loads((blind / "task.json").read_text())
    task["files"]["metrics.parquet"] = "../inventory.private.json"
    (blind / "task.json").write_text(json.dumps(task))
    result = CaseReader(blind, CASE_ID).dispatch("list_metrics", {})
    assert result["status"] == "unavailable"
    assert "inventory" not in json.dumps(result)


def test_output_hard_cap_even_single_long_string(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq.write_table(pa.table({"timestamp": [1000], "message": ["x" * 200000],
                             "service": ["cart"]}), blind / "logs.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("search_logs", {})
    assert len(json.dumps(result, ensure_ascii=False, allow_nan=False).encode()) <= 8000


def test_unknown_service_is_not_reflected(blind):
    result = CaseReader(blind, CASE_ID).dispatch("list_metrics", {"service": "D:/private/answer"})
    assert "error" in result
    assert "D:/private" not in json.dumps(result)


def test_nested_unicode_output_is_bounded_for_default_json(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq.write_table(pa.table({"timestamp": [1000] * 50, "service": ["cart"] * 50,
                             "message": [chr(0x4e00 + i) * 300 for i in range(50)]}),
                   blind / "logs.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("search_logs", {"limit": 50})
    assert result["truncated"] is True
    assert len(json.dumps(result, allow_nan=False).encode()) <= 8000


def test_size_limit_applies_before_loading(blind, monkeypatch):
    import faultlens.rcaeval_reader as module
    monkeypatch.setattr(module, "MAX_ROWS", 1)
    result = CaseReader(blind, CASE_ID).dispatch("list_metrics", {})
    assert result["status"] == "unavailable"


def test_fixed_filename_symlink_is_not_followed(blind, monkeypatch):
    original = Path.is_symlink
    monkeypatch.setattr(Path, "is_symlink", lambda p: p.name == "metrics.parquet" or original(p))
    assert CaseReader(blind, CASE_ID).dispatch("list_metrics", {})["status"] == "unavailable"


def test_legacy_csv_and_nonfinite_metric_values(blind):
    task = json.loads((blind / "task.json").read_text())
    task["files"] = {"metrics": "metrics.csv"}
    (blind / "task.json").write_text(json.dumps(task))
    (blind / "metrics.csv").write_text("time,cart_cpu\n999,nan\n1000,2\n1001,inf\n")
    reader = CaseReader(blind, CASE_ID)
    result = reader.dispatch("get_metric", {"name": "cart_cpu"})
    assert result["series"] == [[999., 0.], [1000., 2.], [1001., 2.]]
    json.dumps(result, allow_nan=False)
    assert reader.dispatch("describe_case", {})["telemetry"]["logs"] == "unavailable"


def test_malformed_timestamps_make_nonempty_telemetry_unavailable(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"timestamp": ["not-a-time", "still-not-a-time"],
                             "service": ["cart", "cart"], "message": ["x", "y"]}),
                   blind / "logs.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("describe_case", {})
    assert result["telemetry"]["logs"] == "unavailable"
    assert CaseReader(blind, CASE_ID).dispatch("search_logs", {})["status"] == "unavailable"


def test_malformed_timestamps_make_nonempty_telemetry_unavailable_for_traces(blind):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"startTime": ["not-a-time"], "traceID": ["t"], "spanID": ["s"],
                             "parentSpanID": [""], "serviceName": ["cart"],
                             "operationName": ["get"], "duration": [1000]}),
                   blind / "traces.parquet")
    result = CaseReader(blind, CASE_ID).dispatch("describe_case", {})
    assert result["telemetry"]["traces"] == "unavailable"
    assert CaseReader(blind, CASE_ID).dispatch("trace_summary", {})["status"] == "unavailable"


def test_local_hf_blind_smoke():
    root = Path("D:/FaultLens-eval-cache/re2ob-blind-feasibility-v2")
    if not root.is_dir():
        pytest.skip("local blind feasibility export is not present")
    case_id = json.loads((root / "task.json").read_text())["case_id"]
    reader = CaseReader(root, case_id)
    overview = reader.dispatch("describe_case", {})
    assert overview["telemetry"] == {m: "available" for m in ("metrics", "logs", "traces")}
    metrics = reader.dispatch("list_metrics", {})
    service = next(iter(metrics["metrics_by_service"]))
    name = reader.dispatch("list_metrics", {"service": service})["metrics"][0]
    requests = [("describe_case", {}), ("list_metrics", {}), ("get_metric", {"name": name}),
                ("search_logs", {"limit": 2}), ("trace_summary", {"top_k": 2}), ("call_graph", {})]
    for tool, args in requests:
        result = reader.dispatch(tool, args)
        assert "error" not in result, (tool, result)
        text = json.dumps(result, ensure_ascii=False, allow_nan=False)
        assert len(text.encode()) <= 8000
        assert str(root) not in text and "inventory.private" not in text and "re2ob_" not in text
