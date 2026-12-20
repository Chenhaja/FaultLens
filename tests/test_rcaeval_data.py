"""Archive-to-split and single-case export contracts; synthetic telemetry only."""
import hashlib
import json
import zipfile
from pathlib import Path

import pytest

from faultlens.rcaeval_data import freeze_archive
from faultlens.rcaeval_preflight import (
    load_protected_content, preflight_three_system_protocol, verify_ob_case_content,
)


def test_observation_window_reports_unsupported_schema_safely(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import read_observation_window

    pq.write_table(pa.table({"time": [10, 20]}), tmp_path / "metrics.parquet")
    with pytest.raises(ValueError, match="^unsupported observation schema$"):
        read_observation_window(tmp_path, {"metrics": "metrics.parquet"}, schema="unknown")


def test_observation_window_reports_unsafe_path_without_reading_outside(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import read_observation_window

    outside = tmp_path / "outside.parquet"
    pq.write_table(pa.table({"time": [10, 20]}), outside)
    with pytest.raises(ValueError, match="^unsafe observation path$"):
        read_observation_window(tmp_path, {"metrics": "../outside.parquet"},
                                schema="rcaeval-parquet-s-ms-us-v1")


def test_observation_window_rejects_symlinked_observation_file(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import read_observation_window

    actual = tmp_path / "actual.parquet"
    pq.write_table(pa.table({"time": [10, 20]}), actual)
    link = tmp_path / "metrics.parquet"
    try:
        link.symlink_to(actual)
    except OSError:
        pytest.skip("symlink creation unavailable")
    with pytest.raises(ValueError, match="^unsafe observation path$"):
        read_observation_window(tmp_path, {"metrics": link.name},
                                schema="rcaeval-parquet-s-ms-us-v1")


def test_observation_window_distinguishes_reader_resource_limit(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import faultlens.rcaeval_reader as reader
    from faultlens.rcaeval_preflight import read_observation_window

    pq.write_table(pa.table({"time": [10, 20]}), tmp_path / "metrics.parquet")
    monkeypatch.setattr(reader, "MAX_ROWS", 1)
    with pytest.raises(ValueError, match="^observation resource limit exceeded$"):
        read_observation_window(tmp_path, {"metrics": "metrics.parquet"},
                                schema="rcaeval-parquet-s-ms-us-v1")


def test_observation_window_reports_malformed_columns_without_path_details(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import read_observation_window

    pq.write_table(pa.table({"wrong": [10, 20]}), tmp_path / "metrics.parquet")
    with pytest.raises(ValueError, match="^invalid observation timestamps or parquet data$"):
        read_observation_window(tmp_path, {"metrics": "metrics.parquet"},
                                schema="rcaeval-parquet-s-ms-us-v1")


def test_observation_window_preserves_subsecond_span_completion(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import read_observation_window

    pq.write_table(pa.table({"time": [10, 20]}), tmp_path / "metrics.parquet")
    pq.write_table(pa.table({"timestamp": [9001, 21002]}), tmp_path / "logs.parquet")
    pq.write_table(pa.table({"startTime": [8_000_001, 19_000_002],
                             "duration": [1000, 6_000_003]}), tmp_path / "traces.parquet")
    result = read_observation_window(tmp_path, {
        "metrics": "metrics.parquet", "logs": "logs.parquet", "traces": "traces.parquet",
    }, schema="rcaeval-parquet-s-ms-us-v1")
    assert result == {"start_us": 8_000_001, "end_us": 25_000_005}


def make_archive(path: Path, *, reverse: bool = False) -> str:
    entries = []
    for service in range(5):
        for fault in range(6):
            for repeat in range(3):
                root = f"RE2-OB/svc{service}_f{fault}/{repeat}"
                for name, data in {
                    "simple_metrics.csv": "time,svc0_cpu,svc1_latency-90,svc1_latency-50\n999,1,2,3\n1000,2,3,4\n",
                    "inject_time.txt": "1000\n",
                    "logs.csv": "timestamp,service,message\n1000,svc0,timeout\n",
                    "answers.json": '{"secret":"DO_NOT_EXPORT"}',
                    "metrics_postprocess.log": "DO_NOT_EXPORT",
                }.items():
                    entries.append((f"{root}/{name}", data))
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in reversed(entries) if reverse else entries:
            archive.writestr(name, data)
    return hashlib.md5(path.read_bytes()).hexdigest()


def test_archive_freezes_exact_group_disjoint_reproducible_split(tmp_path):
    archive = tmp_path / "input.zip"
    digest = make_archive(archive)
    id_key = b"synthetic test key with at least 256 bits........................................"
    result = freeze_archive(archive, tmp_path / "evaluator", expected_md5=digest, id_key=id_key)
    split = json.loads(result.split_path.read_text())
    assert [len(split["splits"][key]) for key in ("development", "validation", "test")] == [18, 9, 63]
    assert len(set(sum(split["splits"].values(), []))) == 90
    assert all(len(case) == len("re2-ob-") + 32 for case in sum(split["splits"].values(), []))
    assert all(case.startswith("re2-ob-") for case in sum(split["splits"].values(), []))
    assert len(split["smoke"]) == 6
    assert split["feasibility_case"] == split["smoke"][0]
    assert set(split["smoke"]) <= set(split["splits"]["development"])
    private = json.loads(result.inventory_path.read_text())
    private_by_id = {case["case_id"]: case for case in private["cases"]}
    assert len({private_by_id[case_id]["fault"] for case_id in split["smoke"]}) == 6
    assert split["split_kind"] == "project-defined in-distribution"
    assert split["test_policy"] == "frozen; no tuning; corrections require a new split version"
    private = json.loads(result.inventory_path.read_text())
    membership = {case: part for part, cases in split["splits"].items() for case in cases}
    groups = {}
    for case in private["cases"]:
        groups.setdefault((case["service"], case["fault"]), set()).add(membership[case["case_id"]])
    assert all(len(parts) == 1 for parts in groups.values())
    second = freeze_archive(archive, tmp_path / "second", expected_md5=digest, id_key=id_key)
    assert second.split_path.read_bytes() == result.split_path.read_bytes()
    assert "svc0_f0" not in result.split_path.read_text()
    with pytest.raises(FileExistsError):
        freeze_archive(archive, tmp_path / "evaluator", expected_md5=digest, id_key=id_key)


def test_single_case_blind_export_contains_only_telemetry_and_anonymous_task(tmp_path):
    from faultlens.rcaeval_data import export_case

    archive = tmp_path / "input.zip"
    digest = make_archive(archive)
    frozen = freeze_archive(archive, tmp_path / "evaluator", expected_md5=digest)
    split = json.loads(frozen.split_path.read_text())
    case_id = split["feasibility_case"]
    exported = export_case(archive, frozen.split_path.parent, case_id, tmp_path / "blind")
    assert exported == tmp_path / "blind"
    assert sorted(p.name for p in exported.iterdir()) == ["logs.csv", "metrics.csv", "task.json"]
    task = json.loads((exported / "task.json").read_text())
    assert task["case_id"] == case_id
    assert task["inject_time"] == 1000
    assert task["standard_window"] == {"start": 400, "end": 1600}
    assert task["candidate_indicators"] == ["svc0_cpu", "svc1_latency"]
    assert task["candidate_services"] == ["svc0", "svc1"]
    assert task["files"] == {"metrics": "metrics.csv", "logs": "logs.csv"}
    assert (exported / "metrics.csv").read_text().startswith("time,svc0_cpu")
    for path in exported.iterdir():
        assert not path.is_symlink()
        text = path.read_text()
        assert "DO_NOT_EXPORT" not in text
        assert "_f0" not in text and "_f1" not in text and "_f2" not in text
        assert "splits" not in text and "source" not in text and "fault" not in text
    with pytest.raises(FileExistsError):
        export_case(archive, frozen.split_path.parent, case_id, exported)
    with pytest.raises(ValueError, match="test is frozen"):
        export_case(archive, frozen.split_path.parent, split["splits"]["test"][0], tmp_path / "test-blind")
    with pytest.raises(ValueError, match="separate"):
        export_case(archive, frozen.split_path.parent, case_id, tmp_path / "evaluator" / "blind")


def test_huggingface_directory_freezes_verified_files_and_blind_exports(tmp_path):
    from faultlens.rcaeval_data import export_hf_case, freeze_hf_directory

    dataset = tmp_path / "dataset"
    dataset.mkdir()
    files = {}
    for service in range(5):
        for fault in ("cpu", "mem", "disk", "delay", "loss", "socket"):
            for repetition in range(1, 4):
                root = f"re2ob_svc{service}_{fault}_{repetition}"
                contents = {
                    "metrics.parquet": b"synthetic metrics; not a parquet fixture",
                    "logs.parquet": b"synthetic logs",
                    "traces.parquet": b"synthetic traces",
                    "inject_time.txt": b"1000\n",
                }
                for name, data in contents.items():
                    relative = f"{root}/{name}"
                    path = dataset / relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
                    if name.endswith(".parquet"):
                        files[relative] = {"size": len(data), "lfs_sha256": hashlib.sha256(data).hexdigest()}
                    else:
                        digest = hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()
                        files[relative] = {"size": len(data), "blob_id": digest}
    revision = "8b6c06a7a15bcecdbf70b611a13b789c5925dc17"
    manifest = tmp_path / f"{revision}.json"
    manifest.write_text(json.dumps({"files": files}))
    key = b"synthetic directory test key with 256-bit entropy................."
    result = freeze_hf_directory(dataset, manifest, tmp_path / "private", id_key=key)

    split_text = result.split_path.read_text()
    split = json.loads(split_text)
    ids = sum(split["splits"].values(), [])
    assert [len(split["splits"][name]) for name in ("development", "validation", "test")] == [18, 9, 63]
    assert len(ids) == len(set(ids)) == 90
    assert all(case_id.startswith("re2-ob-") and len(case_id) == 39 for case_id in ids)
    assert "re2ob_" not in split_text and "svc" not in split_text and "cpu" not in split_text
    private = json.loads(result.inventory_path.read_text())
    assert len(private["cases"]) == 90
    assert private["case_id_key"] == key.hex()
    assert all(len(case["files"]) == 4 for case in private["cases"])
    assert split["provenance"]["source_revision"] == revision
    assert split["provenance"]["source_case_file_count"] == 360
    assert split["provenance"]["license_declarations"] == {
        "huggingface_dataset_card": "MIT", "zenodo_record": "CC-BY-4.0"}
    exported = export_hf_case(dataset, result.split_path.parent, split["feasibility_case"], tmp_path / "blind")
    assert sorted(path.name for path in exported.iterdir()) == [
        "logs.parquet", "metrics.parquet", "task.json", "traces.parquet"]
    task_text = (exported / "task.json").read_text()
    task = json.loads(task_text)
    assert task["inject_time"] == 1000
    assert task["standard_window"] == {"start": 400, "end": 1600}
    assert "candidate_services" not in task and "candidate_indicators" not in task
    assert "re2ob_" not in task_text and "cpu" not in task_text


def test_three_system_preflight_metadata_flags_cannot_prove_execution_readiness():
    cases = [
        {"case_id": f"re2-{system}-{index:032x}", "source_key": f"{system}/case-{index}",
         "system": system, "observation_start": index * 100,
         "observation_end": index * 100 + 50, "integrity_verified": True,
         "topology_available": True, "within_reader_limits": True}
        for system in ("ob", "ss", "tt") for index in range(3)
    ]
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert report["execution_ready"] is False
    assert report["evidence_status"] == "provisional_metadata_only"
    assert report["execution_blockers"] == [
        "local input has not been independently verified",
        "protocol readiness has not been independently verified",
    ]


def test_three_system_preflight_selects_oldest_history_and_two_later_cases():
    cases = [
        {"case_id": f"re2-{system}-{index:032x}", "source_key": f"{system}/case-{index}",
         "system": system, "observation_start": index * 100,
         "observation_end": index * 100 + 50, "integrity_verified": True,
         "topology_available": system != "ss", "within_reader_limits": True}
        for system in ("ob", "ss", "tt") for index in range(3)
    ]

    report = preflight_three_system_protocol(cases, protected_source_keys={"ob/stale-id"})

    assert report["execution_ready"] is False
    assert report["assignments"] == {
        "ob": {"history": f"re2-ob-{0:032x}", "evaluation": [f"re2-ob-{1:032x}", f"re2-ob-{2:032x}"]},
        "ss": {"history": f"re2-ss-{0:032x}", "evaluation": [f"re2-ss-{1:032x}", f"re2-ss-{2:032x}"]},
        "tt": {"history": f"re2-tt-{0:032x}", "evaluation": [f"re2-tt-{1:032x}", f"re2-tt-{2:032x}"]},
    }
    assert report["topology_unavailable_systems"] == ["ss"]


def test_three_system_preflight_excludes_protected_cases_and_blocks_overlapping_observations():
    cases = [
        {"case_id": f"re2-{system}-{index:032x}", "source_key": f"{system}/case-{index}",
         "system": system, "observation_start": index * 100,
         "observation_end": index * 100 + 150, "integrity_verified": True,
         "topology_available": system != "ss", "within_reader_limits": True}
        for system in ("ob", "ss", "tt") for index in range(3)
    ]

    report = preflight_three_system_protocol(cases, protected_source_keys={"ob/case-1"})
    assert "ob" not in report["assignments"]
    assert report["blocked_systems"]["ob"] == ["fewer than three candidate cases"]
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert report["blocked_systems"] == {
        system: ["history/evaluation observation windows overlap"]
        for system in ("ob", "ss", "tt")
    }


def test_three_system_preflight_rejects_equal_history_boundary():
    cases = [
        {"case_id": f"re2-ob-{index:032x}", "source_key": f"ob/case-{index}",
         "system": "ob", "observation_start": index * 100,
         "observation_end": index * 100 + 100, "integrity_verified": True,
         "topology_available": True, "within_reader_limits": True}
        for index in range(3)
    ]
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert report["blocked_systems"]["ob"] == ["history/evaluation observation windows overlap"]


def test_three_system_preflight_allows_overlapping_evaluation_windows():
    cases = [
        {"case_id": f"re2-ob-{index:032x}", "source_key": f"ob/case-{index}",
         "system": "ob", "observation_start": index * 100,
         "observation_end": 50 if index == 0 else index * 100 + 150,
         "integrity_verified": True, "topology_available": True,
         "within_reader_limits": True}
        for index in range(3)
    ]
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert "ob" not in report["blocked_systems"]


def test_three_system_preflight_tie_breaks_without_source_labels():
    cases = [
        {"case_id": f"re2-ob-{index:032x}", "source_key": f"fault-label-{2 - index}",
         "system": "ob", "observation_start": 100, "observation_end": 200,
         "integrity_verified": True, "topology_available": True,
         "within_reader_limits": True}
        for index in range(3)
    ]
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert report["assignments"]["ob"] == {
        "history": "re2-ob-" + "0" * 32,
        "evaluation": ["re2-ob-" + "0" * 31 + "1", "re2-ob-" + "0" * 31 + "2"],
    }


def test_three_system_preflight_blocks_unverified_or_oversized_cases():
    cases = [
        {"case_id": f"re2-{system}-{index:032x}", "source_key": f"{system}/case-{index}",
         "system": system, "observation_start": index * 100,
         "observation_end": index * 100 + 50, "integrity_verified": True,
         "topology_available": system != "ss", "within_reader_limits": True}
        for system in ("ob", "ss", "tt") for index in range(3)
    ]
    cases[0]["within_reader_limits"] = False
    report = preflight_three_system_protocol(cases, protected_source_keys=set())
    assert report["blocked_systems"] == {"ob": ["selected candidate is outside reader limits"]}
    assert report["execution_ready"] is False


def test_huggingface_directory_rejects_changed_cached_file(tmp_path):
    from faultlens.rcaeval_data import freeze_hf_directory

    dataset = tmp_path / "dataset"
    dataset.mkdir()
    files = {}
    for service in range(5):
        for fault in ("cpu", "mem", "disk", "delay", "loss", "socket"):
            for repetition in range(1, 4):
                root = f"re2ob_svc{service}_{fault}_{repetition}"
                for name, data in {
                    "metrics.parquet": b"m", "logs.parquet": b"l",
                    "traces.parquet": b"t", "inject_time.txt": b"1000\\n",
                }.items():
                    path = dataset / root / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
                    if name.endswith(".parquet"):
                        files[f"{root}/{name}"] = {"size": 1, "lfs_sha256": hashlib.sha256(data).hexdigest()}
                    else:
                        files[f"{root}/{name}"] = {
                            "size": len(data),
                            "blob_id": hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest(),
                        }
    manifest = tmp_path / "8b6c06a7a15bcecdbf70b611a13b789c5925dc17.json"
    manifest.write_text(json.dumps({"files": files}))
    (dataset / "re2ob_svc0_cpu_1" / "metrics.parquet").write_bytes(b"x")
    with pytest.raises(ValueError, match="size mismatch|does not match"):
        freeze_hf_directory(dataset, manifest, tmp_path / "private")


@pytest.mark.parametrize("change", ["none", "development", "changed_bytes", "changed_size", "escaped_path"])
def test_verified_ob_content_detects_renamed_holdout_without_writes(tmp_path, protected_freeze, change):
    split_path, inventory_path = write_protected_freeze(protected_freeze)
    root = tmp_path / "renamed-source"
    root.mkdir()
    files, metadata = {}, {}
    for modality, data in (("metrics", b"metrics"), ("logs", b"logs"), ("traces", b"traces")):
        relative = f"{modality}.parquet"
        (root / relative).write_bytes(data)
        files[relative] = relative
        metadata[relative] = {"size": len(data), "lfs_sha256": hashlib.sha256(data).hexdigest()}
    inventory = json.loads(inventory_path.read_text())
    case = inventory["cases"][0 if change == "development" else 1]
    case["file_sha256"][case["files"]["metrics.parquet"]] = metadata["metrics.parquet"]["lfs_sha256"]
    inventory_path.write_text(json.dumps(inventory))
    if change == "changed_bytes":
        (root / "traces.parquet").write_bytes(b"TRACES")
    if change == "changed_size":
        (root / "traces.parquet").write_bytes(b"short")
    if change == "escaped_path":
        files["traces.parquet"] = "../traces.parquet"
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    if change not in {"none", "development"}:
        with pytest.raises(ValueError, match="^invalid local observation content or pin$"):
            verify_ob_case_content(root, files=files, pinned_files=metadata,
                                   protected_split=split_path, protected_inventory=inventory_path)
    else:
        report = verify_ob_case_content(root, files=files, pinned_files=metadata,
                                       protected_split=split_path, protected_inventory=inventory_path)
        assert report == {"integrity": "verified_against_local_pin", "holdout_overlap": change != "development"}
        assert str(root) not in json.dumps(report)
    assert before == {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}


@pytest.fixture
def protected_freeze(tmp_path):
    ids = [f"re2-ob-{index:032x}" for index in range(3)]
    split = {"splits": dict(zip(("development", "validation", "test"), [[i] for i in ids]))}
    cases = []
    for index, case_id in enumerate(ids):
        files = {f"{m}.parquet": f"RAW_PATH_SENTINEL/{index}/{m}.parquet"
                 for m in ("metrics", "logs", "traces")}
        hashes = {relative: hashlib.sha256(relative.encode()).hexdigest()
                  for relative in files.values()}
        hashes[files["logs.parquet"]] = hashlib.sha1(str(index).encode()).hexdigest()
        files["inject_time.txt"] = "RAW_PATH_SENTINEL/shared/inject_time.txt"
        hashes[files["inject_time.txt"]] = "a" * 40
        cases.append({"case_id": case_id, "files": files, "file_sha256": hashes})
    return tmp_path / "split.json", tmp_path / "inventory.json", split, {"cases": cases}


def write_protected_freeze(fixture):
    split_path, inventory_path, split, inventory = fixture
    split_path.write_text(json.dumps(split))
    inventory["split_sha256"] = hashlib.sha256(split_path.read_bytes()).hexdigest()
    inventory_path.write_text(json.dumps(inventory))
    return split_path, inventory_path


def test_inspect_ob_case_derives_window_only_after_local_pin_verification(tmp_path, protected_freeze):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from faultlens.rcaeval_preflight import inspect_ob_case

    split_path, inventory_path = write_protected_freeze(protected_freeze)
    case_dir = tmp_path / "source"
    (case_dir / "renamed").mkdir(parents=True)
    contents = {
        "metrics.parquet": pa.table({"time": [10, 20]}),
        "logs.parquet": pa.table({"timestamp": [9001, 21002]}),
        "traces.parquet": pa.table({"startTime": [8_000_001], "duration": [6_000_003]}),
    }
    pinned_files = {}
    files = {}
    for name, table in contents.items():
        relative = f"renamed/{name}"
        path = case_dir / relative
        pq.write_table(table, path)
        files[name] = relative
        pinned_files[relative] = {
            "size": path.stat().st_size,
            "lfs_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
    result = inspect_ob_case(case_dir, files=files, pinned_files=pinned_files,
                             protected_split=split_path, protected_inventory=inventory_path,
                             schema="rcaeval-parquet-s-ms-us-v1")
    assert result == {
        "integrity": "verified_against_local_pin", "holdout_overlap": False,
        "observation_start_us": 8_000_001, "observation_end_us": 21_002_000,
    }


def test_load_protected_content_only_protects_validation_and_test(protected_freeze):
    protected = load_protected_content(*write_protected_freeze(protected_freeze))
    assert isinstance(protected, frozenset)
    assert len(protected) == 6
    for index, case in enumerate(protected_freeze[3]["cases"]):
        for modality in ("metrics", "logs", "traces"):
            digest = case["file_sha256"][case["files"][f"{modality}.parquet"]]
            renamed_candidate = {"case_id": "changed", "directory": "changed", "digest": digest}
            assert ((modality, renamed_candidate["digest"]) in protected) == (index > 0)
    assert all(digest != "a" * 40 for _, digest in protected)
    assert "RAW_PATH_SENTINEL" not in repr(protected)


@pytest.mark.parametrize("fault", [
    "split_hash", "overlap", "duplicate_member", "duplicate_case", "missing_case",
    "extra_case", "missing_files", "missing_modality", "missing_digest", "bad_digest",
    "bad_relative", "bad_shape", "malformed", "missing_json", "oversized", "symlink",
])
def test_load_protected_content_fails_closed(protected_freeze, fault):
    split_path, inventory_path, split, inventory = protected_freeze
    case = inventory["cases"][1]
    if fault == "overlap": split["splits"]["test"] += split["splits"]["validation"]
    if fault == "duplicate_member": split["splits"]["validation"] *= 2
    if fault == "duplicate_case": inventory["cases"].append(case)
    if fault == "missing_case": inventory["cases"].pop()
    if fault == "extra_case": inventory["cases"].append({"case_id": "RAW_PATH_SENTINEL"})
    if fault == "missing_files": del case["files"]
    if fault == "missing_modality": del case["files"]["logs.parquet"]
    if fault == "missing_digest": del case["file_sha256"]
    if fault == "bad_digest": case["file_sha256"][case["files"]["logs.parquet"]] = "RAW_PATH_SENTINEL"
    if fault == "bad_relative": case["files"]["logs.parquet"] = "../RAW_PATH_SENTINEL/logs.parquet"
    if fault == "bad_shape": split["splits"]["validation"] = "RAW_PATH_SENTINEL"
    write_protected_freeze(protected_freeze)
    if fault == "split_hash": split_path.write_bytes(split_path.read_bytes() + b" ")
    if fault == "malformed": inventory_path.write_text('{"RAW_PATH_SENTINEL":')
    if fault == "missing_json": inventory_path.unlink()
    if fault == "oversized": inventory_path.write_bytes(b" " * (8 * 1024 * 1024 + 1))
    if fault == "symlink":
        link = inventory_path.with_name("link.json")
        try:
            link.symlink_to(inventory_path)
        except OSError:
            pytest.skip("symlink creation unavailable")
        inventory_path = link
    with pytest.raises(ValueError) as error:
        load_protected_content(split_path, inventory_path)
    assert str(error.value) == "invalid protected split/inventory metadata"
    assert error.value.__suppress_context__
