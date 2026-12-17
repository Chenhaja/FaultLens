"""Evaluator-only RE2-OB preparation. Never mount the archive or freeze directory for an Agent.

Only the directory returned by export_case is an Agent input; mount that directory
read-only, without its parent. chmod is defense-in-depth, not a sandbox on Windows.
"""
from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import secrets
import shutil
import stat
import zipfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

RECORD_URL = "https://zenodo.org/records/14590730"
DOWNLOAD_URL = RECORD_URL + "/files/RE2-OB.zip?download=1"
OFFICIAL_MD5 = "b9e23f8842c404b396ffd2becff15de4"
REFERENCE_REVISION = "3c3e25f3f50a511beb777117b63ead4acb8fdf5a"
SPLIT_VERSION = "faultlens-re2-ob-v2"
EXTRAS = {
    "metrics.csv": "metrics_raw.csv", "logs.csv": "logs.csv",
    "logts.csv": "logts.csv", "traces.csv": "traces.csv",
    "tracets_err.csv": "tracets_err.csv", "tracets_lat.csv": "tracets_lat.csv",
    "cluster_info.json": "log_templates.json",
}


def _json(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


def _digest(path: Path, algorithm: str) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm).hexdigest()


@dataclass(frozen=True)
class FrozenDataset:
    split_path: Path
    inventory_path: Path


def _inventory(archive: zipfile.ZipFile, id_key: bytes) -> list[dict[str, Any]]:
    names = archive.namelist()
    if len(names) != len(set(names)):
        raise ValueError("duplicate archive members")
    for entry in archive.infolist():
        path = PurePosixPath(entry.filename)
        if (path.is_absolute() or ".." in path.parts or "\\" in entry.filename
                or ":" in entry.filename or stat.S_ISLNK(entry.external_attr >> 16)):
            raise ValueError("unsafe archive member")
    metrics = [n for n in names if PurePosixPath(n).name == "simple_metrics.csv"]
    if len(metrics) != 90:
        raise ValueError("RE2-OB requires exactly 90 cases")
    cases = []
    # Same answer-independent hash ordering as the pinned official exporter.
    metrics.sort(key=lambda n: hashlib.sha256(
        ("re2-ob:" + "/".join(PurePosixPath(n).parts[-3:-1])).encode()).hexdigest())
    for metric in metrics:
        root = str(PurePosixPath(metric).parent)
        parts = PurePosixPath(root).parts
        label = parts[-2].split("_")
        if len(label) != 2:
            raise ValueError("unsupported case layout")
        files = {"metrics.csv": metric}
        for source, target in EXTRAS.items():
            member = root + "/" + source
            if member in names:
                files[target] = member
        try:
            inject_time = int(archive.read(root + "/inject_time.txt").splitlines()[0])
            with archive.open(metric) as stream:
                header = next(csv.reader(io.TextIOWrapper(stream, encoding="utf-8-sig")))
        except (KeyError, ValueError, IndexError, StopIteration, UnicodeError):
            raise ValueError("invalid required case inputs") from None
        if "time" not in header or len(header) < 2:
            raise ValueError("invalid metric header")
        indicators = list(dict.fromkeys(
            c.removesuffix("-90") if c.endswith("_latency-90") else c
            for c in header if c not in ("time", "time.1") and not c.endswith("_latency-50")))
        modalities = ["metrics"]
        if "logs.csv" in files or "logts.csv" in files:
            modalities.append("logs")
        if any(n in files for n in ("traces.csv", "tracets_err.csv", "tracets_lat.csv")):
            modalities.append("traces")
        stable_key = "/".join(PurePosixPath(root).parts[-2:])
        case_id = "re2-ob-" + hmac.new(
            id_key, ("FaultLens RE2-OB case ID v1\\0" + stable_key).encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()[:32]
        cases.append({"case_id": case_id, "source": root,
                      "service": label[0], "fault": label[1], "files": files,
                      "inject_time": inject_time, "candidate_indicators": indicators,
                      "modalities": modalities})
    return cases


def _select_smoke(cases: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Choose six deterministic development cases with broad fault coverage."""
    unique_faults = {str(case.get("fault", "")) for case in cases if case.get("fault")}
    if len(unique_faults) < 6:
        raise ValueError("development split does not cover six fault categories")
    selected: list[dict[str, Any]] = []
    faults: set[str] = set()
    for case in cases:
        fault = str(case.get("fault", ""))
        if fault and fault not in faults:
            selected.append(case)
            faults.add(fault)
            if len(selected) == 6:
                return selected
    raise ValueError("development split must contain six smoke cases")


def _split(cases: list[dict[str, Any]]) -> dict[str, list[str]]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for case in cases:
        groups.setdefault((case["service"], case["fault"]), []).append(case)
    # Capacity DP keeps groups intact. The deterministic cost balances marginal
    # service/fault/modality counts, best effort rather than an official split.
    totals: Counter[str] = Counter()
    features = []
    for group in groups.values():
        count: Counter[str] = Counter()
        for case in group:
            count.update(["service:" + case["service"], "fault:" + case["fault"],
                          "modalities:" + ",".join(case["modalities"])])
        features.append((group, count))
        totals.update(count)
    states: dict[tuple[int, int], tuple[float, list[int], list[Counter[str]]]] = {
        (0, 0): (0.0, [], [Counter(), Counter(), Counter()])}
    processed = 0
    for group, count in features:
        next_states: dict[tuple[int, int], tuple[float, list[int], list[Counter[str]]]] = {}
        for (dev, val), (score, choices, hist) in states.items():
            sizes = [dev, val, processed - dev - val]
            for part, capacity in enumerate((18, 9, 63)):
                if sizes[part] + len(group) > capacity:
                    continue
                key = (dev + (len(group) if part == 0 else 0),
                       val + (len(group) if part == 1 else 0))
                delta = sum(((hist[part][k] + v) ** 2 - hist[part][k] ** 2)
                            / (totals[k] * capacity / 90) for k, v in count.items())
                candidate_score = score + delta
                if key not in next_states or candidate_score < next_states[key][0]:
                    updated = [h.copy() for h in hist]
                    updated[part].update(count)
                    next_states[key] = (candidate_score, choices + [part], updated)
        states = next_states
        processed += len(group)
    if (18, 9) not in states:
        raise ValueError("exact grouped split impossible; requires reviewed new split policy")
    result: dict[str, list[str]] = {"development": [], "validation": [], "test": []}
    names = list(result)
    for (group, _), part in zip(features, states[(18, 9)][1], strict=True):
        result[names[part]].extend(c["case_id"] for c in group)
    return {key: sorted(value) for key, value in result.items()}


def freeze_archive(archive_path: Path, evaluator_dir: Path, *,
                   expected_md5: str = OFFICIAL_MD5, id_key: bytes | None = None) -> FrozenDataset:
    """Verify archive then exclusively create evaluator-private inventory and freeze.

    expected_md5 overrides are for synthetic contract tests only. Such freezes are
    explicitly marked non-official and must not be reported as benchmark acceptance.
    """
    archive_path, evaluator_dir = Path(archive_path), Path(evaluator_dir)
    if evaluator_dir.exists():
        raise FileExistsError("freeze already exists; corrections require a new version")
    id_key = id_key or secrets.token_bytes(32)
    if len(id_key) < 32:
        raise ValueError("case ID key must contain at least 256 bits")
    if _digest(archive_path, "md5") != expected_md5:
        raise ValueError("archive checksum mismatch")
    with zipfile.ZipFile(archive_path) as archive:
        cases = _inventory(archive, id_key)
    splits = _split(cases)
    development = [case for case in cases if case["case_id"] in set(splits["development"])]
    smoke = [case["case_id"] for case in _select_smoke(development)]
    split = {"schema_version": 1, "split_version": SPLIT_VERSION,
             "split_kind": "project-defined in-distribution",
             "test_policy": "frozen; no tuning; corrections require a new split version",
             "stratification": "group-disjoint service x fault; best-effort marginal service/fault/modality balance",
             "splits": splits, "smoke": smoke,
             "feasibility_case": smoke[0]}
    provenance = {"record_url": RECORD_URL, "record_version": None, "filename": "RE2-OB.zip",
                  "license_declarations": {"zenodo_record": "CC-BY-4.0", "huggingface_dataset_card": "MIT"},
                  "license_note": "Source records make different declarations; this freeze is evaluator-only and does not redistribute the dataset.",
                  "license_url": "https://creativecommons.org/licenses/by/4.0/",
                  "attribution": "RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems; creators and citation at record_url",
                  "reference_revision": REFERENCE_REVISION, "archive_md5": expected_md5,
                  "archive_sha256": _digest(archive_path, "sha256"),
                  "official_archive": expected_md5 == OFFICIAL_MD5}
    split["provenance"] = provenance
    split_bytes = _json(split)
    inventory = {"cases": cases, "provenance": provenance,
                 "case_id_key": id_key.hex(),
                 "split_sha256": hashlib.sha256(split_bytes).hexdigest()}
    evaluator_dir.mkdir(parents=True, exist_ok=False)
    split_path, inventory_path = evaluator_dir / "split.json", evaluator_dir / "inventory.private.json"
    split_path.write_bytes(split_bytes)
    inventory_path.write_bytes(_json(inventory))
    return FrozenDataset(split_path, inventory_path)


def export_case(archive_path: Path, evaluator_dir: Path, case_id: str,
                destination: Path, *, release_test: bool = False) -> Path:
    """Export exactly one case, never labels or split metadata.

    release_test is evaluator-only, explicit final-measurement authorization;
    leave false throughout feasibility, smoke and tuning. Mount only the returned
    directory read-only; no shell/file tools or access to the containing directory.
    """
    archive_path, evaluator_dir = Path(archive_path).resolve(), Path(evaluator_dir).resolve()
    destination = Path(destination).resolve()
    if destination == evaluator_dir or evaluator_dir in destination.parents or destination in evaluator_dir.parents:
        raise ValueError("blind and evaluator directories must be separate")
    if destination == archive_path or destination in archive_path.parents:
        raise ValueError("blind and archive locations must be separate")
    if destination.exists():
        raise FileExistsError("blind destination already exists")
    split_bytes = (evaluator_dir / "split.json").read_bytes()
    private = json.loads((evaluator_dir / "inventory.private.json").read_bytes())
    if hashlib.sha256(split_bytes).hexdigest() != private["split_sha256"]:
        raise ValueError("frozen split integrity mismatch")
    split = json.loads(split_bytes)
    if _digest(archive_path, "sha256") != private["provenance"]["archive_sha256"]:
        raise ValueError("archive integrity mismatch")
    if case_id in split["splits"]["test"] and not release_test:
        raise ValueError("test is frozen; explicit final-measurement release required")
    case = next((c for c in private["cases"] if c["case_id"] == case_id), None)
    if case is None:
        raise ValueError("unknown anonymous case ID")
    with zipfile.ZipFile(archive_path) as archive:
        # Re-derive all exported fields from the verified archive, not editable
        # evaluator metadata. This prevents adding arbitrary files via inventory.
        verified = next(c for c in _inventory(archive, bytes.fromhex(private["case_id_key"])) if c["case_id"] == case_id)
        if case != verified:
            raise ValueError("evaluator inventory integrity mismatch")
        task = {"schema_version": 1, "case_id": case_id, "dataset": "re2-ob",
                "system": "Online Boutique", "inject_time": case["inject_time"],
                "standard_window": {"start": case["inject_time"] - 600,
                                    "end": case["inject_time"] + 600},
                "candidate_services": sorted({c.split("_", 1)[0] for c in case["candidate_indicators"]}),
                "candidate_indicators": case["candidate_indicators"],
                "files": {n.removesuffix(".csv").removesuffix(".json"): n for n in case["files"]}}
        destination.mkdir(parents=True, exist_ok=False)
        for name, member in case["files"].items():
            target = destination / name
            with archive.open(member) as source, target.open("xb") as output:
                shutil.copyfileobj(source, output)
            target.chmod(0o444)
        task_path = destination / "task.json"
        task_path.write_bytes(_json(task))
        task_path.chmod(0o444)
    return destination


def _git_blob_digest(path: Path, algorithm: str, size: int) -> str:
    digest = hashlib.new(algorithm)
    if algorithm == "sha1":
        digest.update(f"blob {size}\0".encode())
    with path.open("rb") as stream:
        while chunk := stream.read(4 * 1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def freeze_hf_directory(dataset_dir: Path, tree_manifest: Path, evaluator_dir: Path,
                        *, id_key: bytes | None = None) -> FrozenDataset:
    """Freeze the local Hugging Face Parquet snapshot into an evaluator-only inventory."""
    dataset_dir, tree_manifest, evaluator_dir = Path(dataset_dir), Path(tree_manifest), Path(evaluator_dir)
    if evaluator_dir.exists():
        raise FileExistsError("freeze already exists; corrections require a new version")
    revision = tree_manifest.stem
    if len(revision) != 40 or any(character not in "0123456789abcdef" for character in revision):
        raise ValueError("Hugging Face tree filename must be a pinned commit SHA")
    id_key = id_key or secrets.token_bytes(32)
    if len(id_key) < 32:
        raise ValueError("case ID key must contain at least 256 bits")

    tree = json.loads(tree_manifest.read_bytes())
    tree_files = tree.get("files")
    if not isinstance(tree_files, dict):
        raise ValueError("invalid Hugging Face tree metadata")
    case_roots = sorted({PurePosixPath(name).parts[0] for name in tree_files
                         if PurePosixPath(name).parts and PurePosixPath(name).parts[0].startswith("re2ob_")})
    if len(case_roots) != 90:
        raise ValueError("RE2-OB snapshot requires exactly 90 case folders")

    cases: list[dict[str, Any]] = []
    tree_digest = hashlib.sha256()
    total_bytes = 0
    faults = {"cpu", "mem", "disk", "delay", "loss", "socket"}
    for root in case_roots:
        parts = root.removeprefix("re2ob_").rsplit("_", 2)
        if len(parts) != 3 or parts[1] not in faults or not parts[2].isdigit():
            raise ValueError("unsupported RE2-OB case layout")
        service, fault, repetition = parts
        if not service or int(repetition) not in {1, 2, 3}:
            raise ValueError("invalid RE2-OB case group")
        names = {name for name in tree_files if PurePosixPath(name).parts[0] == root}
        required = {f"{root}/{name}" for name in ("metrics.parquet", "logs.parquet", "traces.parquet", "inject_time.txt")}
        if not required.issubset(names):
            raise ValueError("RE2-OB case lacks a required modality")
        inputs: dict[str, str] = {}
        hashes: dict[str, str] = {}
        for name in sorted(required):
            metadata = tree_files[name]
            path = dataset_dir / PurePosixPath(name)
            if not path.is_file() or path.stat().st_size != metadata.get("size"):
                raise ValueError("cached dataset file is missing or has a size mismatch")
            algorithm = "sha256" if "lfs_sha256" in metadata else "sha1"
            actual = _git_blob_digest(path, algorithm, path.stat().st_size)
            expected = metadata.get("lfs_sha256", metadata.get("blob_id"))
            if actual != expected:
                raise ValueError("cached dataset file does not match pinned Hugging Face tree")
            relative = path.relative_to(dataset_dir).as_posix()
            inputs[Path(name).name] = relative
            hashes[relative] = actual
            total_bytes += path.stat().st_size
            tree_digest.update(relative.encode())
            tree_digest.update(b"\0")
            tree_digest.update(actual.encode())
            tree_digest.update(b"\n")
        try:
            inject_time = int((dataset_dir / inputs["inject_time.txt"]).read_text(encoding="utf-8").splitlines()[0])
        except (ValueError, IndexError, UnicodeError):
            raise ValueError("invalid injection-window metadata") from None
        stable_key = "/".join(PurePosixPath(root).parts[-2:])
        case_id = "re2-ob-" + hmac.new(
            id_key, ("FaultLens RE2-OB case ID v1\\0" + stable_key).encode(), hashlib.sha256,
        ).hexdigest()[:32]
        cases.append({"case_id": case_id, "source": root, "service": service, "fault": fault,
                      "repetition": int(repetition), "files": inputs, "file_sha256": hashes,
                      "inject_time": inject_time, "candidate_indicators": [],
                      "modalities": ["metrics", "logs", "traces"]})

    splits = _split(cases)
    provenance = {
        "source": "https://huggingface.co/datasets/phamquiluan/RCAEval",
        "source_revision": revision,
        "source_tree_sha256": tree_digest.hexdigest(),
        "source_case_file_count": sum(len(case["files"]) for case in cases),
        "source_case_file_bytes": total_bytes,
        "source_file_integrity": "each selected file matched the pinned Hugging Face tree blob digest",
        "reference_revision": REFERENCE_REVISION,
        "zenodo_record_url": RECORD_URL,
        "zenodo_record_version": None,
        "zenodo_official_archive_md5": OFFICIAL_MD5,
        "license_declarations": {"huggingface_dataset_card": "MIT", "zenodo_record": "CC-BY-4.0"},
        "license_note": "Source records differ; this evaluator freeze does not redistribute dataset files.",
        "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "attribution": "RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems; see source and Zenodo record.",
    }
    development = [case for case in cases if case["case_id"] in set(splits["development"])]
    smoke = [case["case_id"] for case in _select_smoke(development)]
    split = {"schema_version": 1, "split_version": SPLIT_VERSION,
             "split_kind": "project-defined in-distribution",
             "test_policy": "frozen; no tuning; corrections require a new split version",
             "stratification": "group-disjoint service x fault; best-effort marginal service/fault/modality balance",
             "splits": splits, "smoke": smoke,
             "feasibility_case": smoke[0], "provenance": provenance}

    split_bytes = _json(split)
    inventory = {"cases": cases, "provenance": provenance, "case_id_key": id_key.hex(),
                 "split_sha256": hashlib.sha256(split_bytes).hexdigest()}
    evaluator_dir.mkdir(parents=True, exist_ok=False)
    split_path, inventory_path = evaluator_dir / "split.json", evaluator_dir / "inventory.private.json"
    split_path.write_bytes(split_bytes)
    inventory_path.write_bytes(_json(inventory))
    split_path.chmod(0o444)
    inventory_path.chmod(0o600)
    return FrozenDataset(split_path, inventory_path)


def export_hf_case(dataset_dir: Path, evaluator_dir: Path, case_id: str,
                   destination: Path, *, release_test: bool = False) -> Path:
    """Export one cached Parquet case without labels, source names, or split metadata."""
    dataset_dir, evaluator_dir = Path(dataset_dir).resolve(), Path(evaluator_dir).resolve()
    destination = Path(destination).resolve()
    if destination == evaluator_dir or evaluator_dir in destination.parents or destination in evaluator_dir.parents:
        raise ValueError("blind and evaluator directories must be separate")
    if destination == dataset_dir or dataset_dir in destination.parents or destination in dataset_dir.parents:
        raise ValueError("blind and source directories must be separate")
    if destination.exists():
        raise FileExistsError("blind destination already exists")
    split_bytes = (evaluator_dir / "split.json").read_bytes()
    private = json.loads((evaluator_dir / "inventory.private.json").read_bytes())
    if hashlib.sha256(split_bytes).hexdigest() != private["split_sha256"]:
        raise ValueError("frozen split integrity mismatch")
    split = json.loads(split_bytes)
    if case_id in split["splits"]["test"] and not release_test:
        raise ValueError("test is frozen; explicit final-measurement release required")
    case = next((entry for entry in private["cases"] if entry["case_id"] == case_id), None)
    if case is None:
        raise ValueError("unknown anonymous case ID")
    destination.mkdir(parents=True, exist_ok=False)
    output_files: dict[str, str] = {}
    for original, relative in case["files"].items():
        source = dataset_dir / PurePosixPath(relative)
        if _git_blob_digest(source, "sha256" if len(case["file_sha256"][relative]) == 64 else "sha1", source.stat().st_size) != case["file_sha256"][relative]:
            raise ValueError("cached dataset case changed since freeze")
        output = {"metrics.parquet": "metrics.parquet", "logs.parquet": "logs.parquet", "traces.parquet": "traces.parquet"}.get(original)
        if output is None:
            continue
        target = destination / output
        shutil.copyfile(source, target)
        target.chmod(0o444)
        output_files[output] = output
    task = {"schema_version": 1, "case_id": case_id, "dataset": "re2-ob",
            "system": "Online Boutique", "inject_time": case["inject_time"],
            "standard_window": {"start": case["inject_time"] - 600,
                                "end": case["inject_time"] + 600},
            "files": output_files}
    task_path = destination / "task.json"
    task_path.write_bytes(_json(task))
    task_path.chmod(0o444)
    return destination
