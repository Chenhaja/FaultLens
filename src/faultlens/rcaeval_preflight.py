"""Evaluator-private feasibility checks for a three-system paired protocol."""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Set
import hashlib
from fractions import Fraction
import json
from pathlib import Path, PurePosixPath
import re
import stat
from typing import Any

SYSTEMS = ("ob", "ss", "tt")


class _ObservationPreflightFailure(Exception):
    pass


class _UnsupportedObservationSchema(_ObservationPreflightFailure):
    pass


class _UnsafeObservationPath(_ObservationPreflightFailure):
    pass


class _ObservationResourceLimit(_ObservationPreflightFailure):
    pass


def load_protected_content(
    split_path: Path, inventory_path: Path,
) -> frozenset[tuple[str, str]]:
    """Return evaluator-private observation fingerprints, never Agent output.

    This checks local split/inventory consistency, not publisher authenticity.
    Digest strings retain the inventory's SHA-1 git-blob or SHA-256 semantics.
    No observation files are read; injection timestamps are not fingerprints.
    """
    try:
        payloads = []
        for path, limit in ((split_path, 4 * 1024 * 1024),
                            (inventory_path, 8 * 1024 * 1024)):
            if (any(part.is_symlink() for part in (path, *path.parents))
                    or not stat.S_ISREG(path.stat().st_mode)
                    or path.stat().st_size > limit):
                raise ValueError
            with path.open("rb") as stream:
                payload = stream.read(limit + 1)
            if len(payload) > limit:
                raise ValueError
            payloads.append(payload)
        split_bytes, inventory_bytes = payloads
        split, inventory = json.loads(split_bytes), json.loads(inventory_bytes)
        if not isinstance(split, dict) or not isinstance(inventory, dict):
            raise ValueError
        if hashlib.sha256(split_bytes).hexdigest() != inventory["split_sha256"]:
            raise ValueError
        groups = split["splits"]
        if (not isinstance(groups, dict)
                or set(groups) != {"development", "validation", "test"}
                or any(not isinstance(values, list) for values in groups.values())):
            raise ValueError
        memberships = [case_id for values in groups.values() for case_id in values]
        if any(not isinstance(case_id, str) or re.fullmatch(r"re2-ob-[0-9a-f]{32}", case_id) is None
               for case_id in memberships):
            raise ValueError
        if len(memberships) != len(set(memberships)):
            raise ValueError
        cases = inventory["cases"]
        if not isinstance(cases, list) or any(not isinstance(case, dict) for case in cases):
            raise ValueError
        identities = [case["case_id"] for case in cases]
        if (any(not isinstance(identity, str) for identity in identities)
                or len(identities) != len(set(identities))
                or set(identities) != set(memberships)):
            raise ValueError
        protected_ids = set(groups["validation"] + groups["test"])
        result: set[tuple[str, str]] = set()
        for case in cases:
            if case["case_id"] not in protected_ids:
                continue
            files, hashes = case["files"], case["file_sha256"]
            if not isinstance(files, dict) or not isinstance(hashes, dict):
                raise ValueError
            for modality in ("metrics", "logs", "traces"):
                basename = f"{modality}.parquet"
                relative = files[basename]
                if (not isinstance(relative, str) or not relative
                        or PurePosixPath(relative).is_absolute()
                        or PurePosixPath(relative).name != basename
                        or ".." in PurePosixPath(relative).parts
                        or any(char in relative for char in ("\\", ":", "\0"))):
                    raise ValueError
                digest = hashes[relative]
                if (not isinstance(digest, str)
                        or re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", digest) is None):
                    raise ValueError
                result.add((modality, digest))
        return frozenset(result)
    except (OSError, KeyError, TypeError, ValueError, RecursionError):
        raise ValueError("invalid protected split/inventory metadata") from None


def verify_ob_case_content(
    dataset_dir: Path, *, files: Mapping[str, str],
    pinned_files: Mapping[str, Mapping[str, Any]],
    protected_split: Path, protected_inventory: Path,
) -> dict[str, Any]:
    """Check one OB source against local pins without exporting private identities.

    Pins and inventory are trusted local inputs, not authenticated publisher
    metadata. This does not establish provenance, chronology or execution readiness.
    """
    from faultlens.rcaeval_data import _git_blob_digest

    protected = load_protected_content(protected_split, protected_inventory)
    try:
        root = dataset_dir.resolve(strict=True)
        overlap = False
        for modality in ("metrics", "logs", "traces"):
            name = f"{modality}.parquet"
            relative = files[name]
            parts = PurePosixPath(relative)
            if (not relative or parts.is_absolute() or ".." in parts.parts
                    or parts.name != name or any(char in relative for char in ("\\", ":", "\0"))):
                raise ValueError
            path = root.joinpath(*parts.parts)
            if (any(part.is_symlink() for part in (path, *path.parents))
                    or root not in path.resolve(strict=True).parents
                    or not stat.S_ISREG(path.stat().st_mode)):
                raise ValueError
            metadata = pinned_files[relative]
            size = path.stat().st_size
            if type(metadata["size"]) is not int or metadata["size"] != size:
                raise ValueError
            expected = metadata.get("lfs_sha256", metadata.get("blob_id"))
            algorithm = "sha256" if "lfs_sha256" in metadata else "sha1"
            if (not isinstance(expected, str)
                    or re.fullmatch(r"[0-9a-f]{64}" if algorithm == "sha256" else r"[0-9a-f]{40}", expected) is None
                    or _git_blob_digest(path, algorithm, size) != expected):
                raise ValueError
            for protected_algorithm, length in (("sha1", 40), ("sha256", 64)):
                if any(kind == modality and len(digest) == length for kind, digest in protected):
                    actual = expected if protected_algorithm == algorithm else _git_blob_digest(path, protected_algorithm, size)
                    overlap = overlap or (modality, actual) in protected
        return {"integrity": "verified_against_local_pin", "holdout_overlap": overlap}
    except (OSError, KeyError, TypeError, ValueError):
        raise ValueError("invalid local observation content or pin") from None


def read_observation_window(
    case_dir: Path, files: Mapping[str, str], *, schema: str,
) -> dict[str, int]:
    """Derive closed observation extents in microseconds under an explicit profile.

    The caller must independently verify the profile and source integrity. This
    checks timestamps, not full modality/topology validity or execution readiness.
    """
    from faultlens.rcaeval_reader import MAX_CELLS, MAX_INPUT_BYTES, MAX_ROWS

    def microseconds(value: Any, multiplier: int) -> int:
        if type(value) not in (int, float):
            raise ValueError
        exact = Fraction(str(value)) * multiplier
        if exact.denominator != 1:
            raise ValueError
        return exact.numerator

    try:
        if schema != "rcaeval-parquet-s-ms-us-v1":
            raise _UnsupportedObservationSchema
        if not files or set(files) - {"metrics", "logs", "traces"}:
            raise _UnsafeObservationPath
        import pyarrow.parquet as parquet  # type: ignore[import-untyped]

        if any(part.is_symlink() for part in (case_dir, *case_dir.parents)):
            raise _UnsafeObservationPath
        root = case_dir.resolve(strict=True)
        starts: list[int] = []
        ends: list[int] = []
        for modality, name in files.items():
            path = root / name
            if (Path(name).name != name or path.suffix != ".parquet"
                    or path.is_symlink() or not path.is_file()):
                raise _UnsafeObservationPath
            if path.stat().st_size > MAX_INPUT_BYTES:
                raise _ObservationResourceLimit
            with parquet.ParquetFile(path) as source:
                metadata = source.metadata
                if (metadata.num_rows > MAX_ROWS or metadata.num_columns > 512
                        or metadata.num_rows * metadata.num_columns > MAX_CELLS
                        or sum(metadata.row_group(i).total_byte_size
                               for i in range(metadata.num_row_groups)) > MAX_INPUT_BYTES):
                    raise _ObservationResourceLimit
                column, multiplier = {"metrics": ("time", 1_000_000),
                                      "logs": ("timestamp", 1000),
                                      "traces": ("startTime", 1)}[modality]
                columns = [column, "duration"] if modality == "traces" else [column]
                table = source.read(columns=columns)
            if not table.num_rows:
                raise ValueError
            if table.nbytes > MAX_INPUT_BYTES:
                raise _ObservationResourceLimit
            if len(set(table.column_names)) != table.num_columns:
                raise ValueError
            for row in table.to_pylist():
                start = microseconds(row[column], multiplier)
                duration = microseconds(row["duration"], 1) if modality == "traces" else 0
                if duration < 0:
                    raise ValueError
                starts.append(start)
                ends.append(start + duration)
        start, end = min(starts), max(ends)
        if start >= end:
            raise ValueError
        return {"start_us": start, "end_us": end}
    except _UnsupportedObservationSchema:
        raise ValueError("unsupported observation schema") from None
    except _UnsafeObservationPath:
        raise ValueError("unsafe observation path") from None
    except _ObservationResourceLimit:
        raise ValueError("observation resource limit exceeded") from None
    except Exception:
        raise ValueError("invalid observation timestamps or parquet data") from None


def inspect_ob_case(
    case_dir: Path, *, files: Mapping[str, str],
    pinned_files: Mapping[str, Mapping[str, Any]],
    protected_split: Path, protected_inventory: Path, schema: str,
) -> dict[str, Any]:
    """Derive anonymous OB case facts after verifying its local file pins."""
    integrity = verify_ob_case_content(
        case_dir, files=files, pinned_files=pinned_files,
        protected_split=protected_split, protected_inventory=protected_inventory,
    )
    relative_paths = [PurePosixPath(relative) for relative in files.values()]
    parent = relative_paths[0].parent
    if any(path.parent != parent for path in relative_paths):
        raise ValueError("observation files must share a case directory")
    window = read_observation_window(
        case_dir / Path(*parent.parts),
        {name.removesuffix(".parquet"): path.name for name, path in zip(files, relative_paths, strict=True)},
        schema=schema,
    )
    return {
        **integrity,
        "observation_start_us": window["start_us"],
        "observation_end_us": window["end_us"],
    }


def preflight_three_system_protocol(
    cases: Iterable[dict[str, Any]], *, protected_source_keys: Set[str],
) -> dict[str, Any]:
    """Select one historical and two later cases per system without labels.

    The input is evaluator-private metadata. Only anonymous case IDs and safe
    structural statuses are returned. This function does not freeze a split or
    make any model call. Metadata assertions cannot prove trusted readiness.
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
            case["observation_start"], case["observation_end"], case["case_id"],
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
        if any(history["observation_end"] >= selected["observation_start"]
               for selected in (first_evaluation, second_evaluation)):
            reasons.append("history/evaluation observation windows overlap")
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
        "execution_ready": False,
        "evidence_status": "provisional_metadata_only",
        "execution_blockers": [
            "local input has not been independently verified",
            "protocol readiness has not been independently verified",
        ],
        "assignments": assignments,
        "blocked_systems": blocked,
        "topology_unavailable_systems": unavailable,
        "history_policy": "one oldest eligible case per system; two later cases",
        "answer_labels_used_for_selection": False,
    }
