from __future__ import annotations

import os
import subprocess
from pathlib import Path

from faultlens import rcaeval_paths


def test_shared_evaluator_paths_resolve_to_main_and_are_overridable(tmp_path, monkeypatch):
    root = tmp_path / "FaultLens"
    worktree = tmp_path / "feature-worktree"
    root.mkdir()
    worktree.mkdir()
    listing = f"worktree {root}\nHEAD 1111111\nbranch refs/heads/main\n\nworktree {worktree}\nHEAD 2222222\nbranch refs/heads/feature/example\n\n"

    def fake_run(args, **kwargs):
        if args[:3] == ["git", "rev-parse", "--show-toplevel"]:
            return subprocess.CompletedProcess(args, 0, str(worktree) + "\n", "")
        if args[:3] == ["git", "worktree", "list"]:
            return subprocess.CompletedProcess(args, 0, listing, "")
        raise AssertionError(args)

    monkeypatch.setattr(rcaeval_paths.subprocess, "run", fake_run)
    monkeypatch.delenv("FAULTLENS_CANONICAL_ROOT", raising=False)
    monkeypatch.delenv("FAULTLENS_EVAL_HOME", raising=False)
    monkeypatch.delenv("RCAEVAL_ROOT", raising=False)
    monkeypatch.delenv("RCAEVAL_DATASET_ROOT", raising=False)

    assert rcaeval_paths.project_root() == worktree.resolve()
    assert rcaeval_paths.canonical_root() == root.resolve()
    assert rcaeval_paths.eval_home() == root / ".local" / "eval"
    assert rcaeval_paths.eval_data_root() == root / ".local" / "eval" / "data" / "rcaeval"
    assert rcaeval_paths.eval_runs_root() == root / ".local" / "eval" / "runs" / "rcaeval"
    assert rcaeval_paths.rcaeval_root() == tmp_path / "RCAEval"
    assert rcaeval_paths.rcaeval_dataset_root() == tmp_path / "RCAEval" / "datasets"
    assert rcaeval_paths.tracked_split_path() == worktree / "tools" / "rcaeval" / "splits" / "re2-ob-v2.json"

    override = tmp_path / "custom evaluator home"
    monkeypatch.setenv("FAULTLENS_EVAL_HOME", str(override))
    monkeypatch.setenv("RCAEVAL_ROOT", str(tmp_path / "upstream"))
    monkeypatch.setenv("RCAEVAL_DATASET_ROOT", str(tmp_path / "dataset-cache"))
    assert rcaeval_paths.eval_home() == override.resolve()
    assert rcaeval_paths.rcaeval_root() == (tmp_path / "upstream").resolve()
    assert rcaeval_paths.rcaeval_dataset_root() == (tmp_path / "dataset-cache").resolve()


def test_ensure_eval_directories_creates_only_local_roots(tmp_path, monkeypatch):
    home = tmp_path / "canonical" / ".local" / "eval"
    monkeypatch.setenv("FAULTLENS_EVAL_HOME", str(home))
    data, runs = rcaeval_paths.ensure_eval_directories()
    assert data.is_dir()
    assert runs.is_dir()
    assert data == home / "data" / "rcaeval"
    assert runs == home / "runs" / "rcaeval"
