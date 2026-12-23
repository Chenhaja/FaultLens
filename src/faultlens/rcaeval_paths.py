"""Stable local paths for RCAEval data and reports.

Application code is versioned per worktree.  The evaluator's private data and
run output are deliberately rooted at the canonical ``main`` worktree so that
large files are not duplicated by Git worktrees.  Every location can be
explicitly overridden for CI or an isolated acceptance environment.
"""
from __future__ import annotations

import os
from pathlib import Path
import subprocess


_MAIN_BRANCH = "refs/heads/main"


def _project_root(start: Path | None = None) -> Path:
    """Return the Git root of the checkout containing the running code."""
    cwd = str((start or Path.cwd()).resolve())
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=cwd,
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return (start or Path.cwd()).resolve()
    return Path(completed.stdout.strip()).resolve()


def _main_worktree_root(start: Path | None = None) -> Path:
    """Find the local worktree checked out on ``main``.

    A feature worktree must use this location for shared evaluator state.  If
    the worktree registry cannot be read, falling back to the current checkout
    keeps the helper usable in source archives and non-Git CI jobs.
    """
    project_root = _project_root(Path(__file__).resolve().parents[2])
    try:
        completed = subprocess.run(
            ["git", "worktree", "list", "--porcelain"],
            cwd=str(project_root),
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return project_root

    worktree: Path | None = None
    for line in completed.stdout.splitlines() + [""]:
        if line.startswith("worktree "):
            worktree = Path(line.removeprefix("worktree ")).resolve()
        elif not line:
            if worktree is not None:
                # A porcelain block without an explicit branch is detached.
                # Do not accidentally treat it as the canonical checkout.
                worktree = None
        elif line == f"branch {_MAIN_BRANCH}" and worktree is not None:
            return worktree
    return project_root


def _configured_path(name: str) -> Path | None:
    value = os.environ.get(name)
    if not value:
        return None
    return Path(value).expanduser().resolve()


def project_root() -> Path:
    """Return the worktree whose versioned application code is being run."""
    return _project_root()


def canonical_root() -> Path:
    """Return the canonical checkout used for shared local evaluator state."""
    return _configured_path("FAULTLENS_CANONICAL_ROOT") or _main_worktree_root()


def eval_home() -> Path:
    """Return the ignored, canonical repository-local evaluator directory."""
    return _configured_path("FAULTLENS_EVAL_HOME") or canonical_root() / ".local" / "eval"


def eval_data_root() -> Path:
    """Return the local evaluator data/freeze directory (never Git-tracked)."""
    return eval_home() / "data" / "rcaeval"


def eval_runs_root() -> Path:
    """Return the local evaluator run-output directory (never Git-tracked)."""
    return eval_home() / "runs" / "rcaeval"


def rcaeval_root() -> Path:
    """Return the independent upstream RCAEval checkout."""
    return _configured_path("RCAEVAL_ROOT") or canonical_root().parent / "RCAEval"


def rcaeval_dataset_root() -> Path:
    """Return the upstream dataset location without copying it into a worktree."""
    return _configured_path("RCAEVAL_DATASET_ROOT") or rcaeval_root() / "datasets"


def tracked_split_path() -> Path:
    """Return the split shipped with the current application checkout."""
    return project_root() / "tools" / "rcaeval" / "splits" / "re2-ob-v2.json"


def ensure_eval_directories() -> tuple[Path, Path]:
    """Create only the ignored local data and run roots and return both."""
    data, runs = eval_data_root(), eval_runs_root()
    data.mkdir(parents=True, exist_ok=True)
    runs.mkdir(parents=True, exist_ok=True)
    return data, runs
