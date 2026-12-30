"""Supervise one native evaluator Worker without changing the production entrypoint."""
from __future__ import annotations

import sys

from faultlens.supervisor import supervise


def main() -> None:
    raise SystemExit(supervise([sys.executable, "-s", "-m", "faultlens.rcaeval_worker"], evaluator=True))


if __name__ == "__main__":
    main()
