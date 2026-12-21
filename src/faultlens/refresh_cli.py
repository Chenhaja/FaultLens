"""Scheduler/manual CLI for the shared bounded refresh operation.

Adapted from agent-a62624fe's CLI seam; prints the durable result and returns a
nonzero process status for incomplete refreshes. It never starts a Worker/model.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
from typing import Any, Sequence

from faultlens.config import Settings
from faultlens.db import create_pool
from faultlens.refresh import RefreshRequest, refresh


def run_refresh(pool: Any, settings: Any, request: RefreshRequest) -> dict[str, Any]:
    return refresh(pool, settings, request)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trigger", choices=["scheduled", "manual"], default="scheduled")
    parser.add_argument("--scope", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--sources", default="tempo,prometheus,loki")
    parser.add_argument("--start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--end", required=True, type=datetime.fromisoformat)
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args(argv)
    settings = Settings.load()
    pool = create_pool(settings)
    try:
        request = RefreshRequest(args.trigger, args.scope, args.target, tuple(args.sources.split(",")), args.start, args.end, args.limit)
        try:
            result = run_refresh(pool, settings, request)
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps(result))
        return 0 if result["status"] == "succeeded" else 1
    finally:
        pool.close()


if __name__ == "__main__":
    raise SystemExit(main())
