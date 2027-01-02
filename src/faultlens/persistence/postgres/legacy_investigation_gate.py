"""PostgreSQL model admission for independently queued legacy investigations."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool


@contextmanager
def legacy_investigation_model_admission(
    pool: ConnectionPool[Any], investigation_id: UUID, job_id: int, worker_run_id: UUID,
) -> Iterator[bool]:
    """Hold the investigation row lock through the caller's admission decision."""
    with pool.connection() as conn:
        state = conn.execute(
            "SELECT status FROM investigations WHERE id=%s AND job_id=%s AND worker_run_id=%s FOR UPDATE",
            (investigation_id, job_id, worker_run_id),
        ).fetchone()
        yield state is not None and state["status"] == "running"
