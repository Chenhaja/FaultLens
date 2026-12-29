"""The dispatch fence and snapshot sink available to one observation tool."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from faultlens.tool_pipeline import NormalizedToolResult, TemporaryToolResult, ToolWalIdentity


class ObservationDenied(Exception):
    """The current Turn or selected Investigation no longer admits observation."""


class SnapshotWriteFailed(Exception):
    """An admitted evidence write failed; no evidence identity may be returned."""


@dataclass(frozen=True, slots=True)
class ObservationSnapshot:
    id: UUID
    source: str
    target: str
    connection_id: str
    query: str | None
    start: datetime | None
    end: datetime | None
    result: dict[str, Any]
    sensitive_processed: bool
    observed_at: datetime | None = None
    step_seconds: float | None = None
    recovery_arguments: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class ObservationAccess:
    admit: Callable[[], None]
    save: Callable[[ToolWalIdentity, ObservationSnapshot], None]

    def finish(
        self, identity: ToolWalIdentity, snapshot: ObservationSnapshot, redaction_count: int,
    ) -> NormalizedToolResult:
        """Settle a bounded, already redacted observation without retrying I/O."""
        result = snapshot.result
        try:
            self.save(identity, snapshot)
        except ObservationDenied:
            return NormalizedToolResult({"status": "unknown", "error_code": "observation_not_allowed",
                                         "evidence_ids": [], "requeried": True}, redaction_count)
        except SnapshotWriteFailed:
            temporary = TemporaryToolResult({
                "status": "temporary", "error_code": "evidence_snapshot_write_failed",
                "evidence_ids": [], "persistence": "not_persisted", "reloadable": False,
                "completeness": result["completeness"], "query_duration_ms": result["query_duration_ms"],
                "requeried": True,
            }, result["data"])
            return NormalizedToolResult(temporary, redaction_count)
        return NormalizedToolResult(result, redaction_count)
