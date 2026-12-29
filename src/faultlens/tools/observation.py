"""The dispatch fence and snapshot sink available to one observation tool."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from faultlens.tool_pipeline import ToolWalIdentity


class ObservationDenied(Exception):
    """The current Turn or selected Investigation no longer admits observation."""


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
