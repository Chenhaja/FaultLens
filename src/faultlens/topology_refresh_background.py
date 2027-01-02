"""Process-local, best-effort dispatch for already committed observation batches."""
from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from functools import partial
from threading import Lock, Thread
from uuid import UUID

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS, Settings
from faultlens.persistence.postgres.turn_topology import refresh_turn_batch
from faultlens.refresh import LegacyObservationBatch, refresh_legacy_batch
from faultlens.tool_pipeline import AfterBatch, PipelineResult, ToolBatchIdentity
from faultlens.tools.observation import ObservationSnapshot
from faultlens.turn_topology import TurnTopologyBatch

logger = logging.getLogger(__name__)


class BackgroundTopologyRefresh:
    """One in-flight refresh per Worker; no backlog, retry, or exit drain."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._slot = Lock()

    def submit(self, batch: LegacyObservationBatch) -> None:
        self._submit(partial(refresh_legacy_batch, self._settings, batch), {
            "investigation_id": str(batch.investigation_id), "model_round": batch.model_round,
        })

    def turn_observer(self, selected_investigation_id: UUID | None, *, attempt_id: UUID, worker_run_id: UUID,
                      connections: Mapping[str, str], display_independent: bool = False,
                      live_observations: Mapping[tuple[str, str, int, str], ObservationSnapshot] | None = None) -> AfterBatch:
        retention = getattr(self._settings, "evidence_retention_seconds", DEFAULT_EVIDENCE_RETENTION_SECONDS)

        def observe(identity: ToolBatchIdentity, result: PipelineResult) -> None:
            batch = TurnTopologyBatch.from_accepted_results(
                identity, result, attempt_id=attempt_id, worker_run_id=worker_run_id,
                selected_investigation_id=None if display_independent else selected_investigation_id,
                connections=connections, display_independent=display_independent,
                live_observations=live_observations,
            )
            if batch is not None:
                self._submit(partial(refresh_turn_batch, self._settings.dsn, retention, batch), {
                    "turn_id": str(batch.turn_id), "model_round": batch.model_turn,
                })

        return observe

    def _submit(self, refresh: Callable[[], object], correlation: dict[str, str | int]) -> None:
        def log_failure(code: str) -> None:
            logger.warning("后台拓扑刷新未完成", extra={
                "event": "background_topology_refresh_failed", "error_code": code, **correlation,
            })

        if not self._slot.acquire(blocking=False):
            log_failure("refresh_slot_busy")
            return

        def run() -> None:
            try:
                refresh()
            except Exception:
                # Do not expose model call IDs, source material, DSNs, or SQL errors.
                log_failure("refresh_failed")
            finally:
                self._slot.release()

        try:
            Thread(target=run, name="faultlens-topology-refresh", daemon=True).start()
        except Exception:
            self._slot.release()
            log_failure("refresh_start_failed")
