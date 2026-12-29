"""Process-local, best-effort dispatch for already committed legacy batches."""
from __future__ import annotations

import logging
from threading import Lock, Thread

from faultlens.config import Settings
from faultlens.refresh import LegacyObservationBatch, refresh_legacy_batch

logger = logging.getLogger(__name__)


class BackgroundTopologyRefresh:
    """One in-flight refresh per Worker; no backlog, retry, or exit drain."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._slot = Lock()

    def submit(self, batch: LegacyObservationBatch) -> None:
        correlation = {"investigation_id": str(batch.investigation_id), "model_round": batch.model_round}

        def log_failure(code: str) -> None:
            logger.warning("后台拓扑刷新未完成", extra={
                "event": "background_topology_refresh_failed", "error_code": code, **correlation,
            })

        if not self._slot.acquire(blocking=False):
            log_failure("refresh_slot_busy")
            return

        def run() -> None:
            try:
                refresh_legacy_batch(self._settings, batch)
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
