"""Prepare a Supplement as user dialogue, never as evidence or an instruction."""
from typing import Any

from faultlens.model import ModelFailure
from faultlens.safety import SensitiveFailure, SensitivePolicy


def supplement_message(policy: SensitivePolicy, content: str) -> tuple[dict[str, Any], int]:
    # Submission already used the API policy. Reapply the Worker policy just
    # as for initial dialogue, including when a deployment has changed.
    try:
        safe, count = policy.process({"role": "user", "content": content})
    except SensitiveFailure as exc:
        raise ModelFailure("sensitive_processing_failed") from exc
    if safe.get("role") != "user" or not isinstance(safe.get("content"), str):
        raise ModelFailure("sensitive_processing_failed")
    return safe, count
