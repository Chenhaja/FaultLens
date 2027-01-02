"""Response preparation at the model seam, before conversation state uses it."""
from __future__ import annotations

from typing import Any

from faultlens.model import ModelFailure, validate_response
from faultlens.safety import SensitiveFailure, SensitivePolicy


def prepare_turn_response(
    policy: SensitivePolicy, response: dict[str, Any], *, defer_tool_arguments: frozenset[str] = frozenset(),
    tools_allowed: bool = True,
) -> tuple[dict[str, Any], int]:
    try:
        safe_response, count = policy.process(response)
    except SensitiveFailure as exc:
        raise ModelFailure("sensitive_processing_failed") from exc
    return validate_response(safe_response, defer_tool_arguments=defer_tool_arguments, tools_allowed=tools_allowed), count
