"""Response preparation at the model seam, before conversation state uses it."""
from __future__ import annotations

import json
from typing import Any

from faultlens.model import ModelFailure, validate_response
from faultlens.safety import SensitiveFailure, SensitivePolicy


def prepare_turn_response(policy: SensitivePolicy, response: dict[str, Any]) -> tuple[dict[str, Any], int]:
    try:
        safe_response, count = policy.process(response)
    except SensitiveFailure as exc:
        raise ModelFailure("sensitive_processing_failed") from exc
    response = validate_response(safe_response)
    choice = response["choices"][0]
    if choice["finish_reason"] == "tool_calls":
        calls = choice["message"]["tool_calls"]
        if len(calls) != 1 or calls[0]["function"]["name"] != "create_investigation":
            raise ModelFailure("unsupported_tool_call")
        arguments = json.loads(calls[0]["function"]["arguments"])
        if set(arguments) != {"question", "scope"} or any(
            not isinstance(value, str) or not value.strip() for value in arguments.values()
        ):
            raise ModelFailure("invalid_investigation_tool_arguments")
    return response, count
