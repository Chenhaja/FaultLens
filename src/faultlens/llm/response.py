"""Response preparation at the model seam, before conversation state uses it."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from faultlens.model import ModelFailure, validate_response
from faultlens.safety import SensitiveFailure, SensitivePolicy
from faultlens.tokens import decode_history_tool_arguments
from faultlens.tool_pipeline import encode_tool_result


def prepare_turn_response(
    policy: SensitivePolicy, response: dict[str, Any], *, defer_tool_arguments: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], int]:
    try:
        safe_response, count = policy.process(response)
    except SensitiveFailure as exc:
        raise ModelFailure("sensitive_processing_failed") from exc
    safe_response = validate_response(safe_response, defer_tool_arguments=defer_tool_arguments)
    choice = safe_response["choices"][0]
    if defer_tool_arguments and choice["finish_reason"] == "tool_calls":
        for call in choice["message"]["tool_calls"]:
            function = call["function"]
            if function["name"] in defer_tool_arguments:
                _prepare_deferred_arguments(function)
    return safe_response, count


def _prepare_deferred_arguments(function: dict[str, Any]) -> None:
    raw = function["arguments"]
    try:
        raw.encode("utf-8")  # The raw assistant arguments string must also round-trip.
        if "\x00" in raw:
            raise ValueError
        encode_tool_result(decode_history_tool_arguments(raw))
    except (ValueError, RecursionError):
        # The history encoder requires a nonempty parameter name. Use a
        # replayable key outside the mapping schema without storing raw text.
        digest = hashlib.sha256(raw.encode("utf-8", errors="surrogatepass")).hexdigest()
        function["arguments"] = json.dumps({"invalid_arguments_digest": digest})
