"""The per-Turn tool trajectory and its complete native replay projection."""
from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from faultlens.tool_pipeline import encode_tool_result


TurnTrajectory = list[dict[str, Any]]
MAX_RESULT_BODY_TOKENS = 8_000


def bounded_tool_content(result: Any, count_tokens: Callable[[str], int]) -> str:
    """Keep structured status even when the full body cannot fit the archive bound."""
    content = encode_tool_result(result)
    if count_tokens(content) <= MAX_RESULT_BODY_TOKENS:
        return content

    metadata = {"truncated": True, "truncation_reason": "tool_result_token_limit"}
    if isinstance(result, dict):
        # These are protocol/status fields, not arbitrary nested observations.
        for key in ("status", "error_code", "completeness", "query_duration_ms", "requeried",
                    "observed_start", "observed_end", "observed_at", "source"):
            if isinstance((value := result.get(key)), (str, int, float, bool)):
                metadata[key] = value[:256] if isinstance(value, str) else value
    # A marked string preview preserves useful leading material without
    # passing a sliced JSON object as if it were a complete observation.
    lo, hi = 0, len(content)
    bounded = encode_tool_result(metadata)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        candidate = encode_tool_result({**metadata, "body_preview": content[:mid]})
        if count_tokens(candidate) <= MAX_RESULT_BODY_TOKENS:
            lo, bounded = mid, candidate
        else:
            hi = mid - 1
    return bounded


def archive_batch(trajectory: TurnTrajectory, step_seq: int, assistant: dict[str, Any],
                  results: list[dict[str, Any]]) -> None:
    """Copy only the assistant call and result protocol, not reasoning or dialogue."""
    trajectory.append({"step_seq": step_seq, "content": assistant.get("content"),
                       "tool_calls": assistant["tool_calls"], "results": [
        {"step_seq": step_seq + offset, "tool_call_id": result["tool_call_id"], "content": result["content"],
         **({"observation_proof": proof} if (proof := result.get("observation_proof")) else {})}
        for offset, result in enumerate(results, start=1)
    ]})


def replay_trajectory(turn_seq: int, trajectory: TurnTrajectory, *, turn_id: str = "") -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    next_step = 0
    for batch in trajectory:
        if not isinstance(batch, dict):
            continue
        calls, results = batch.get("tool_calls"), batch.get("results")
        if not isinstance(calls, list) or not calls or not isinstance(results, list) or len(calls) != len(results):
            continue
        step = batch.get("step_seq")
        if type(step) is not int or step < next_step:
            continue
        next_step = step + 1 + len(calls)
        ids: set[str] = set()
        batch_calls, batch_results = [], []
        for offset, (call, result) in enumerate(zip(calls, results, strict=True), start=1):
            if not isinstance(call, dict) or not isinstance(result, dict):
                break
            call_id, result_body = call.get("id"), result.get("content")
            if (not isinstance(call_id, str) or not call_id or call_id in ids
                    or result.get("tool_call_id") != call_id or result.get("step_seq") != step + offset
                    or not isinstance(result_body, str)):
                break
            try:
                json.loads(result_body)
            except (ValueError, RecursionError):
                break
            ids.add(call_id)
            result_step = step + offset
            replay_id = f"history-{turn_seq}-{result_step}"
            batch_calls.append({**call, "id": replay_id})
            batch_results.append({"role": "tool", "tool_call_id": replay_id, "content": result_body,
                                  "id": f"trajectory:{turn_seq}:{result_step}", "historical_tool": True,
                                  "trajectory_position": (turn_id, result_step),
                                  "observation_proof": result.get("observation_proof")})
        else:
            messages.append({"role": "assistant", "content": batch.get("content"), "tool_calls": batch_calls,
                             "id": f"trajectory:{turn_seq}:{step}", "historical_tool": True})
            messages.extend(batch_results)
    return messages


def disambiguate_replay(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Remap history against any current wire IDs, without changing their identity."""
    occupied = {call["id"] for message in messages if not message.get("historical_tool")
                for call in message.get("tool_calls", ())}
    replacements: dict[str, str] = {}
    view = []
    for message in messages:
        if message.get("historical_tool"):
            message = dict(message)
            if calls := message.get("tool_calls"):
                for call in calls:
                    original = candidate = call["id"]
                    while candidate in occupied:
                        candidate = "h-" + candidate
                    replacements[original] = candidate
                    occupied.add(candidate)
                message["tool_calls"] = [{**call, "id": replacements[call["id"]]} for call in calls]
            else:
                message["tool_call_id"] = replacements[message["tool_call_id"]]
        view.append(message)
    return view
