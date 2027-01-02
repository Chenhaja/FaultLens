"""The per-Turn tool trajectory and its complete native replay projection."""
from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from hashlib import sha256
from typing import Any

from faultlens.safety import SensitivePolicy
from faultlens.tokens import decode_history_tool_arguments, supports_text_only_content
from faultlens.tool_pipeline import encode_tool_result


TurnTrajectory = list[dict[str, Any]]
MAX_RESULT_BODY_TOKENS = 8_000


def observation_connection(source: str, url: str) -> str:
    """Exact configured source/connection correlation, never transported to the model."""
    return sha256(json.dumps([source, url], ensure_ascii=True).encode()).hexdigest()


def authorized_history(messages: list[dict[str, Any]], *, sources: Mapping[str, str],
                       connections: Mapping[str, str]) -> list[dict[str, Any]]:
    """Omit a whole historical observation batch if any source is no longer authorized."""
    eligible = {source: observation_connection(source, url) for source, url in connections.items()}
    view: list[dict[str, Any]] = []
    index = 0
    while index < len(messages):
        assistant = messages[index]
        index += 1
        if not assistant.get("historical_tool") or not assistant.get("tool_calls"):
            view.append(assistant)
            continue
        results = []
        while index < len(messages) and messages[index].get("role") == "tool":
            results.append(messages[index])
            index += 1
        calls = assistant["tool_calls"]
        if len(calls) != len(results):
            continue
        for call, result in zip(calls, results, strict=True):
            name = call["function"]["name"]
            if result["tool_call_id"] != call["id"] or not result.get("historical_tool"):
                break
            if (source := sources.get(name)) is not None:
                tag = eligible.get(source)
                if tag is None or result.get("observation_connection") != tag:
                    break
        else:
            view.extend([assistant, *results])
    return view


def _validate_replay_arguments(arguments: str) -> None:
    if not supports_text_only_content(arguments) or "\x00" in arguments:
        raise ValueError("unsupported replay arguments")
    arguments.encode("utf-8")
    encode_tool_result(decode_history_tool_arguments(arguments))


def scrub_replayed_history(messages: list[dict[str, Any]], policy: SensitivePolicy) -> tuple[list[dict[str, Any]], int]:
    """Re-scrub replay locally, with the same depth as normal history messages."""
    # Keep local metadata outside deployment rules. It is never model-visible.
    # Formal mainline remains subject to the existing strict policy.
    count = 0
    view: list[dict[str, Any]] = []
    index = 0
    while index < len(messages):
        message = messages[index]
        index += 1
        if not message.get("historical_tool"):
            local: dict[str, Any] = {key: message[key] for key in ("context_position", "context_current", "context_old") if key in message}
            safe_items, n = policy.process([{key: value for key, value in message.items() if key not in local}])
            safe: list[dict[str, Any]] = safe_items
            count += n
            view.extend({**item, **local} for item in safe)
            continue
        if not message.get("tool_calls"):
            continue  # An orphan result must not be emitted.
        results = []
        while index < len(messages) and messages[index].get("role") == "tool":
            results.append(messages[index])
            index += 1
        # Reassert protocol shape if a stricter policy has changed field
        # values. A rejected batch must not suppress an unrelated sibling.
        try:
            safe_calls, n = policy.process([{"content": message["content"], "tool_calls": message["tool_calls"]}])
            assistant = safe_calls[0]
            calls = assistant["tool_calls"]
            if not isinstance(calls, list) or not calls or len(results) != len(calls):
                continue
            clean_calls = []
            for call, original in zip(calls, message["tool_calls"], strict=True):
                function = call["function"]
                arguments = function["arguments"]
                if (call["id"] != original["id"] or call["type"] != "function"
                        or function["name"] != original["function"]["name"] or not isinstance(arguments, str)):
                    raise ValueError("invalid replay call")
                _validate_replay_arguments(arguments)
                clean_calls.append({"id": call["id"], "type": "function", "function": {
                    "name": function["name"], "arguments": arguments,
                }})
            content = assistant.get("content")
            if isinstance(content, str):
                encode_tool_result(content)
                if not supports_text_only_content(content):
                    content = None
            else:
                content = None
        except (KeyError, TypeError, ValueError, RecursionError):
            continue
        count += n
        view.append({**message, "content": content, "tool_calls": clean_calls})
        for result in results:
            try:
                safe_body, n = policy.process([{"content": result["content"]}])
                count += n
                body = safe_body[0]["content"]
                encode_tool_result(json.loads(body))
                if not supports_text_only_content(body):
                    body = _UNSUPPORTED_RESULT
            except (KeyError, TypeError, ValueError, RecursionError):
                body = encode_tool_result({"status": "unknown", "error_code": "tool_result_policy_unavailable"})
            view.append({**result, "content": body})
    return view, count


_UNSUPPORTED_RESULT = encode_tool_result({"status": "unknown", "error_code": "tool_result_text_unsupported"})


def bounded_tool_content(result: Any, count_tokens: Callable[[str], int]) -> str:
    """Keep structured status even when the full body cannot fit the archive bound."""
    content = encode_tool_result(result)
    if not supports_text_only_content(content):
        # The observation may have executed but this text cannot reach the
        # model. Keep a paired unknown result, never a proof of success.
        return _UNSUPPORTED_RESULT
    if count_tokens(content) <= MAX_RESULT_BODY_TOKENS:
        return content

    metadata = {"truncated": True, "truncation_reason": "tool_result_token_limit"}
    if isinstance(result, dict):
        # These are protocol/status fields, not arbitrary nested observations.
        for key in ("status", "error_code", "completeness", "query_duration_ms", "requeried",
                    "observed_start", "observed_end", "observed_at", "source"):
            if isinstance((value := result.get(key)), (str, int, float, bool)):
                metadata[key] = value[:256] if isinstance(value, str) else value
    # Preserve complete, normalized JSON instead of a cut JSON string. The
    # existing replay policy can safely re-scrub complete nested values.
    def keep(value: Any, replace_value: Callable[[Any], None], size: int) -> None:
        def fits(candidate: Any) -> bool:
            replace_value(candidate)
            return count_tokens(encode_tool_result(metadata)) <= MAX_RESULT_BODY_TOKENS

        if isinstance(value, dict):
            items = list(value.items())
            count = maximal_prefix(len(items), lambda end: fits(dict(items[:end])))
            if count < len(items) and size > 0:
                key, child = items[count]
                prefix = dict(items[:count])
                keep(child, lambda part: replace_value({**prefix, key: part}), size - 1)
                if count_tokens(encode_tool_result(metadata)) > MAX_RESULT_BODY_TOKENS:
                    replace_value(prefix)
            return
        if isinstance(value, list):
            count = maximal_prefix(len(value), lambda end: fits(value[:end]))
            if count < len(value) and size > 0:
                list_prefix = value[:count]
                keep(value[count], lambda part: replace_value([*list_prefix, part]), size - 1)
                if count_tokens(encode_tool_result(metadata)) > MAX_RESULT_BODY_TOKENS:
                    replace_value(list_prefix)
            return
        if (isinstance(value, str) and size > 0
                and not value.lstrip().startswith(("{", "["))):
            maximal_prefix(len(value), lambda end: fits(value[:end]))
        elif not fits(value):
            replace_value(None)

    def maximal_prefix(length: int, fits: Callable[[int], bool]) -> int:
        lo, hi = 0, length
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if fits(mid):
                lo = mid
            else:
                hi = mid - 1
        fits(lo)
        return lo

    keep(result, lambda preview: metadata.update(body_preview=preview), 16)
    candidate = encode_tool_result(metadata)
    if count_tokens(candidate) <= MAX_RESULT_BODY_TOKENS:
        return candidate
    del metadata["body_preview"]
    return encode_tool_result(metadata)


def _archived_read_receipt(body: Any) -> dict[str, Any]:
    """Keep status only, even when policy changed the page discriminator."""
    receipt: dict[str, Any] = {"status": "unknown", "archive_body_omitted": True}
    if not isinstance(body, dict):
        return receipt
    status = body.get("status")
    if body.get("kind") == "original_message" or (status == "read" and body.get("archive_body_omitted") is True):
        receipt["status"] = "read"
    elif status in ("unavailable", "rejected", "failed", "unknown"):
        receipt["status"] = status
    if (isinstance(identifier := body.get("message_id"), str) and len(identifier) <= 64
            and supports_text_only_content(identifier)):
        receipt["message_id"] = identifier
    if (code := body.get("error_code")) in ("invalid_message_offset", "invalid_arguments", "tool_execution_failed",
                                            "tool_result_text_unsupported", "tool_result_policy_unavailable"):
        receipt["error_code"] = code
    if (reason := body.get("report_unavailable_reason")) in ("capacity", "expired"):
        receipt["report_unavailable_reason"] = reason
    if body.get("truncated") is True:
        receipt["truncated"] = True
        if body.get("truncation_reason") == "tool_result_token_limit":
            receipt["truncation_reason"] = "tool_result_token_limit"
    return receipt


def _archive_result_body(name: str, encoded: str) -> str:
    if name == "read_context_message":
        return encode_tool_result(_archived_read_receipt(json.loads(encoded)))
    return encoded


def archive_batch(trajectory: TurnTrajectory, step_seq: int, model_turn: int,
                  assistant: dict[str, Any], results: list[dict[str, Any]]) -> None:
    """Copy only the assistant call and result protocol, not reasoning or dialogue."""
    calls = assistant["tool_calls"]
    content = assistant.get("content")
    if len(calls) == len(results) == 1 and calls[0]["function"]["name"] == "ask_user":
        receipt = json.loads(results[0]["content"])
        if isinstance(receipt, dict) and receipt.get("status") == "question":
            # The formal assistant message owns the real question. Keep the
            # control receipt and a valid protocol pair, not a second question.
            function = calls[0]["function"]
            arguments = json.loads(function["arguments"])
            arguments["question"] = "[Delivered as the assistant message.]"
            arguments["missing_information_significance"] = "[Clarification completed this Turn.]"
            calls = [{**calls[0], "function": {**function, "arguments": encode_tool_result(arguments)}}]
            results = [{**results[0], "content": encode_tool_result({
                key: receipt[key] for key in ("status", "question_id", "call_id") if key in receipt
            })}]
            content = None
    trajectory.append({"step_seq": step_seq, "model_turn": model_turn, "content": content, "tool_calls": calls, "results": [
        {"step_seq": step_seq + offset, "tool_call_id": result["tool_call_id"],
         "content": _archive_result_body(calls[offset - 1]["function"]["name"], result["content"]),
         **{key: result[key] for key in ("observation_proof", "observation_connection") if key in result}}
        for offset, result in enumerate(results, start=1)
    ]})


def replay_trajectory(turn_seq: int, trajectory: TurnTrajectory, *, turn_id: str = "") -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    next_step = 0
    for batch in trajectory:
        if not isinstance(batch, dict):
            continue
        calls, results = batch.get("tool_calls"), batch.get("results")
        content = batch.get("content")
        if content is not None and not isinstance(content, str):
            continue
        if isinstance(content, str) and not supports_text_only_content(content):
            content = None  # The call batch still carries its full structure.
        if not isinstance(calls, list) or not calls or not isinstance(results, list) or len(calls) != len(results):
            continue
        step = batch.get("step_seq")
        if type(step) is not int or step < next_step:
            continue
        ids: set[str] = set()
        batch_calls, batch_results = [], []
        for offset, (call, result) in enumerate(zip(calls, results, strict=True), start=1):
            if not isinstance(call, dict) or not isinstance(result, dict):
                break
            call_id, result_body = call.get("id"), result.get("content")
            function = call.get("function")
            if (not isinstance(call_id, str) or not call_id or call_id in ids
                    or call.get("type") != "function" or not isinstance(function, dict)
                    or not isinstance(function.get("name"), str)
                    or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,63}", function["name"]) is None
                    or not isinstance(function.get("arguments"), str)
                    or not supports_text_only_content(function["arguments"])
                    or result.get("tool_call_id") != call_id or result.get("step_seq") != step + offset
                    or not isinstance(result_body, str)):
                break
            try:
                _validate_replay_arguments(function["arguments"])
                body = json.loads(result_body)
                # JSON can decode to values that the text-only profile or
                # PostgreSQL text boundary cannot safely represent.
                encode_tool_result(body)
                if not supports_text_only_content(result_body):
                    result_body = _UNSUPPORTED_RESULT
                    body = None
            except (ValueError, RecursionError):
                break
            ids.add(call_id)
            result_step = step + offset
            replay_id = f"history-{turn_seq}-{result_step}"
            batch_calls.append({"id": replay_id, "type": "function", "function": {
                "name": function["name"], "arguments": function["arguments"],
            }})
            if function["name"] == "read_context_message":
                result_body = _archive_result_body(function["name"], result_body)
            elif (function["name"] == "ask_user" and isinstance(body, dict)
                    and body.get("status") == "question" and body.get("call_id") == call_id):
                result_body = encode_tool_result({**body, "call_id": replay_id})
            batch_results.append({"role": "tool", "tool_call_id": replay_id, "content": result_body,
                                  "id": f"trajectory:{turn_seq}:{result_step}", "historical_tool": True,
                                  "context_position": (turn_seq, result_step),
                                  "trajectory_position": (turn_id, result_step), "trajectory_round": batch.get("model_turn"),
                                  "observation_proof": result.get("observation_proof"),
                                  "observation_connection": result.get("observation_connection"),
                                  "trajectory_tool": function["name"]})
        else:
            next_step = step + 1 + len(calls)
            messages.append({"role": "assistant", "content": content, "tool_calls": batch_calls,
                             "id": f"trajectory:{turn_seq}:{step}", "historical_tool": True,
                             "historical_turn_seq": turn_seq, "context_position": (turn_seq, step)})
            messages.extend(batch_results)
    return messages


def disambiguate_replay(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Remap history against any current wire IDs, without changing their identity."""
    occupied = {call["id"] for message in messages if not message.get("historical_tool")
                for call in message.get("tool_calls", ())}
    replacements: dict[str, tuple[str, str]] = {}
    view = []
    for message in messages:
        if message.get("historical_tool"):
            message = dict(message)
            if calls := message.get("tool_calls"):
                for call in calls:
                    original = candidate = call["id"]
                    while candidate in occupied:
                        candidate = "h-" + candidate
                    replacements[original] = candidate, call["function"]["name"]
                    occupied.add(candidate)
                message["tool_calls"] = [{**call, "id": replacements[call["id"]][0]} for call in calls]
            else:
                original = message["tool_call_id"]
                candidate, tool = replacements[original]
                message["tool_call_id"] = candidate
                if candidate != original and tool == "ask_user":
                    try:
                        receipt = json.loads(message["content"])
                    except (ValueError, RecursionError):
                        receipt = None  # The request may carry a plain-text placeholder.
                    if (isinstance(receipt, dict) and receipt.get("status") == "question"
                            and receipt.get("call_id") == original):
                        message["content"] = encode_tool_result({**receipt, "call_id": candidate})
        view.append(message)
    return view
