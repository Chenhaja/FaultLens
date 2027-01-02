"""Provider independent projection of persisted conversation Turns."""
from __future__ import annotations

from typing import Any

from faultlens.context.input_note import RETRY_CONTINUATION, render_input_note
from faultlens.context.session_compaction import FINAL_STEP, USER_STEP
from faultlens.context.turn_trajectory import TurnTrajectory, replay_trajectory


def project_session_messages(
    segments: list[Any], legacy_messages: list[dict[str, Any]], current: Any, *,
    include_history_transcript: bool = False, native: bool = False,
) -> list[dict[str, Any]]:
    history: list[dict[str, Any]] = []
    seen: set[str] = set()
    legacy = iter(legacy_messages)
    earlier = next(legacy, None)

    def positioned(message: dict[str, Any], turn: Any, step: int) -> dict[str, Any]:
        if not native:
            return message
        return {**message, "context_position": (turn.turn_seq, step),
                "context_old": turn is not current, "context_current": turn is current}

    def append_legacy_before(seq: int) -> None:
        nonlocal earlier
        while earlier is not None and earlier["seq"] < seq:
            history.append({**earlier, "context_old": True} if native else earlier)
            earlier = next(legacy, None)

    for turn in (*segments, current):
        append_legacy_before(turn.user["seq"])
        user_id = turn.user["id"]
        if turn.include_user and user_id not in seen:
            history.append(positioned({**turn.user, "content": render_input_note(turn.user["content"], turn.input_note)},
                                      turn, USER_STEP))
            seen.add(user_id)
        elif turn is current:
            # A retry reuses the original message. Keep it at its original
            # timeline position even when compaction evicted its old segment.
            if user_id not in seen:
                history.append(positioned({**turn.user, "content": render_input_note(turn.user["content"], turn.input_note)},
                                          turn, USER_STEP))
                seen.add(user_id)
            elif native:
                for index, message in enumerate(history):
                    if message.get("id") == user_id:
                        history[index] = {**message, "context_current": True}
                        break
            if note := render_input_note("", turn.input_note):
                history.append(positioned({"role": "user", "content": note, "id": f"input-note:{turn.turn_seq}"},
                                          turn, USER_STEP))
        elif note := render_input_note("", turn.input_note):
            history.append(positioned({"role": "user", "content": note, "id": f"input-note:{turn.turn_seq}"},
                                      turn, USER_STEP))
        if turn is not current and include_history_transcript:
            history.extend(replay_trajectory(turn.turn_seq, turn.trajectory, turn_id=turn.turn_id))
        if turn.assistant is not None:
            append_legacy_before(turn.assistant["seq"])
            history.append(positioned(turn.assistant, turn, FINAL_STEP))
    if not native and history and history[-1]["role"] == "assistant":
        history.append({"role": "user", "content": RETRY_CONTINUATION, "id": f"retry:{current.turn_seq}"})
    return history
