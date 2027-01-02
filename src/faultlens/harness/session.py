"""Worker-local Session history; the ReAct Loop only receives a working copy."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import uuid4

from faultlens.context.input_note import render_input_note
from faultlens.context.session_compaction import FINAL_STEP, USER_STEP, SessionCompaction
from faultlens.context.turn_trajectory import TurnTrajectory, replay_trajectory
from faultlens.persistence.contracts.conversation_repository import (
    ConversationSnapshot, SavedTurn, SessionCursor, SessionLoad, TurnSegment,
)
from faultlens.react_loop import AgentRunResult, AgentRunStatus


@dataclass(slots=True)
class Session:
    cursor: SessionCursor
    segments: list[TurnSegment]
    legacy_messages: list[dict[str, Any]]
    summary: dict[str, Any] | None
    snapshot: ConversationSnapshot
    trust_compaction: bool = False

    @staticmethod
    def project(segments: list[TurnSegment], legacy_messages: list[dict[str, Any]],
                current: TurnSegment, *, include_history_transcript: bool = False,
                native: bool = False) -> list[dict[str, Any]]:
        history: list[dict[str, Any]] = []
        seen: set[str] = set()
        legacy = iter(legacy_messages)
        earlier = next(legacy, None)
        def positioned(message: dict[str, Any], turn: TurnSegment, step: int) -> dict[str, Any]:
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
            elif turn is current and native:
                # A retry uses the original message, not a second copy. Pin it
                # even if its original Turn would otherwise be summarized.
                for index, message in enumerate(history):
                    if message.get("id") == user_id:
                        history[index] = {**message, "context_current": True}
                        break
                if note := render_input_note("", turn.input_note):
                    history.append(positioned({"role": "user", "content": note, "id": f"input-note:{turn.turn_seq}"},
                                              turn, USER_STEP))
            elif note := render_input_note("", turn.input_note):
                # The receiving Turn owns the note, even when its input is
                # excluded or its original has already appeared in history.
                history.append(positioned({"role": "user", "content": note, "id": f"input-note:{turn.turn_seq}"},
                                          turn, USER_STEP))
            if turn is not current and include_history_transcript:
                history.extend(replay_trajectory(turn.turn_seq, turn.trajectory, turn_id=turn.turn_id))
            if turn.assistant is not None:
                append_legacy_before(turn.assistant["seq"])
                history.append(positioned(turn.assistant, turn, FINAL_STEP))
        if history and history[-1]["role"] == "assistant":
            # The provider needs a user-role continuation after a prior attempt's
            # safe reply. This boundary is model-only and does not duplicate U1.
            history.append(positioned({"role": "user", "content": "Retry the original user input associated with this attempt.",
                                       "id": f"retry:{current.turn_seq}"}, current, USER_STEP))
        return history

    def messages(self, current: TurnSegment, *, native: bool = False) -> list[dict[str, Any]]:
        return deepcopy(self.project(self.segments, self.legacy_messages, current, native=native,
                                     include_history_transcript=self.snapshot.include_history_transcript))


@dataclass(slots=True)
class Sessions:
    """One instance per Worker process; SQL still arbitrates ownership."""

    _entries: OrderedDict[str, Session] = field(default_factory=OrderedDict, init=False)
    _in_flight: dict[str, asyncio.Future[None]] = field(default_factory=dict, init=False)

    @asynccontextmanager
    async def turn(self, conversation_id: str) -> AsyncIterator[None]:
        # The next Turn may be claimed while the prior COMMIT is being
        # returned to the event loop. Wait locally for its cache to settle.
        while (previous := self._in_flight.get(conversation_id)) is not None:
            await asyncio.shield(previous)
        finished = asyncio.get_running_loop().create_future()
        self._in_flight[conversation_id] = finished
        try:
            yield
        finally:
            del self._in_flight[conversation_id]
            finished.set_result(None)

    def get(self, conversation_id: str) -> Session | None:
        session = self._entries.get(conversation_id)
        if session is not None:
            self._entries.move_to_end(conversation_id)
        return session

    def begin(self, loaded: SessionLoad, snapshot: ConversationSnapshot, cached: Session | None) -> Session:
        previous = cached if loaded.incremental else None
        return Session(
            loaded.cursor,
            [*(previous.segments if previous else ()), *loaded.segments],
            [*(previous.legacy_messages if previous else ()), *loaded.legacy_messages],
            previous.summary if previous and previous.trust_compaction else (
                (loaded.context.saved_summary or previous.summary) if previous else loaded.context.saved_summary
            ),
            snapshot,
            trust_compaction=bool(previous and previous.trust_compaction),
        )

    def stage(self, conversation_id: str, session: Session, current: TurnSegment,
              result: AgentRunResult, summary: dict[str, Any] | None, trajectory: TurnTrajectory | None,
              *, compaction: SessionCompaction | None = None) -> None:
        body = result.failure_notice if result.status is AgentRunStatus.FAILED else result.assistant_content
        assistant = {"id": str(uuid4()), "role": "assistant", "content": body,
                     "seq": session.cursor.message_seq + 1} if body else None
        session.segments.append(replace(current, assistant=assistant, trajectory=trajectory or []))
        if compaction is not None and (body or result.status is not AgentRunStatus.FAILED):
            session.summary = summary
            session.trust_compaction = True
            session.segments = _compact_segments(session.segments, current, compaction)
        elif compaction is None and summary is not None and result.status is not AgentRunStatus.FAILED:
            session.summary = summary
        self._entries[conversation_id] = session
        self._entries.move_to_end(conversation_id)
        if len(self._entries) > 64:
            self._entries.popitem(last=False)

    def saved(self, session: Session, saved: SavedTurn) -> None:
        assistant = {**saved.assistant, "seq": saved.message_seq} if saved.assistant is not None else None
        session.segments[-1] = replace(session.segments[-1], assistant=assistant)
        # A concurrent retirement can invalidate the loaded prefix; don't
        # acknowledge that revision using a prefix that predated it.
        session.cursor = replace(session.cursor, message_seq=saved.message_seq)

    def reject(self, conversation_id: str, session: Session) -> None:
        if self._entries.get(conversation_id) is session:
            del self._entries[conversation_id]


def _compact_segments(segments: list[TurnSegment], current: TurnSegment,
                      compaction: SessionCompaction) -> list[TurnSegment]:
    """Release hot-cache material only; formal delivery still owns the full archive."""
    retained = []
    for segment in segments:
        if compaction.covers(segment.turn_seq) and segment.user["id"] != current.user["id"]:
            continue
        trajectory = []
        for batch in segment.trajectory:
            results = []
            for result in batch["results"]:
                if (segment.turn_seq, result["step_seq"]) in compaction.removed:
                    # Keep a valid structural receipt for replay/authorization;
                    # the request projection renders the exact placeholder.
                    result = {key: value for key, value in result.items() if key != "observation_proof"}
                    result["content"] = '{"session_tool_body_removed":true}'
                results.append(result)
            trajectory.append({**batch, "results": results})
        retained.append(replace(segment, trajectory=trajectory))
    return retained
