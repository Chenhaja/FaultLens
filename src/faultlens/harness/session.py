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

    @staticmethod
    def project(segments: list[TurnSegment], legacy_messages: list[dict[str, Any]],
                current: TurnSegment, *, include_history_transcript: bool = False) -> list[dict[str, Any]]:
        history: list[dict[str, Any]] = []
        seen: set[str] = set()
        legacy = iter(legacy_messages)
        earlier = next(legacy, None)
        def append_legacy_before(seq: int) -> None:
            nonlocal earlier
            while earlier is not None and earlier["seq"] < seq:
                history.append(earlier)
                earlier = next(legacy, None)

        for turn in (*segments, current):
            append_legacy_before(turn.user["seq"])
            user_id = turn.user["id"]
            if turn.include_user and user_id not in seen:
                history.append({**turn.user, "content": render_input_note(turn.user["content"], turn.input_note)})
                seen.add(user_id)
            elif note := render_input_note("", turn.input_note):
                # The receiving Turn owns the note, even when its input is
                # excluded or its original has already appeared in history.
                history.append({"role": "user", "content": note, "id": f"input-note:{turn.turn_seq}"})
            if turn is not current and include_history_transcript:
                history.extend(replay_trajectory(turn.turn_seq, turn.trajectory, turn_id=turn.turn_id))
            if turn.assistant is not None:
                append_legacy_before(turn.assistant["seq"])
                history.append(turn.assistant)
        if history and history[-1]["role"] == "assistant":
            # The provider needs a user-role continuation after a prior attempt's
            # safe reply. This boundary is model-only and does not duplicate U1.
            history.append({"role": "user", "content": "Retry the original user input associated with this attempt.",
                            "id": f"retry:{current.turn_seq}"})
        return history

    def messages(self, current: TurnSegment) -> list[dict[str, Any]]:
        return deepcopy(self.project(self.segments, self.legacy_messages, current,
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
            (loaded.context.saved_summary or previous.summary) if previous else loaded.context.saved_summary,
            snapshot,
        )

    def stage(self, conversation_id: str, session: Session, current: TurnSegment,
              result: AgentRunResult, summary: dict[str, Any] | None, trajectory: TurnTrajectory | None) -> None:
        body = result.failure_notice if result.status is AgentRunStatus.FAILED else result.assistant_content
        assistant = {"id": str(uuid4()), "role": "assistant", "content": body,
                     "seq": session.cursor.message_seq + 1} if body else None
        session.segments.append(replace(current, assistant=assistant, trajectory=trajectory or []))
        if summary is not None and result.status is not AgentRunStatus.FAILED:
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
