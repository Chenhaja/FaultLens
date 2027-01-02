"""Request-only compaction for the native Session path."""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from hashlib import sha256
import json
from typing import Any

from faultlens.model import ModelFailure


REMOVED_TOOL_OUTPUT = "[此工具调用的输出已被移除，以便适应上下文窗口。如果仍然需要该输出，请重新调用此工具。]"
# Reserved mainline coordinates cannot collide with nonnegative tool steps.
USER_STEP = -2
FINAL_STEP = -1
SESSION_COMPACTION_KIND = "session_compaction_v1"
_EMPTY_DIGEST = "0" * 64

Position = tuple[int, int]
Messages = list[dict[str, Any]]
CheckRequest = Callable[[Messages, list[dict[str, Any]] | None], None]
Summarize = Callable[[Messages], Awaitable[dict[str, Any]]]


def _position(value: Any) -> Position | None:
    if (isinstance(value, (list, tuple)) and len(value) == 2
            and type(value[0]) is int and value[0] > 0 and type(value[1]) is int):
        return value[0], value[1]
    return None


def _tool_position(message: dict[str, Any]) -> Position | None:
    if message.get("role") == "tool":
        position = _position(message.get("context_position"))
        if position is not None and position[1] >= 0:
            return position
    return None


def _masked(message: dict[str, Any]) -> dict[str, Any]:
    # Never carry provenance past the request projection that hid its source.
    return {**message, "content": REMOVED_TOOL_OUTPUT, "observation_proof": None}


def _material(message: dict[str, Any]) -> dict[str, Any]:
    material: dict[str, Any] = {key: message[key] for key in ("context_position", "id", "role", "content", "tool_calls", "tool_call_id")
                if key in message}
    position = _position(message.get("context_position"))
    if position is not None and position[1] == FINAL_STEP:
        # A dropped COMMIT acknowledgement can leave a provisional UUID only
        # in the hot Session. The formal Turn/step and prose still agree.
        material.pop("id", None)
    return material


def _extend_digest(digest: str, members: Messages) -> str:
    for message in members:
        material = _material(message)
        if message.get("historical_tool"):
            material["observation_connection"] = message.get("observation_connection")
        data = json.dumps(material, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = sha256((digest + data).encode("utf-8")).hexdigest()
    return digest


@dataclass(frozen=True, slots=True)
class SessionSummary:
    through_turn: int
    source_digest: str
    content: str


@dataclass(slots=True)
class SessionCompaction:
    """Decisions on a single Turn's copy, published only at formal delivery."""

    removed: set[Position] = field(default_factory=set)
    summary: SessionSummary | None = None
    _summary_attempts: set[bytes] = field(default_factory=set, init=False, repr=False)

    @classmethod
    def load(cls, state: dict[str, Any] | None, history: Messages, *, trusted: bool = False) -> SessionCompaction:
        if not isinstance(state, dict) or state.get("kind") != SESSION_COMPACTION_KIND:
            return cls()
        positions = state.get("removed")
        removed = ({position for value in positions if (position := _position(value)) is not None and position[1] >= 0}
                   if isinstance(positions, list) else set())
        saved = state.get("summary")
        if not isinstance(saved, dict):
            return cls(removed)
        through = _position(saved.get("through"))
        digest, content = saved.get("source_digest"), saved.get("content")
        if through is None or through[1] != FINAL_STEP or not isinstance(digest, str) or not isinstance(content, str):
            return cls(removed)
        summary = SessionSummary(through[0], digest, content)
        if not trusted:
            covered = [message for message in history if _covered(message, summary)]
            covered = [_masked(message) if _tool_position(message) in removed else message for message in covered]
            # A later successful save may carry a hot summary of an earlier
            # unsaved result. Missing or newly ineligible sources invalidate it.
            if not covered or _extend_digest(_EMPTY_DIGEST, covered) != summary.source_digest:
                return cls(removed)
        return cls(removed, summary)

    def record(self) -> dict[str, Any] | None:
        if not self.removed and self.summary is None:
            return None
        # Positions inside a summarized prefix remain recorded in case a
        # subsequent cold load cannot prove the summary's sources.
        value: dict[str, Any] = {"kind": SESSION_COMPACTION_KIND, "removed": [list(position) for position in sorted(self.removed)]}
        if self.summary is not None:
            value["summary"] = {
                "through": [self.summary.through_turn, FINAL_STEP], "source_digest": self.summary.source_digest,
                "content": self.summary.content,
            }
        return value

    def covers(self, turn_seq: int) -> bool:
        return self.summary is not None and turn_seq <= self.summary.through_turn

    async def prepare_request(
        self, messages: Messages, tools: list[dict[str, Any]] | None, *, check: CheckRequest,
        render_summary: Callable[[Messages, SessionSummary | None], Messages], summarize: Summarize,
        tool_tokens: Callable[[str], int],
    ) -> Messages:
        """Fit the exact wire request, without editing ReAct's messages or archive."""
        view = [_masked(message) if _tool_position(message) in self.removed else message
                for message in messages if not _covered(message, self.summary) or message.get("context_current")]
        summary = self.summary
        try:
            return _checked(render_summary(view, summary), tools, check)
        except ModelFailure as exc:
            _require_limit(exc)

        # Remove only bodies that save capacity, oldest first. Keep their
        # envelope, call IDs and result order intact.
        placeholder_bytes = len(REMOVED_TOOL_OUTPUT.encode("utf-8"))
        placeholder_tokens = tool_tokens(REMOVED_TOOL_OUTPUT)
        for index, message in enumerate(view):
            position = _tool_position(message)
            if position is None or position in self.removed:
                continue
            content = message["content"]
            if len(content.encode("utf-8")) <= placeholder_bytes and tool_tokens(content) <= placeholder_tokens:
                continue
            view[index] = _masked(message)
            self.removed.add(position)
            try:
                return _checked(render_summary(view, summary), tools, check)
            except ModelFailure as exc:
                _require_limit(exc)

        # If even the protected request cannot fit, no summary call could help.
        _checked(render_summary([message for message in view if not _old(message)], None), tools, check)
        retired = await _summarize_prefix(view, summary, check, summarize, self._summary_attempts)
        if retired is not None:
            remaining = [message for message in view if not _covered(message, retired)]
            try:
                request = _checked(render_summary(remaining, retired), tools, check)
            except ModelFailure as exc:
                _require_limit(exc)
            else:
                self.summary = retired
                return request
        else:
            remaining, retired = view, summary

        # Evict complete older batches before touching any unrepresented
        # dialogue. The current input and current batch envelopes are pinned.
        for candidate in _trim(remaining):
            try:
                request = _checked(render_summary(candidate, retired), tools, check)
            except ModelFailure as exc:
                _require_limit(exc)
            else:
                if retired is not None:
                    self.summary = retired
                return request
        protected = [message for message in remaining if not _old(message)]
        # A summary that itself cannot fit is not adopted, but old records
        # should not force an otherwise admissible current request to fail.
        return _checked(render_summary(protected, None), tools, check)


def _checked(messages: Messages, tools: list[dict[str, Any]] | None, check: CheckRequest) -> Messages:
    check(messages, tools)
    return messages


def _require_limit(exc: ModelFailure) -> None:
    if exc.code not in {"input_token_limit", "context_limit"}:
        raise exc


def _old(message: dict[str, Any]) -> bool:
    return bool(message.get("historical_tool") or message.get("context_old")) and not message.get("context_current")


def _covered(message: dict[str, Any], summary: SessionSummary | None) -> bool:
    position = _position(message.get("context_position"))
    return position is not None and summary is not None and position[0] <= summary.through_turn


def _summary_prompt(previous: SessionSummary | None, prefix: Messages) -> Messages:
    content = (
        "Summarize the older conversation and tool trajectory below. Keep user corrections, uncertainty, "
        "and the distinction between user statements, observations, and judgments. Removed outputs are "
        "unavailable; never infer their contents. Do not include reasoning or write a report. "
    ) + json.dumps({"previous_summary": previous.content if previous else None,
                    "history": [_material(message) for message in prefix]}, ensure_ascii=False, separators=(",", ":"))
    return [{"role": "user", "content": content}]


async def _summarize_prefix(
    view: Messages, previous: SessionSummary | None, check: CheckRequest, summarize: Summarize, attempted: set[bytes],
) -> SessionSummary | None:
    # Prefix ends are whole Turns; legacy dialogue without a Turn coordinate
    # remains independently eligible for request-only trimming.
    prefix: Messages = []
    protected = next((position[0] for message in view if message.get("context_current")
                      and (position := _position(message.get("context_position"))) is not None), None)
    ends: dict[int, int] = {}
    for message in view:
        position = _position(message.get("context_position"))
        if position is None:
            continue
        if not _old(message) or (protected is not None and position[0] >= protected):
            break
        prefix.append(message)
        ends[position[0]] = len(prefix)
    choices = list(ends.items())
    lo, hi = 0, len(choices)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        try:
            check(_summary_prompt(previous, prefix[:choices[mid - 1][1]]), [])
        except ModelFailure as exc:
            _require_limit(exc)
            hi = mid - 1
        else:
            lo = mid
    if not lo:
        return None
    turn_seq, end = choices[lo - 1]
    material = prefix[:end]
    prompt = _summary_prompt(previous, material)
    # The exact projected input is stable across subsequent ReAct requests
    # even when new current-Turn tool results change the normal model view.
    key = sha256(prompt[0]["content"].encode("utf-8")).digest()
    if key in attempted:
        return None
    attempted.add(key)
    try:
        response = await summarize(prompt)
        content = response["choices"][0]["message"]["content"]
    except ModelFailure as exc:
        if exc.code == "context_cancelled":
            raise
        return None  # No retry; proceed to the old-history trimming stages.
    if not isinstance(content, str) or not content.strip():
        return None
    return SessionSummary(turn_seq, _extend_digest(previous.source_digest if previous else _EMPTY_DIGEST, material), content)


def _trim(messages: Messages) -> Iterator[Messages]:
    batches: list[list[int]] = []
    mainline: list[list[int]] = []
    for index, message in enumerate(messages):
        if not _old(message):
            continue
        if message.get("historical_tool"):
            if message.get("tool_calls"):
                batches.append([index])
            elif batches:
                batches[-1].append(index)
        else:
            mainline.append([index])
    dropped: set[int] = set()
    for group in (*batches, *mainline):
        dropped.update(group)
        yield [message for index, message in enumerate(messages) if index not in dropped]
