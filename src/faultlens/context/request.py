"""Model-visible request preparation for the existing conversation path."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
import json
from typing import Any, Awaitable, Callable, Protocol

from faultlens.config import Settings
from faultlens.context.input_note import RETRY_CONTINUATION
from faultlens.context.manager import prepare_context, protocol_messages
from faultlens.context.session_compaction import FINAL_STEP, SessionCompaction, SessionSummary
from faultlens.context.turn_trajectory import scrub_replayed_history
from faultlens.model import ModelFailure, build_request_payload, validate_response
from faultlens.persistence.contracts.conversation_repository import ConversationHistory, ConversationSnapshot
from faultlens.prompt import (
    CORE_SYSTEM_PROMPT, REQUEST_CONTEXT_TYPE, referenced_reports, render_production_request,
    request_context_message, runtime_item,
)
from faultlens.safety import SensitiveFailure, SensitivePolicy


Summarize = Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any] | None]]
_MAPPING_GUIDANCE = {"role": "system", "content": (
    "Treat verified_service_mappings as historical identifiers, not current observations, "
    "deployment scope, or permission to query."
)}
_TOPOLOGY_GUIDANCE = {"role": "system", "content": (
    "Historical topology contains sampled relationships only. It is not current evidence, a verified "
    "mapping, a complete graph, or authorization to query or probe. An absent edge is unknown."
)}


@dataclass(slots=True)
class PreparedConversation:
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    summary: dict[str, Any] | None
    sensitive_processed: bool
    has_historical_topology: bool = False
    compaction: SessionCompaction | None = None


class ConversationContextPreparer(Protocol):
    async def prepare(self, history: ConversationHistory, summarize: Summarize) -> PreparedConversation: ...


class SnapshotPreparer(Protocol):
    async def capture_snapshot(self) -> ConversationSnapshot: ...
    async def prepare_session(self, history: ConversationHistory, summarize: Summarize,
                              snapshot: ConversationSnapshot) -> PreparedConversation: ...


@dataclass(slots=True)
class ConversationContextPreparerAdapter:
    settings: Settings
    policy: SensitivePolicy
    tool_schemas: Callable[[], list[dict[str, Any]]]
    load_service_mappings: Callable[[], Awaitable[list[dict[str, Any]]]] | None = None
    load_historical_topology: Callable[[], Awaitable[list[dict[str, Any]]]] | None = None
    archive_tool_history: bool = False
    _topology: list[dict[str, Any]] = field(default_factory=list, init=False)

    async def _read_historical_topology(self, *, required: bool = False) -> tuple[list[dict[str, Any]], int]:
        if self.load_historical_topology is None:
            return [], 0
        try:
            return self.policy.process(await self.load_historical_topology())
        except ModelFailure as exc:
            if required or exc.code != "conversation_snapshot_unavailable":
                raise
        except SensitiveFailure:
            if required:
                raise
        return [], 0  # Historical non-Session requests still use an optional overlay.

    def project_historical_topology(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
    ) -> list[dict[str, Any]]:
        return _project_historical_topology(self.settings, messages, tools, self._topology)

    async def capture_snapshot(self) -> ConversationSnapshot:
        mappings, _ = await self._read_service_mappings()
        topology, _ = await self._read_historical_topology(required=True)
        return ConversationSnapshot(CORE_SYSTEM_PROMPT, topology, mappings, True)

    async def _read_service_mappings(self) -> tuple[list[dict[str, Any]], int]:
        mappings = await self.load_service_mappings() if self.load_service_mappings is not None else []
        return self.policy.process(mappings)

    async def prepare(self, history: ConversationHistory, summarize: Summarize) -> PreparedConversation:
        return await self._prepare(history, summarize, None)

    async def prepare_session(self, history: ConversationHistory, summarize: Summarize,
                              snapshot: ConversationSnapshot) -> PreparedConversation:
        return await self._prepare(history, summarize, snapshot)

    async def _prepare(self, history: ConversationHistory, summarize: Summarize,
                       snapshot: ConversationSnapshot | None) -> PreparedConversation:
        messages, input_count = (scrub_replayed_history(history.messages, self.policy)
                                 if self.archive_tool_history else self.policy.process(history.messages))
        reference_data: list[dict[str, Any]] = []
        if history.referenced_reports:
            safe_reports, reference_count = self.policy.process(history.referenced_reports)
            reference_data.append(referenced_reports(safe_reports))
            input_count += reference_count
        running = history.running_investigation
        request_data = list(reference_data)
        if running is not None and not self.archive_tool_history:
            # Historical references are data, never old checkpoint protocol,
            # tool configuration or authorization for this Turn.
            material, material_count = self.policy.process({
                "investigation_id": str(running.investigation_id), "evidence": running.evidence,
            })
            request_data.append(runtime_item("running_investigation", "linked_turn_history", material))
            input_count += material_count
        tools = self.tool_schemas()

        def request(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
            rendered = render_production_request(messages, data=request_data,
                                                 append_continuation=not self.archive_tool_history)
            if snapshot is not None:
                rendered[0] = {"role": "system", "content": snapshot.system_prompt}
            return rendered

        async def summarize_context(prompt: list[dict[str, Any]]) -> dict[str, Any]:
            try:
                response = await summarize(prompt)
                safe_response, _ = self.policy.process(response)
                return validate_response(safe_response)
            except SensitiveFailure as exc:
                raise ModelFailure("sensitive_processing_failed") from exc

        compaction = None
        if self.archive_tool_history:
            safe_messages, summary = messages, None
            saved = history.saved_summary
            compaction = SessionCompaction.load(saved, messages, trusted=history.trust_compaction)
            if compaction.summary is not None:
                # Reapply policy to derived prose, not private coordinates or digest.
                safe_content, count = self.policy.process(compaction.summary.content)
                compaction.summary = replace(compaction.summary, content=safe_content)
                input_count += count
        else:
            safe_messages, summary = await prepare_context(
                messages, settings=self.settings, generate=summarize_context,
                saved_summary=history.saved_summary, tools=tools,
                render_request=lambda candidate: project_conversation_dialogue(self.settings, request(candidate), tools),
                anchor_message_id=str(running.source_message_id) if running is not None else None,
            )
        # Keep local trajectory coordinates and proof on the working copy.
        # The transport projects protocol fields only, after all request shaping.
        view = request(safe_messages)
        if not self.archive_tool_history:
            view = protocol_messages(view)
        current_mappings = snapshot.service_mappings if snapshot is not None else []
        if self.archive_tool_history:
            current_mappings = [{key: value for key, value in mapping.items() if key != "evidence_id"}
                                for mapping in current_mappings]
        mappings, mapping_count = (await self._read_service_mappings() if snapshot is None
                                   else self.policy.process(current_mappings))
        if mappings:
            enriched = self._with_service_mappings(view, mappings, tools)
            if enriched is not view:
                view = enriched
                input_count += mapping_count
        self._topology, topology_count = (await self._read_historical_topology() if snapshot is None
                                         else self.policy.process(snapshot.topology))
        return PreparedConversation(view, tools, summary, input_count + topology_count > 0,
                                    has_historical_topology=bool(self._topology), compaction=compaction)

    async def summarize_session(self, prompt: list[dict[str, Any]], summarize: Summarize) -> dict[str, Any]:
        response = await summarize(prompt)
        if response is None:
            raise ModelFailure("context_cancelled")
        try:
            safe, _ = self.policy.process(response)
            return validate_response(safe, tools_allowed=False)
        except SensitiveFailure as exc:
            raise ModelFailure("sensitive_processing_failed") from exc

    def _with_service_mappings(
        self, view: list[dict[str, Any]], mappings: list[dict[str, Any]], tools: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Use only the budget left after preparing the normal conversation."""
        index = next(i for i, message in enumerate(view) if message["role"] != "system")
        envelope = json.loads(view[index]["content"])
        size = len(mappings)
        while size:
            item = runtime_item("verified_service_mappings", "service_mapping_history", mappings[:size])
            enriched = [
                *view[:index], _MAPPING_GUIDANCE, request_context_message([*envelope["items"], item]), *view[index + 1:],
            ]
            if fits_request(self.settings, with_retry_continuation(enriched) if self.archive_tool_history else enriched, tools):
                return enriched
            size //= 2
        return view


def with_retry_continuation(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # A retry reuses its original user input, so it can end in an earlier
    # assistant reply once complete tool batches are trimmed or projected out.
    if messages and messages[-1]["role"] == "assistant" and not messages[-1].get("tool_calls"):
        return [*messages, {"role": "user", "content": RETRY_CONTINUATION}]
    return messages


def render_session_summary(messages: list[dict[str, Any]], summary: SessionSummary | None) -> list[dict[str, Any]]:
    if summary is None:
        return messages
    index = next(i for i, message in enumerate(messages) if message["role"] != "system")
    envelope = json.loads(messages[index]["content"])
    items = [*envelope["items"], runtime_item("conversation_summary", "context_compaction", {
        "content": summary.content, "through": [summary.through_turn, FINAL_STEP],
    })]
    return [*messages[:index], request_context_message(items), *messages[index + 1:]]


def project_conversation_dialogue(
    settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Adapt plain assistant dialogue for the DeepSeek thinking+tools request only.

    Conversation history contains formal prose, not provider reasoning. Supply
    the required empty protocol field without changing the transcript or touching
    the current Turn's tool-call messages, whose reasoning round-trip is separate.
    """
    if settings.thinking != "enabled" or not tools:
        return messages
    return [
        {**message, "reasoning_content": ""}
        if message["role"] == "assistant" and (message.get("historical_tool") or not message.get("tool_calls")) else message
        for message in messages
    ]


def check_request(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None) -> None:
    payload = build_request_payload(settings, protocol_messages(project_conversation_dialogue(settings, messages, tools)), tools or [])
    try:
        estimate = settings.token_counter.estimate(payload)
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (ValueError, RecursionError) as exc:
        raise ModelFailure("invalid_model_request") from exc
    if len(encoded) > settings.max_context:
        raise ModelFailure("context_limit")
    if estimate + settings.token_reserve > settings.max_input_tokens:
        raise ModelFailure("input_token_limit")


def fits_request(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> bool:
    try:
        check_request(settings, messages, tools)
    except ModelFailure:
        # Optional projections must not mask the baseline request's failure.
        return False
    return True


def _project_historical_topology(
    settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Enrich this model request only; don't retain derived history in a checkpoint."""
    if not rows:
        return messages
    index = next((i for i, message in enumerate(messages) if message["role"] != "system"), None)
    if index is None:
        return messages
    content = messages[index].get("content")
    if not isinstance(content, str) or not content.startswith('{"type":"' + REQUEST_CONTEXT_TYPE + '","version":1,"items":['):
        return messages
    envelope = json.loads(content)
    for size in range(len(rows), 0, -1):
        item = runtime_item("historical_topology", "derived_turn_topology", rows[:size])
        view = [*messages[:index], _TOPOLOGY_GUIDANCE, request_context_message([*envelope["items"], item]),
                *messages[index + 1:]]
        if fits_request(settings, view, tools or []):
            return view
    return messages


def fit_optional_service_mappings(
    settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Keep optional history only if it still fits after tool results are added.

    This is request-only: do not modify the ReAct transcript or retry a model call.
    """
    index = next((i for i, message in enumerate(messages) if message["role"] != "system"), None)
    if index is None:
        return messages
    content = messages[index].get("content")
    if not isinstance(content, str) or not content.startswith('{"type":"' + REQUEST_CONTEXT_TYPE + '","version":1,"items":['):
        return messages
    try:
        envelope = json.loads(content)
    except ValueError:
        return messages
    items = envelope.get("items")
    if not isinstance(items, list):
        return messages
    retained = [item for item in items if not isinstance(item, dict) or item.get("kind") != "verified_service_mappings"]
    if len(retained) == len(items) or fits_request(settings, messages, tools or []):
        return messages
    return [
        *(message for message in messages[:index] if message != _MAPPING_GUIDANCE),
        request_context_message(retained), *messages[index + 1:],
    ]
