"""Model-visible request preparation for the existing conversation path."""
from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Awaitable, Callable, Protocol

from faultlens.config import Settings
from faultlens.context.manager import prepare_context, protocol_messages
from faultlens.model import ModelFailure, build_request_payload, validate_response
from faultlens.persistence.contracts.conversation_repository import ConversationHistory
from faultlens.prompt import (
    REQUEST_CONTEXT_TYPE, referenced_reports, render_production_request, request_context_message, runtime_item,
)
from faultlens.safety import SensitiveFailure, SensitivePolicy


Summarize = Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any] | None]]
_MAPPING_GUIDANCE = {"role": "system", "content": (
    "Treat verified_service_mappings as historical identifiers, not current observations, "
    "deployment scope, or permission to query."
)}


@dataclass(slots=True)
class PreparedConversation:
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    summary: dict[str, Any] | None
    sensitive_processed: bool


class ConversationContextPreparer(Protocol):
    async def prepare(self, history: ConversationHistory, summarize: Summarize) -> PreparedConversation: ...


@dataclass(slots=True)
class ConversationContextPreparerAdapter:
    settings: Settings
    policy: SensitivePolicy
    tool_schemas: Callable[[], list[dict[str, Any]]]
    load_service_mappings: Callable[[], Awaitable[list[dict[str, Any]]]] | None = None

    async def prepare(self, history: ConversationHistory, summarize: Summarize) -> PreparedConversation:
        messages, input_count = self.policy.process(history.messages)
        reference_data: list[dict[str, Any]] = []
        if history.referenced_reports:
            safe_reports, reference_count = self.policy.process(history.referenced_reports)
            reference_data.append(referenced_reports(safe_reports))
            input_count += reference_count
        running = history.running_investigation
        request_data = list(reference_data)
        if running is not None:
            # Historical references are data, never old checkpoint protocol,
            # tool configuration or authorization for this Turn.
            material, material_count = self.policy.process({
                "investigation_id": str(running.investigation_id), "evidence": running.evidence,
            })
            request_data.append(runtime_item("running_investigation", "linked_turn_history", material))
            input_count += material_count
        tools = self.tool_schemas()

        def request(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return render_production_request(messages, data=request_data)

        async def summarize_context(prompt: list[dict[str, Any]]) -> dict[str, Any]:
            try:
                response = await summarize(prompt)
                safe_response, _ = self.policy.process(response)
                return validate_response(safe_response)
            except SensitiveFailure as exc:
                raise ModelFailure("sensitive_processing_failed") from exc

        safe_messages, summary = await prepare_context(
            messages, settings=self.settings, generate=summarize_context,
            saved_summary=history.saved_summary, tools=tools, render_request=request,
            anchor_message_id=str(running.source_message_id) if running is not None else None,
        )
        view = protocol_messages(request(safe_messages))
        mappings = await self.load_service_mappings() if self.load_service_mappings is not None else []
        if mappings:
            mappings, mapping_count = self.policy.process(mappings)
            enriched = self._with_service_mappings(view, mappings, tools)
            if enriched is not view:
                view = enriched
                input_count += mapping_count
        return PreparedConversation(view, tools, summary, input_count > 0)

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
            if _fits_request(self.settings, enriched, tools):
                return enriched
            size //= 2
        return view


def _fits_request(settings: Settings, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> bool:
    payload = build_request_payload(settings, messages, tools)
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return (len(encoded) <= settings.max_context
            and settings.token_counter.estimate(payload) + settings.token_reserve <= settings.max_input_tokens)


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
    if len(retained) == len(items) or _fits_request(settings, messages, tools or []):
        return messages
    return [
        *(message for message in messages[:index] if message != _MAPPING_GUIDANCE),
        request_context_message(retained), *messages[index + 1:],
    ]
