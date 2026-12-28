"""Model-visible request preparation for the existing conversation path."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Protocol

from faultlens.config import Settings
from faultlens.context.manager import prepare_context, protocol_messages
from faultlens.model import ModelFailure, validate_response
from faultlens.persistence.contracts.conversation_repository import ConversationHistory
from faultlens.prompt import referenced_reports, render_production_request, runtime_item
from faultlens.safety import SensitiveFailure, SensitivePolicy


Summarize = Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any] | None]]


@dataclass(slots=True)
class PreparedConversation:
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    summary: dict[str, Any] | None
    sensitive_processed: bool
    handoff_context: list[dict[str, Any]] = field(default_factory=list)


class ConversationContextPreparer(Protocol):
    async def prepare(self, history: ConversationHistory, summarize: Summarize) -> PreparedConversation: ...


@dataclass(slots=True)
class ConversationContextPreparerAdapter:
    settings: Settings
    policy: SensitivePolicy
    tool_schemas: Callable[[], list[dict[str, Any]]]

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
        return PreparedConversation(
            protocol_messages(request(safe_messages)), tools, summary, input_count > 0,
            [{"runtime_data": item} for item in reference_data] + safe_messages,
        )
