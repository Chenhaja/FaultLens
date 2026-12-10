"""Checkpointed LangGraph boundary for one durable investigation attempt."""
from __future__ import annotations

import json
from typing import Any, Awaitable, Callable, TypedDict

from langgraph.graph import END, START, StateGraph


class InvestigationState(TypedDict, total=False):
    investigation_id: str
    job_id: int
    result: str
    messages: list[dict[str, Any]]


def tool_result_transition(
    messages: list[dict[str, Any]], agent_message: dict[str, Any], call_id: str, result: dict[str, Any]
) -> list[dict[str, Any]]:
    """Advance the worker conversation only after a tool result is committed."""
    return [
        *messages,
        agent_message,
        {"role": "tool", "tool_call_id": call_id, "content": json.dumps(result, ensure_ascii=False)},
    ]


Attempt = Callable[[InvestigationState], Awaitable[dict[str, Any]]]


def build_investigation_graph(checkpointer: Any, run_attempt: Attempt) -> Any:
    """Build a real graph with one execution node and supplied persistence."""
    graph = StateGraph(InvestigationState)

    async def execute(state: InvestigationState) -> dict[str, Any]:
        return await run_attempt(state)

    graph.add_node("execute_investigation_attempt", execute)
    graph.add_edge(START, "execute_investigation_attempt")
    graph.add_edge("execute_investigation_attempt", END)
    return graph.compile(checkpointer=checkpointer)


def execution_config(investigation_id: str) -> dict[str, dict[str, str]]:
    """Return the stable checkpoint identity for the investigation lifecycle."""
    return {"configurable": {"thread_id": f"investigation:{investigation_id}"}}
