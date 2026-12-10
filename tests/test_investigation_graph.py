from __future__ import annotations

import asyncio

from langgraph.checkpoint.memory import InMemorySaver

from faultlens.investigation_graph import build_investigation_graph, execution_config


def test_investigation_runtime_is_checkpointed_and_resumes_saved_state() -> None:
    calls: list[tuple[str, int]] = []

    async def run_attempt(state: dict[str, object]) -> dict[str, object]:
        calls.append((str(state["investigation_id"]), int(state["job_id"])))
        return {"result": "saved"}

    graph = build_investigation_graph(InMemorySaver(), run_attempt)
    config = execution_config("stable-id")

    async def exercise() -> tuple[dict[str, object], object]:
        first = await graph.ainvoke({"investigation_id": "stable-id", "job_id": 8}, config)
        resumed = await graph.aget_state(config)
        return first, resumed

    first, resumed = asyncio.run(exercise())

    assert first["result"] == "saved"
    assert resumed.values["investigation_id"] == "stable-id"
    assert resumed.values["result"] == "saved"
    assert resumed.next == ()
    assert calls == [("stable-id", 8)]
