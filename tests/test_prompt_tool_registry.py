from faultlens.prompt import (
    CORE_SYSTEM_PROMPT,
    INVESTIGATION_SYSTEM_PROMPT,
    assemble_prompt,
    narrow_toolset_for_report,
)
from faultlens.tool_registry import AgentTool, ToolRegistry, ToolSet, validate_tool_call


def schema(name):
    return {"type": "function", "function": {"name": name, "parameters": {"type": "object"}}}


def test_core_prompt_is_stable_and_investigation_is_layered():
    chat = assemble_prompt(runtime=[{"role": "user", "content": "hello"}]).messages()
    investigation = assemble_prompt(investigation=True, runtime=[{"role": "user", "content": "look"}]).messages()
    assert chat[0]["content"] == CORE_SYSTEM_PROMPT
    assert investigation[0]["content"] == CORE_SYSTEM_PROMPT
    assert investigation[1]["role"] == "system"
    assert investigation[-1]["role"] == "user"


def test_runtime_facts_remain_separate_from_stable_layers():
    runtime = [
        {"role": "system", "content": "authorization snapshot"},
        {"role": "user", "content": "investigation context"},
    ]
    envelope = assemble_prompt(investigation=True, runtime=runtime)

    assert [message["content"] for message in envelope.stable] == [
        CORE_SYSTEM_PROMPT,
        INVESTIGATION_SYSTEM_PROMPT,
    ]
    assert list(envelope.runtime) == runtime
    assert envelope.messages() == [*envelope.stable, *runtime]


def test_report_only_uses_stable_report_layer_and_narrows_tools():
    tools = [schema("query"), schema("submit_report")]
    envelope = assemble_prompt(investigation=True, report_only=True, runtime=[
        {"role": "system", "content": "existing evidence"},
    ])

    assert [message["content"] for message in envelope.stable] == [
        CORE_SYSTEM_PROMPT,
        INVESTIGATION_SYSTEM_PROMPT,
    ]
    assert "report mode:" not in " ".join(
        message["content"].lower() for message in envelope.stable
    )
    assert "emergency" not in " ".join(
        message["content"].lower() for message in envelope.stable
    )
    assert "budget" not in " ".join(
        message["content"].lower() for message in envelope.stable
    )
    assert envelope.runtime == ({"role": "system", "content": "existing evidence"},)
    assert [tool["function"]["name"] for tool in narrow_toolset_for_report(tools)] == [
        "submit_report"
    ]
    assert [tool["function"]["name"] for tool in tools] == ["query", "submit_report"]


def test_report_only_without_investigation_keeps_core_only():
    envelope = assemble_prompt(report_only=True)
    assert [message["content"] for message in envelope.stable] == [CORE_SYSTEM_PROMPT]


def test_registry_is_declarative_and_toolset_gates_calls():
    called = []
    registry = ToolRegistry([AgentTool("allowed", schema("allowed"), lambda **_: called.append(1))])
    toolset = ToolSet("only-allowed", frozenset({"allowed"}))
    assert registry.names() == frozenset({"allowed"})
    assert validate_tool_call(registry, toolset, "allowed", {})
    try:
        validate_tool_call(registry, toolset, "other", {})
    except ValueError:
        pass
    else:
        raise AssertionError("out-of-set tool call was accepted")
    assert called == []
