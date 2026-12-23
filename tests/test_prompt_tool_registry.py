from faultlens.prompt import CORE_SYSTEM_PROMPT, assemble_prompt, narrow_toolset_for_report
from faultlens.tool_registry import (
    AgentTool, ToolRegistry, ToolSet, validate_tool_call,
    CHAT_TOOLSET, INVESTIGATION_TOOLSET, RCA_EVAL_TOOLSET,
)


def schema(name):
    return {"type": "function", "function": {"name": name, "parameters": {"type": "object"}}}


def test_core_prompt_is_stable_and_investigation_is_layered():
    chat = assemble_prompt(runtime=[{"role": "user", "content": "hello"}]).messages()
    investigation = assemble_prompt(investigation=True, runtime=[{"role": "user", "content": "look"}]).messages()
    assert chat[0]["content"] == CORE_SYSTEM_PROMPT
    assert investigation[0]["content"] == CORE_SYSTEM_PROMPT
    assert investigation[1]["role"] == "system"
    assert investigation[-1]["role"] == "user"


def test_report_narrowing_does_not_mutate_input():
    tools = [schema("query"), schema("submit_report")]
    assert [t["function"]["name"] for t in narrow_toolset_for_report(tools)] == ["submit_report"]
    assert len(tools) == 2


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


def test_flow_toolsets_are_explicit_and_registration_does_not_expand_them():
    registry = ToolRegistry([AgentTool(name, schema(name), lambda **_: None) for name in
                             ("create_investigation", "prometheus_query", "describe_case")])
    assert CHAT_TOOLSET.tool_names == frozenset({"create_investigation"})
    assert "prometheus_query" in INVESTIGATION_TOOLSET.tool_names
    assert "describe_case" in RCA_EVAL_TOOLSET.tool_names
    assert CHAT_TOOLSET.schemas(registry) == [schema("create_investigation")]


def test_validation_rejects_wrong_arguments_before_executor_and_unknown_registry_name():
    called = []
    registry = ToolRegistry([AgentTool("allowed", schema("allowed"), lambda **_: called.append(1))])
    toolset = ToolSet("limited", frozenset({"allowed"}))
    for name in ("missing",):
        try:
            validate_tool_call(registry, toolset, name, {})
        except ValueError:
            pass
        else:
            raise AssertionError("unknown tool was accepted")
    try:
        validate_tool_call(registry, toolset, "allowed", [])
    except ValueError:
        pass
    else:
        raise AssertionError("non-object arguments were accepted")
    assert called == []
