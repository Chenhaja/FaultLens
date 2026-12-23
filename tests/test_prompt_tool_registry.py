from faultlens.prompt import (
    CORE_SYSTEM_PROMPT,
    INVESTIGATION_SYSTEM_PROMPT,
    assemble_prompt,
    narrow_toolset_for_report,
)
from faultlens.tool_registry import (
    AgentTool, ToolRegistry, ToolSet, validate_tool_call,
    CHAT_TOOLSET, INVESTIGATION_TOOLSET, RCA_EVAL_TOOLSET, toolset_for_schemas,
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


def test_flow_toolsets_are_explicit_and_registration_does_not_expand_them():
    registry = ToolRegistry([AgentTool(name, schema(name), lambda **_: None) for name in
                             ("create_investigation", "prometheus_query", "describe_case")])
    assert CHAT_TOOLSET.tool_names == frozenset({"create_investigation"})
    assert "prometheus_query" in INVESTIGATION_TOOLSET.tool_names
    assert "describe_case" in RCA_EVAL_TOOLSET.tool_names
    assert CHAT_TOOLSET.schemas(registry) == [schema("create_investigation")]


def test_active_toolset_is_built_from_flow_configuration_and_checked_against_registry():
    registry = ToolRegistry([
        AgentTool(name, schema(name), lambda **_: None)
        for name in ("create_investigation", "read_context_message", "describe_case")
    ])
    configured = [schema("create_investigation"), schema("read_context_message")]
    active = toolset_for_schemas("chat", configured)
    active.validate(registry)
    assert active.tool_names == frozenset({"create_investigation", "read_context_message"})
    assert "describe_case" not in active.tool_names


def test_worker_registry_aggregates_real_declarations_with_callable_entries():
    from faultlens.worker import _worker_tool_registry

    registry = _worker_tool_registry()
    assert registry.names() == frozenset({
        "create_investigation", "ask_user", "submit_service_mapping", "submit_report",
        "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
        "loki_discover", "loki_query_logs", "loki_query_stats", "loki_read_evidence",
        "tempo_discover", "tempo_search", "tempo_read_trace", "tempo_read_evidence",
        "tcp_tls_check", "http_health_check", "read_context_message",
        "describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary", "call_graph",
    })
    assert all(callable(declaration.executor) for declaration in registry.declarations())
    assert all(declaration.schema["function"]["name"] == declaration.name
               for declaration in registry.declarations())


def test_validation_rejects_schema_invalid_arguments_before_executor():
    called = []
    declared = {
        "type": "function", "function": {"name": "allowed", "parameters": {
            "type": "object", "properties": {
                "count": {"type": "integer", "minimum": 1},
                "mode": {"type": "string", "enum": ["safe", "fast"]},
            }, "required": ["count", "mode"], "additionalProperties": False,
        }},
    }
    registry = ToolRegistry([AgentTool("allowed", declared, lambda **_: called.append(1))])
    toolset = ToolSet("limited", frozenset({"allowed"}))
    assert validate_tool_call(registry, toolset, "allowed", {"count": 2, "mode": "safe"})
    for arguments in ({"count": 0, "mode": "safe"}, {"count": 2, "mode": "unsafe"},
                      {"count": 2, "mode": "safe", "extra": True}, {"mode": "safe"}):
        try:
            validate_tool_call(registry, toolset, "allowed", arguments)
        except ValueError:
            pass
        else:
            raise AssertionError(f"schema-invalid arguments were accepted: {arguments}")
    assert called == []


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
