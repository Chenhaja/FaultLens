import asyncio

import pytest

from faultlens.prompt import (
    CORE_SYSTEM_PROMPT, RCAEVAL_SYSTEM_PROMPT,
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


def test_rcaeval_prompt_is_its_own_stable_layer():
    envelope = assemble_prompt(rcaeval=True, runtime=[{"role": "user", "content": "case"}])

    assert [message["content"] for message in envelope.stable] == [
        CORE_SYSTEM_PROMPT, RCAEVAL_SYSTEM_PROMPT,
    ]
    assert "anonymous" in RCAEVAL_SYSTEM_PROMPT
    assert envelope.runtime[-1]["content"] == "case"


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


def test_rcaeval_toolset_is_exactly_case_tools_plus_report():
    from faultlens.rcaeval_reader import BENCHMARK_TOOL_NAMES

    assert RCA_EVAL_TOOLSET.tool_names == BENCHMARK_TOOL_NAMES | {"submit_report"}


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
        for name in ("ask_user", "read_context_message", "describe_case")
    ])
    configured = [schema("ask_user"), schema("read_context_message")]
    active = toolset_for_schemas("investigation", configured)
    active.validate(registry)
    assert active.tool_names == frozenset({"ask_user", "read_context_message"})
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


def test_report_delegates_argument_validation_to_recoverable_domain_validator():
    from faultlens.investigations import ReportValidationError, SUBMIT_REPORT_TOOL, validate_report

    registry = ToolRegistry([
        AgentTool("submit_report", SUBMIT_REPORT_TOOL, lambda **_: None,
                  owner="investigations", schema_validation=False),
    ])
    toolset = ToolSet("investigation", frozenset({"submit_report"}))
    # Missing fields and malformed field values are intentionally left for
    # investigations.validate_report so the worker can enter its repair path.
    assert validate_tool_call(registry, toolset, "submit_report", {"certainty": []})
    try:
        validate_report({
            "coverage": "coverage", "certainty": [], "conclusion": "conclusion",
            "evidence": [], "alternatives": ["alternative"], "gaps": ["gap"],
            "recommendations": ["recommendation"], "risks": ["risk"],
            "recovery_status": "unknown",
        }, set())
    except ReportValidationError as error:
        assert (error.reason, error.field) == ("invalid_enum", "certainty")
    else:
        raise AssertionError("domain report validation did not reject malformed report")


def test_non_finite_numbers_are_rejected_even_when_schema_validation_is_domain_owned():
    registry = ToolRegistry([
        AgentTool("submit_report", schema("submit_report"), lambda **_: None,
                  schema_validation=False),
    ])
    toolset = ToolSet("investigation", frozenset({"submit_report"}))
    for arguments in ({"value": float("nan")}, {"nested": [float("inf")]}, {"value": float("-inf")}):
        try:
            validate_tool_call(registry, toolset, "submit_report", arguments)
        except ValueError:
            pass
        else:
            raise AssertionError("non-finite JSON number was accepted")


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


@pytest.mark.parametrize("flow, permitted", [
    ("chat", "create_investigation"),
    ("investigation", "read_context_message"),
    ("rcaeval", "describe_case"),
])
def test_configured_flow_cannot_expose_a_newly_registered_tool(flow, permitted):
    calls = []
    registry = ToolRegistry([
        AgentTool(name, schema(name), lambda **_: calls.append(name))
        for name in (permitted, "new_domain_tool")
    ])
    active = toolset_for_schemas(flow, [schema(permitted)])
    assert active.schemas(registry) == [schema(permitted)]
    registry.get("new_domain_tool")
    with pytest.raises(ValueError, match="outside ToolSet"):
        toolset_for_schemas(flow, [schema(permitted), schema("new_domain_tool")])
    with pytest.raises(ValueError, match="outside ToolSet"):
        validate_tool_call(registry, active, "new_domain_tool", {})
    assert calls == []


def test_owning_domains_publish_schemas_and_real_execution_entries():
    from faultlens import investigations, tcp_tls, http_health, service_mappings, rcaeval_reader
    from faultlens.context import READ_CONTEXT_TOOL

    expected = {
        investigations: {
            "create_investigation": (investigations.CREATE_INVESTIGATION_TOOL, investigations.handoff),
            "ask_user": (investigations.ASK_USER_TOOL, investigations.wait_for_user),
            "submit_report": (investigations.SUBMIT_REPORT_TOOL, investigations.complete),
            "read_context_message": (READ_CONTEXT_TOOL, investigations.read_context_original),
            **{item["function"]["name"]: (item, investigations.execute_prometheus_tool)
               for item in investigations.PROMETHEUS_TOOLS},
            **{item["function"]["name"]: (item, investigations.execute_loki_tool)
               for item in investigations.LOKI_TOOLS},
            **{item["function"]["name"]: (item, investigations.execute_tempo_tool)
               for item in investigations.TEMPO_TOOLS},
        },
        tcp_tls: {"tcp_tls_check": (tcp_tls.TCP_TLS_TOOL, tcp_tls.execute)},
        http_health: {"http_health_check": (http_health.HTTP_HEALTH_TOOL, http_health.execute)},
        service_mappings: {"submit_service_mapping": (
            service_mappings.SUBMIT_SERVICE_MAPPING_TOOL, service_mappings.append_mapping)},
        rcaeval_reader: {item["function"]["name"]: (item, rcaeval_reader.CaseReader.dispatch)
                         for item in rcaeval_reader.BENCHMARK_TOOLS},
    }
    from faultlens.tool_registry import build_default_registry
    registry = build_default_registry()
    for domain, tools in expected.items():
        declarations = {item.name: item for item in domain.tool_declarations()}
        assert declarations.keys() == tools.keys()
        for name, (advertisement, executor) in tools.items():
            declaration = declarations[name]
            assert declaration.schema is advertisement
            assert declaration.executor is executor
            assert declaration.owner == domain.__name__.rsplit(".", 1)[-1]
            assert registry.get(name) == declaration
    assert not registry.get("submit_report").schema_validation
    assert all(declaration.execution_mode.value in {"serial", "concurrent"}
               for declaration in registry.declarations())
    assert registry.get("prometheus_query").execution_mode.value == "concurrent"
    assert registry.get("submit_report").execution_mode.value == "serial"
    for flow in (CHAT_TOOLSET, INVESTIGATION_TOOLSET, RCA_EVAL_TOOLSET):
        flow.validate(registry)


def test_aggregation_resolves_public_domain_executor_without_invoking_it(monkeypatch):
    from faultlens import investigations, service_mappings, tcp_tls
    from faultlens.tool_registry import build_default_registry

    def instrumented_executor(*args, **kwargs):
        raise AssertionError("registration and advertisement must not execute tools")

    monkeypatch.setattr(investigations, "execute_prometheus_tool", instrumented_executor)
    registry = build_default_registry()
    assert registry.get("prometheus_query").executor is instrumented_executor
    assert INVESTIGATION_TOOLSET.schemas(registry)
    assert investigations.TCP_TLS_TOOL is tcp_tls.TCP_TLS_TOOL
    assert investigations.SUBMIT_SERVICE_MAPPING_TOOL is service_mappings.SUBMIT_SERVICE_MAPPING_TOOL


def test_live_pipeline_invokes_declared_domain_executor(monkeypatch):
    from faultlens import worker

    calls = []

    def executor(*args, **kwargs):
        calls.append((args, kwargs))
        return {"status": "completed", "evidence_ids": ["evidence-1"]}

    monkeypatch.setattr(worker.investigations, "execute_prometheus_tool", executor)
    registry = worker._worker_tool_registry()
    toolset = ToolSet("investigation", frozenset({"prometheus_query"}))
    call = worker.ToolCall("call-1", "prometheus_query", {"query": "up", "mode": "instant"})
    result = asyncio.run(worker._execute_investigation_tool(
        call, registry, toolset, object(), object(), object(), object(),
        model_round=1, observations_allowed=True,
    ))

    assert result["evidence_ids"] == ["evidence-1"]
    assert calls and calls[0][1]["model_round"] == 1


def test_live_pipeline_rejects_tool_outside_selected_set_before_executor(monkeypatch):
    from faultlens import worker

    called = []
    monkeypatch.setattr(worker.investigations, "execute_prometheus_tool", lambda *args, **kwargs: called.append(1))
    registry = worker._worker_tool_registry()
    call = worker.ToolCall("call-1", "prometheus_query", {"query": "up", "mode": "instant"})

    with pytest.raises(ValueError, match="outside ToolSet"):
        asyncio.run(worker._execute_investigation_tool(
            call, registry, ToolSet("investigation", frozenset({"ask_user"})),
            object(), object(), object(), object(), model_round=1,
            observations_allowed=True,
        ))
    assert called == []


def test_unknown_registry_tools_are_rejected_even_if_the_selected_set_names_them():
    registry = ToolRegistry()
    selected = ToolSet("custom-selection", frozenset({"missing"}))
    with pytest.raises(ValueError, match="unknown tool"):
        validate_tool_call(registry, selected, "missing", {})
