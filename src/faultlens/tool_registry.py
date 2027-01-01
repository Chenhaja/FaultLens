"""Declarative Agent Tool registry and explicit flow ToolSets.

Registration is deliberately inert: this module never performs I/O or dispatches
calls. Domain owners provide a schema and executor; callers choose a ToolSet.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Iterable, Mapping

Executor = Callable[..., Any]


class ExecutionMode(str, Enum):
    SERIAL = "serial"
    CONCURRENT = "concurrent"
    CONDITIONAL = "conditional"


@dataclass(frozen=True)
class AgentTool:
    name: str
    schema: Mapping[str, Any]
    executor: Executor
    owner: str = ""
    schema_validation: bool = True
    execution_mode: ExecutionMode = ExecutionMode.SERIAL
    display_name: str | None = None
    public_input_choices: tuple[tuple[str, tuple[str, ...]], ...] = ()

    def advertisement(self) -> Mapping[str, Any]:
        return self.schema

class ToolRegistry:
    def __init__(self, declarations: Iterable[AgentTool] = ()) -> None:
        self._tools: dict[str, AgentTool] = {}
        for declaration in declarations:
            self.register(declaration)

    def register(self, tool: AgentTool) -> None:
        if not tool.name or tool.schema.get("function", {}).get("name") != tool.name:
            raise ValueError("tool declaration name and schema do not match")
        if tool.name in self._tools:
            raise ValueError(f"duplicate tool declaration: {tool.name}")
        self._tools[tool.name] = tool

    def get(self, name: str) -> AgentTool:
        try:
            return self._tools[name]
        except KeyError as exc:
            raise ValueError(f"unknown tool: {name}") from exc

    def names(self) -> frozenset[str]:
        return frozenset(self._tools)

    def declarations(self) -> tuple[AgentTool, ...]:
        return tuple(self._tools.values())

    def schemas(self, names: Iterable[str] | None = None) -> list[Mapping[str, Any]]:
        selected = self.names() if names is None else frozenset(names)
        unknown = selected - self.names()
        if unknown:
            raise ValueError(f"unknown tools: {sorted(unknown)}")
        return [self._tools[name].advertisement() for name in self._tools if name in selected]

@dataclass(frozen=True)
class ToolSet:
    name: str
    tool_names: frozenset[str]

    def validate(self, registry: ToolRegistry) -> None:
        unknown = self.tool_names - registry.names()
        if unknown:
            raise ValueError(f"ToolSet {self.name} contains unknown tools: {sorted(unknown)}")

    def schemas(self, registry: ToolRegistry) -> list[Mapping[str, Any]]:
        self.validate(registry)
        return registry.schemas(self.tool_names)

    def contains(self, name: str) -> bool:
        return name in self.tool_names

    def require(self, name: str) -> None:
        if name not in self.tool_names:
            raise ValueError(f"tool outside ToolSet {self.name}: {name}")

def finite_json(value: Any) -> bool:
    """Reject non-JSON values recursively even when business schema repair is allowed."""
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, dict):
        return all(isinstance(key, str) and finite_json(item) for key, item in value.items())
    if isinstance(value, list):
        return all(finite_json(item) for item in value)
    return value is None or isinstance(value, (str, int, bool))


def validate_tool_call(registry: ToolRegistry, toolset: ToolSet, name: str, arguments: Any) -> AgentTool:
    toolset.require(name)
    tool = registry.get(name)
    if not isinstance(arguments, dict) or not finite_json(arguments):
        raise ValueError("tool arguments must be an object")
    _validate_finite_numbers(arguments, "arguments")
    if tool.schema_validation:
        parameters = tool.schema.get("function", {}).get("parameters", {})
        _validate_schema_value(arguments, parameters, "arguments")
    return tool


def _validate_finite_numbers(value: Any, path: str) -> None:
    if type(value) is float and not math.isfinite(value):
        raise ValueError(f"{path} must be a finite JSON number")
    if isinstance(value, dict):
        for key, item in value.items():
            _validate_finite_numbers(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _validate_finite_numbers(item, f"{path}[{index}]")


def _validate_schema_value(value: Any, schema: Mapping[str, Any], path: str) -> None:
    """Validate the JSON Schema subset used by model-facing tool declarations."""
    expected = schema.get("type")
    matches = {
        "object": lambda item: isinstance(item, dict),
        "array": lambda item: isinstance(item, list),
        "string": lambda item: isinstance(item, str),
        "integer": lambda item: type(item) is int,
        "number": lambda item: type(item) in (int, float),
        "boolean": lambda item: isinstance(item, bool),
        "null": lambda item: item is None,
    }
    if expected in matches and not matches[expected](value):
        raise ValueError(f"{path} must be {expected}")
    if "enum" in schema and value not in schema["enum"]:
        raise ValueError(f"{path} is not an allowed value")
    if isinstance(value, dict):
        properties = schema.get("properties", {})
        missing = set(schema.get("required", ())) - value.keys()
        if missing:
            raise ValueError(f"{path} is missing required properties: {sorted(missing)}")
        if schema.get("additionalProperties") is False:
            extra = value.keys() - properties.keys()
            if extra:
                raise ValueError(f"{path} has unknown properties: {sorted(extra)}")
        for key, item in value.items():
            child_schema = properties.get(key)
            if child_schema is not None:
                _validate_schema_value(item, child_schema, f"{path}.{key}")
    elif isinstance(value, list):
        item_schema = schema.get("items")
        if isinstance(item_schema, Mapping):
            for index, item in enumerate(value):
                _validate_schema_value(item, item_schema, f"{path}[{index}]")
    elif isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            raise ValueError(f"{path} is shorter than allowed")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            raise ValueError(f"{path} is longer than allowed")
    if type(value) in (int, float):
        if "minimum" in schema and value < schema["minimum"]:
            raise ValueError(f"{path} is below minimum")
        if "maximum" in schema and value > schema["maximum"]:
            raise ValueError(f"{path} exceeds maximum")
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            raise ValueError(f"{path} has too few items")
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            raise ValueError(f"{path} has too many items")

def build_registry(*declarations: AgentTool) -> ToolRegistry:
    return ToolRegistry(declarations)


def toolset_for_schemas(name: str, schemas: Iterable[Mapping[str, Any]]) -> ToolSet:
    """Select configured advertisements within the flow's explicit capability bound."""
    names = tuple(schema.get("function", {}).get("name") for schema in schemas)
    if any(not isinstance(tool_name, str) or not tool_name for tool_name in names):
        raise ValueError(f"ToolSet {name} contains a schema without a function name")
    if len(set(names)) != len(names):
        raise ValueError(f"ToolSet {name} contains duplicate tool names")
    policies = {
        "chat": CHAT_TOOLSET, "investigation": INVESTIGATION_TOOLSET,
        "legacy_investigation": LEGACY_INVESTIGATION_TOOLSET, "rcaeval": RCA_EVAL_TOOLSET,
    }
    try:
        policy = policies[name]
    except KeyError as exc:
        raise ValueError(f"unknown flow ToolSet: {name}") from exc
    for tool_name in names:
        policy.require(tool_name)
    return ToolSet(name, frozenset(names))

# Flow policy is explicit and inert.  Adding a declaration does not alter any set.
CHAT_TOOLSET = ToolSet("chat", frozenset())
CONVERSATION_TOOLSET = ToolSet("conversation", frozenset({
    "ask_user", "read_context_message", "submit_service_mapping",
    "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
    "tempo_discover", "tempo_search", "tempo_read_trace", "tempo_read_evidence",
    "loki_discover", "loki_query_logs", "loki_query_stats", "loki_read_evidence",
}))
INVESTIGATION_TOOLSET = ToolSet("investigation", frozenset({
    "prometheus_discover", "prometheus_query", "prometheus_read_evidence",
    "loki_discover", "loki_query_logs", "loki_query_stats", "loki_read_evidence",
    "tempo_discover", "tempo_search", "tempo_read_trace", "tempo_read_evidence",
    "tcp_tls_check", "http_health_check", "ask_user", "submit_service_mapping",
    "read_context_message",
}))
# Only the pre-cutover investigation job still delivers through the structured report tool.
LEGACY_INVESTIGATION_TOOLSET = ToolSet(
    "legacy_investigation", INVESTIGATION_TOOLSET.tool_names | {"submit_report"},
)
RCAEval_TOOLSET = ToolSet("rcaeval", frozenset({
    "describe_case", "list_metrics", "get_metric", "search_logs", "trace_summary", "call_graph", "submit_report",
}))
# Conventional spelling for callers that do not use the acronym's casing.
RCA_EVAL_TOOLSET = RCAEval_TOOLSET

def declaration_from_schema(schema: Mapping[str, Any], executor: Executor, *, owner: str = "") -> AgentTool:
    name = schema.get("function", {}).get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("tool schema has no function name")
    return AgentTool(name=name, schema=schema, executor=executor, owner=owner)


def build_default_registry() -> ToolRegistry:
    """Aggregate domain declarations only; registration grants no flow access."""
    from faultlens import investigations, tcp_tls, http_health, service_mappings, rcaeval_reader

    return ToolRegistry(
        declaration
        for domain in (investigations, tcp_tls, http_health, service_mappings, rcaeval_reader)
        for declaration in domain.tool_declarations()
    )
