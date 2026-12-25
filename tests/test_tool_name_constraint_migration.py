from pathlib import Path

import pytest

from faultlens.tool_registry import AgentTool, ToolRegistry, ToolSet, validate_tool_call

ROOT = Path(__file__).resolve().parents[1]


def schema(name):
    return {"type": "function", "function": {"name": name, "parameters": {"type": "object"}}}


def test_toolset_rejects_unknown_registry_declaration_and_out_of_set_calls():
    registry = ToolRegistry([
        AgentTool("registered", schema("registered"), lambda **_: None),
        AgentTool("other", schema("other"), lambda **_: None),
    ])
    allowed = ToolSet("restricted", frozenset({"registered"}))
    allowed.validate(registry)
    assert validate_tool_call(registry, allowed, "registered", {}) is registry.get("registered")
    with pytest.raises(ValueError, match="unknown tools"):
        ToolSet("invalid", frozenset({"unregistered"})).validate(registry)
    with pytest.raises(ValueError, match="outside ToolSet"):
        validate_tool_call(registry, allowed, "other", {})
    with pytest.raises(ValueError, match="outside ToolSet"):
        validate_tool_call(registry, allowed, "unregistered", {})


def test_latest_migration_removes_only_tool_name_check_and_is_registered():
    migration = ROOT / "migrations" / "031_remove_tool_name_check.sql"
    assert migration.is_file()
    sql = migration.read_text(encoding="utf-8").lower()
    assert "drop constraint investigation_tool_calls_tool_name_check" in sql
    assert "add constraint" not in sql
    assert "update faultlens_schema_version set version=31" in sql
    migrate_source = (ROOT / "src" / "faultlens" / "migrate.py").read_text(encoding="utf-8")
    assert "31" in migrate_source
    assert '"031_remove_tool_name_check.sql"' in migrate_source
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert '"migrations/031_remove_tool_name_check.sql"' in pyproject


def test_lifecycle_migration_is_the_next_registered_schema_version():
    migration = ROOT / "migrations" / "032_tool_call_lifecycle.sql"
    assert migration.is_file()
    sql = migration.read_text(encoding="utf-8").lower()
    assert "investigation_tool_lifecycle" in sql
    assert "'pending','running','completed','failed','unknown'" in sql
    migrate_source = (ROOT / "src" / "faultlens" / "migrate.py").read_text(encoding="utf-8")
    assert '"032_tool_call_lifecycle.sql"' in migrate_source
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert '"migrations/032_tool_call_lifecycle.sql"' in pyproject
    assert "from investigations" in sql
    assert "pending_tool_call is not null" in sql
    assert "jsonb_array_elements" in sql
    assert "on conflict (investigation_id, model_round, call_id) do nothing" in sql
