from __future__ import annotations

from uuid import uuid4

from faultlens.investigation_view import _display_name


def test_display_name_uses_first_nonempty_report_line() -> None:
    assert _display_name("\n  ## API outage  \nDetails", "fallback") == "API outage"


def test_display_name_falls_back_to_source_message() -> None:
    assert _display_name(" \n ", "User asks why API is down") == "User asks why API is down"


def test_investigation_view_module_is_independent_from_harness_and_context_manager() -> None:
    from faultlens import investigation_view

    assert hasattr(investigation_view, "investigation_view")
    assert "harness" not in investigation_view.__dict__
    assert "context" not in investigation_view.__dict__
