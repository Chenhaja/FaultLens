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


def test_only_running_active_investigation_is_continuation_context() -> None:
    class Connection:
        def execute(self, query, params):
            assert "status='running'" in query
            return self.row

    from faultlens.investigation_view import _running_investigation

    conn = Connection()
    conn.row = {"id": uuid4(), "status": "running"}
    assert _running_investigation(conn, uuid4()) == conn.row

    conn.row = None
    assert _running_investigation(conn, uuid4()) is None
