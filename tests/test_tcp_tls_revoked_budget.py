"""Revoked approvals cannot allocate another target's TCP budget."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app
from test_recovery_http import ONCE, supervised


def tool_reply(identity: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": identity, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]}}]}


@pytest.mark.parametrize("scenario", ["host", "port", "tls", "matching_attempts", "matching_frequency"])
def test_revoked_denials_do_not_allocate_target_budget(app: Harness, scenario: str) -> None:
    """Public HTTP + PostgreSQL + native Worker, no external DNS or socket probe."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "revoked target budget", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    identifier = created.json()["id"]
    endpoint = f"/api/investigations/{identifier}/tcp-tls-authorizations"
    target = {"host": "budget-b.invalid", "port": 443, "tls": False}
    revoked_target = dict(target)
    if scenario == "host":
        revoked_target["host"] = "budget-a.invalid"
    elif scenario == "port":
        revoked_target["port"] = 8443
    elif scenario == "tls":
        revoked_target["tls"] = True
    revoked = app.client.post(endpoint, json=revoked_target)
    valid = app.client.post(endpoint, json=target)
    assert revoked.status_code == valid.status_code == 201
    assert app.client.delete(f"{endpoint}/{revoked.json()['id']}").status_code == 204
    app.replies = [
        tool_reply("valid-b", "tcp_tls_check", {"authorization_id": valid.json()["id"], **target}),
        tool_reply("wait", "ask_user", {"question": "Continue?", "missing_information_significance": "single controlled observation"}),
    ]
    observations = app.tmp / "network-boundaries"
    passed = app.tmp / "assertions-passed"
    boundary = f'''
import socket
from pathlib import Path
from uuid import UUID
from faultlens import tcp_tls, worker
SCENARIO = {scenario!r}
OBSERVATIONS = Path({str(observations)!r})
def resolve(host, port, deadline):
    with OBSERVATIONS.open("a") as stream:
        stream.write("resolve:" + host + "\\n")
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.4", port))]
def connect(record, host, tls, deadline):
    tcp_tls._remaining(deadline)
    with OBSERVATIONS.open("a") as stream:
        stream.write("connect:" + host + "\\n")
    return "connected"
tcp_tls.tcp_dns.resolve = resolve
tcp_tls._connect = connect
original_execute = tcp_tls.execute
def execute(*args, **kwargs):
    pool, investigation = args[:2]
    rejected = list(args)
    rejected[2] = UUID({revoked.json()['id']!r})
    matching = SCENARIO.startswith("matching_")
    outcomes = []
    for index in range(tcp_tls.MAX_ATTEMPTS_PER_TARGET):
        identity = dict(kwargs, call_id=f"revoked-{{index}}")
        try:
            denied = original_execute(*rejected, **identity)
        except tcp_tls.TcpTlsFailure as exc:
            assert exc.code == "authorization_required", exc.code
            outcomes.append("raised")
        else:
            assert denied["error_code"] == "authorization_required", denied
            assert original_execute(*rejected, **identity) == denied
            outcomes.append("saved")
        if SCENARIO != "matching_frequency":
            with pool.connection() as conn:
                conn.execute("UPDATE tcp_tls_checks SET created_at=created_at - interval '2 seconds' WHERE investigation_id=%s", (investigation,))
    assert not OBSERVATIONS.exists(), "revoked calls must not resolve or connect"
    # Run valid B before checking denial rows: the original bug exhausts B here.
    result = original_execute(*args, **kwargs)
    assert result["status"] == "succeeded", result
    assert original_execute(*args, **kwargs) == result
    assert outcomes == (["saved"] if matching else ["raised"]) * tcp_tls.MAX_ATTEMPTS_PER_TARGET, outcomes
    with pool.connection() as conn:
        rows = conn.execute("SELECT authorization_id,host,port,arguments,result FROM tcp_tls_checks WHERE investigation_id=%s", (investigation,)).fetchall()
    assert len(rows) == (4 if matching else 1), rows
    for row in rows:
        assert row["host"] == "budget-b.invalid" and row["port"] == 443 and row["arguments"]["tls"] is False, row
    Path({str(passed)!r}).touch()
    return result
def checked_execute(*args, **kwargs):
    try:
        return execute(*args, **kwargs)
    except Exception:
        import traceback
        traceback.print_exc()
        raise
tcp_tls.execute = checked_execute
worker.main()
'''
    process = supervised(app, ONCE + boundary)
    assert process.wait(timeout=30) == 0, app.log_text()
    detail = app.client.get(f"/api/investigations/{identifier}").json()
    assert passed.exists(), (detail["tool_calls"], app.log_text())
    assert detail["status"] == "waiting_user", detail
    checks = [check for check in app.client.get(endpoint).json()["checks"] if check["status"] is not None]
    matching = scenario.startswith("matching_")
    assert len(checks) == (4 if matching else 1), checks
    assert sum(check["status"] == "succeeded" for check in checks) == 1
    assert sum(check["result"].get("error_code") == "authorization_required" for check in checks) == (3 if matching else 0)
    assert observations.read_text().splitlines() == ["resolve:budget-b.invalid", "connect:budget-b.invalid"]
    assert len(detail["evidence"]) == len(detail["tool_calls"]) == 1
    assert len(app.calls) == 2 and not app.reply_overflow
