"""Changing DNS answers through real HTTP, PostgreSQL and supervised Worker."""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_conversation_http import Harness, app
from test_recovery_http import ONCE, supervised


def test_same_approval_rechecks_changed_dns_before_each_connection(app: Harness) -> None:
    """Only model HTTP and DNS/connect boundaries are substitutes; policy is real."""
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS="8192", FAULTLENS_MODEL_CONTEXT_TOKENS="8320", FAULTLENS_MAX_CONTEXT_BYTES="32768", FAULTLENS_MAX_RESPONSE_BYTES="32768")
    app.start()
    created = app.client.post("/api/investigations", json={"question": "Check changing private DNS safely", "submission_id": str(uuid4())})
    assert created.status_code == 202, created.text
    identifier = created.json()["id"]
    target = {"host": "changing-dns.invalid", "port": 443, "tls": False}
    approval = app.client.post(f"/api/investigations/{identifier}/tcp-tls-authorizations", json=target)
    assert approval.status_code == 201, approval.text
    authorization_id = approval.json()["id"]

    def tool_reply(name: str, call_id: str, arguments: dict) -> dict:
        return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "content": None, "tool_calls": [{"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]}}]}

    def next_check(request: dict) -> dict:
        # Model latency legitimately clears both production 1-second intervals.
        # Do not change clocks, reservation counts, admission or network policy.
        time.sleep(1.1)
        number = len(app.calls)
        if number <= 3:
            return tool_reply("tcp_tls_check", f"dns-change-{number}", {"authorization_id": authorization_id, **target})
        assert number == 4
        return tool_reply("ask_user", "dns-changes-reviewed", {"question": "Continue after the denied DNS answer?", "missing_information_significance": "loopback is forbidden"})

    app.reply = next_check
    events = app.tmp / "dns-events.jsonl"
    process = supervised(app, ONCE + f'''
import json, socket, time
from pathlib import Path
from faultlens import tcp_tls, worker
path = Path({str(events)!r})
answers = iter(["10.23.0.4", "10.23.0.5", "127.0.0.1"])
def event(kind, address):
    with path.open("a") as stream:
        stream.write(json.dumps([kind, address]) + "\\n")
def resolve(host, port, deadline):
    assert (host, port) == ("changing-dns.invalid", 443)
    assert 0 < deadline - time.monotonic() <= 5
    address = next(answers)
    event("resolve", address)
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (address, port))]
def connect(record, host, tls, deadline):
    assert host == "changing-dns.invalid" and tls is False
    assert record[:4] == (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "")
    assert record[4] in [("10.23.0.4", 443), ("10.23.0.5", 443)]
    assert 0 < deadline - time.monotonic() <= 5
    event("connect", list(record[4]))
    return "connected"
tcp_tls.tcp_dns.resolve = resolve
tcp_tls._connect = connect
worker.main()
''')
    assert process.wait(timeout=40) == 0, app.log_text()
    assert [json.loads(line) for line in events.read_text().splitlines()] == [
        ["resolve", "10.23.0.4"], ["connect", ["10.23.0.4", 443]],
        ["resolve", "10.23.0.5"], ["connect", ["10.23.0.5", 443]],
        ["resolve", "127.0.0.1"],
    ]
    assert len(app.calls) == 4 and not app.reply_overflow
    # Repeated HTTP reads prove durable outcomes rather than in-memory returns.
    for _ in range(2):
        detail = app.client.get(f"/api/investigations/{identifier}").json()
        assert detail["status"] == "waiting_user", detail
        assert len(detail["tool_calls"]) == len(detail["evidence"]) == 3
        latest = app.client.get(f"/api/investigations/{identifier}/tcp-tls-authorizations").json()["checks"]
        assert len(latest) == 3 and {item["id"] for item in latest} == {authorization_id}
        assert sorted(item["status"] for item in latest) == ["denied", "succeeded", "succeeded"]
        denied = next(item for item in latest if item["status"] == "denied")
        assert denied["result"]["error_code"] == "network_policy_denied"
        with psycopg.connect(app.env["FAULTLENS_DATABASE_DSN"], row_factory=dict_row) as conn:
            checks = conn.execute("SELECT * FROM tcp_tls_checks WHERE investigation_id=%s ORDER BY model_round", (identifier,)).fetchall()
        assert len(checks) == 3
        assert all((later["created_at"] - earlier["created_at"]).total_seconds() >= 1 for earlier, later in zip(checks, checks[1:]))
        assert {str(check["authorization_id"]) for check in checks} == {authorization_id}
        assert [check["call_id"] for check in checks] == ["dns-change-1", "dns-change-2", "dns-change-3"]
        assert [(check["host"], check["port"]) for check in checks] == [(target["host"], 443)] * 3
        assert [check["status"] for check in checks] == ["succeeded", "succeeded", "denied"]
        assert [check["result"].get("pinned_address") for check in checks] == ["10.23.0.4", "10.23.0.5", None]
        assert checks[2]["result"]["error_code"] == "network_policy_denied"
        for call, check in zip(detail["tool_calls"], checks):
            evidence_ids = call["result"]["evidence_ids"]
            assert len(evidence_ids) == 1
            evidence = app.client.get(f"/api/investigations/{identifier}/evidence/{evidence_ids[0]}").json()
            assert evidence["value"] == {**check["result"], "evidence_ids": evidence_ids}
            assert evidence["value"]["network_view"] == "worker"
            assert evidence["value"]["observed_at"]
