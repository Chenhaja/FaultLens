from __future__ import annotations

from legacy_handoff_fixture import seed_legacy_independent_job
from test_conversation_http import Harness, app


def test_tcp_tls_limits_metadata(app: Harness) -> None:
    """Public metadata reports the deployed TCP-only admission limits, without a probe."""
    app.start()
    investigation_id = seed_legacy_independent_job(app, "TCP limits")
    response = app.client.get(f"/api/investigations/{investigation_id}/tcp-tls-authorizations")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "checks": [],
        "limits": {
            "operational_deadline_seconds": 5,
            "max_tls_input_bytes": 262144,
            "max_tls_output_bytes": 65536,
            "max_concurrent_checks_per_investigation": 1,
            "max_attempts_per_target": 3,
            "max_attempts_per_investigation": 6,
            "min_attempt_interval_per_target_seconds": 1,
            "min_attempt_interval_per_investigation_seconds": 1,
        },
    }
    assert app.calls == []


def test_authorization_requires_operator_and_rejects_terminal_investigation(app: Harness) -> None:
    """Only authenticated same-origin operators can approve; terminal investigations cannot."""
    app.start()
    investigation_id = seed_legacy_independent_job(app, "authorization boundary")
    endpoint = f"/api/investigations/{investigation_id}/tcp-tls-authorizations"
    target = {"host": "service.internal", "port": 443, "tls": True}
    assert app.client.post(endpoint, json=target, auth=None).status_code == 401
    assert app.client.post(endpoint, json=target, headers={"Origin": "https://untrusted.invalid"}).status_code == 403
    assert app.client.get(endpoint).json()["checks"] == []
    cancelled = app.client.post(f"/api/investigations/{investigation_id}/cancel")
    assert cancelled.status_code == 202, cancelled.text
    response = app.client.post(endpoint, json=target)
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == "investigation_not_active"
    assert app.client.get(endpoint).json()["checks"] == []
    assert app.calls == []
