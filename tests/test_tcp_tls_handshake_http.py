from __future__ import annotations

from faultlens import tcp_handshake
from legacy_handoff_fixture import seed_legacy_independent_job
from test_conversation_http import Harness, app


def test_tls_limits_metadata_uses_helper_constants(app: Harness) -> None:
    app.start()
    investigation_id = seed_legacy_independent_job(app, "TLS limits")
    limits = app.client.get(f"/api/investigations/{investigation_id}/tcp-tls-authorizations").json()["limits"]
    assert limits["max_tls_input_bytes"] == tcp_handshake.MAX_INPUT_BYTES
    assert limits["max_tls_output_bytes"] == tcp_handshake.MAX_OUTPUT_BYTES
    assert app.calls == []
