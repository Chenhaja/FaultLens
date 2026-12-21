from __future__ import annotations

import pytest

from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec


def test_canonical_spec_fingerprint_ignores_unique_parameter_order() -> None:
    first = HttpHealthSpec.create(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme="https", host="EXAMPLE.com", port=443,
        path="/ready", parameters=(("zone", "west"), ("verbose", "0")),
        execution_view="worker", credential_ref=None,
    )
    reordered = HttpHealthSpec.create(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme="https", host="example.com", port=443,
        path="/ready", parameters=(("verbose", "0"), ("zone", "west")),
        execution_view="worker", credential_ref=None,
    )
    assert first.fingerprint == reordered.fingerprint


def test_fingerprint_changes_with_executable_request_behavior() -> None:
    base = HttpHealthSpec.create(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme="https", host="example.com", port=443,
        path="/ready", parameters=(("zone", "west"),),
        execution_view="worker", credential_ref=None,
    )
    changed = HttpHealthSpec.create(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme="https", host="example.com", port=443,
        path="/ready", parameters=(("zone", "east"),),
        execution_view="worker", credential_ref=None,
    )
    assert base.fingerprint != changed.fingerprint


def test_credential_reference_is_an_identifier_not_a_secret_value() -> None:
    fields = dict(
        purpose="Check readiness endpoint", safety_confirmed=True,
        method="GET", scheme="https", host="example.com", port=443,
        path="/ready", parameters=(), execution_view="worker",
        credential_ref="readiness-prod",
    )
    spec = HttpHealthSpec.create(**fields)
    assert spec.credential_ref == "readiness-prod"
    with pytest.raises(HttpHealthFailure, match="invalid_credential_reference"):
        HttpHealthSpec.create(**{**fields, "credential_ref": "Bearer supersecret"})


    fields = dict(
        purpose="Check readiness endpoint", method="GET", scheme="https",
        host="example.com", port=443, path="/ready", parameters=(),
        execution_view="worker", credential_ref=None,
    )
    with pytest.raises(HttpHealthFailure, match="safety_confirmation_required"):
        HttpHealthSpec.create(safety_confirmed=False, **fields)
    with pytest.raises(HttpHealthFailure, match="duplicate_parameter"):
        HttpHealthSpec.create(safety_confirmed=True, **{**fields, "parameters": (("x", "1"), ("x", "2"))})
    with pytest.raises(HttpHealthFailure, match="unsupported_method"):
        HttpHealthSpec.create(safety_confirmed=True, **{**fields, "method": "POST"})
