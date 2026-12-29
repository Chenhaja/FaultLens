"""Tool Pipeline domain admission for explicitly confirmed operator probe approvals.

Only validates what may be approved. It neither resolves nor contacts a target.
"""
from __future__ import annotations

import re

from faultlens import http_health_credentials
from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec
from faultlens.tcp_tls import TcpTlsFailure, validate_target


def admit_tcp_tls(host: str, port: int, *, safety_confirmed: bool) -> str:
    """Validate and canonicalize the exact host in a confirmed TCP/TLS approval."""
    if safety_confirmed is not True:
        raise TcpTlsFailure("safety_confirmation_required")
    target = validate_target(host, port)
    if len(target) > 253 or not all(
        re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
        for label in target.split(".")
    ):
        raise TcpTlsFailure("invalid_target")
    return target


def admit_http_health(
    *, purpose: str, safety_confirmed: bool, method: str, scheme: str,
    host: str, port: int, path: str, parameters: list[list[str]],
    credential_ref: str | None,
) -> HttpHealthSpec:
    """Admit the same immutable request and deployment credential scope as before."""
    if any(len(pair) != 2 for pair in parameters):
        raise HttpHealthFailure("invalid_parameters")
    # Validate submitted text before fingerprinting it. PostgreSQL text and
    # JSONB cannot store NUL or lone surrogates, and sanitizing would change
    # the exact approved request.
    fields = (purpose, method, scheme, host, path, *(part for pair in parameters for part in pair))
    if credential_ref is not None:
        fields += (credential_ref,)
    for value in fields:
        try:
            value.encode("utf-8")
        except UnicodeError:
            raise HttpHealthFailure("invalid_spec_text") from None
        if "\0" in value:
            raise HttpHealthFailure("invalid_spec_text")

    spec = HttpHealthSpec.create(
        purpose=purpose, safety_confirmed=safety_confirmed, method=method, scheme=scheme,
        host=host, port=port, path=path, parameters=tuple((name, value) for name, value in parameters),
        execution_view="worker", credential_ref=credential_ref,
    )
    http_health_credentials.authorization_for(spec)
    return spec
