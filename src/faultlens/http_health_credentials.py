"""Resolve deployment-provisioned HTTP credentials without exposing secret values."""
from __future__ import annotations

import base64
import json
import os
import re
from dataclasses import dataclass, field

from faultlens.http_health_spec import HttpHealthFailure, HttpHealthSpec


@dataclass(frozen=True, slots=True)
class _Credential:
    ref: str
    scheme: str
    host: str
    port: int
    auth_type: str
    token: str | None = field(default=None, repr=False)
    username: str | None = field(default=None, repr=False)
    password: str | None = field(default=None, repr=False)


def authorization_for(spec: HttpHealthSpec) -> str | None:
    if spec.credential_ref is None:
        return None
    if spec.scheme != "https":
        raise HttpHealthFailure("credential_requires_https")
    raw = os.environ.get("FAULTLENS_HTTP_HEALTH_CREDENTIALS", "[]")
    try:
        records = json.loads(raw)
    except (TypeError, ValueError):
        raise HttpHealthFailure("credential_registry_invalid") from None
    if not isinstance(records, list):
        raise HttpHealthFailure("credential_registry_invalid")
    credentials: dict[str, _Credential] = {}
    try:
        for record in records:
            if not isinstance(record, dict):
                raise ValueError
            ref = record["ref"]
            scheme = record["scheme"]
            host = record["host"]
            port = record["port"]
            auth_type = record["type"]
            if (not isinstance(ref, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,100}", ref)
                    or not isinstance(scheme, str) or not isinstance(host, str)
                    or not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535):
                raise ValueError
            host = host.encode("idna").decode("ascii").lower().rstrip(".")
            if not host or ref in credentials:
                raise ValueError
            if auth_type == "bearer":
                token = record["token"]
                if (set(record) != {"ref", "scheme", "host", "port", "type", "token"}
                        or not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9._~+/-]{1,4096}=*", token)):
                    raise ValueError
                credentials[ref] = _Credential(ref, scheme, host, port, auth_type, token=token)
            elif auth_type == "basic":
                username, password = record["username"], record["password"]
                if (set(record) != {"ref", "scheme", "host", "port", "type", "username", "password"}
                        or not isinstance(username, str) or not username or ":" in username
                        or not isinstance(password, str) or not password
                        or any(ord(char) < 32 or ord(char) == 127 for char in username + password)):
                    raise ValueError
                credentials[ref] = _Credential(ref, scheme, host, port, auth_type,
                                               username=username, password=password)
            else:
                raise ValueError
    except (KeyError, TypeError, UnicodeError, ValueError):
        raise HttpHealthFailure("credential_registry_invalid") from None
    credential = credentials.get(spec.credential_ref)
    if credential is None:
        raise HttpHealthFailure("credential_reference_unavailable")
    if (credential.scheme != spec.scheme or credential.host != spec.host
            or credential.port != spec.port):
        raise HttpHealthFailure("credential_scope_mismatch")
    if credential.auth_type == "bearer":
        assert credential.token is not None
        return "Bearer " + credential.token
    assert credential.username is not None and credential.password is not None
    encoded = base64.b64encode(f"{credential.username}:{credential.password}".encode("utf-8")).decode("ascii")
    return "Basic " + encoded


__all__ = ["authorization_for"]
