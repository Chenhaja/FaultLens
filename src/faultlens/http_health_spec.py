"""Canonical immutable approval specification for one HTTP health exchange."""
from __future__ import annotations

import hashlib
import ipaddress
import json
import re
from dataclasses import dataclass
from urllib.parse import quote, urlencode


class HttpHealthFailure(ValueError):
    """A stable, non-sensitive HTTP health-check policy failure."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class HttpHealthSpec:
    purpose: str
    method: str
    scheme: str
    host: str
    port: int
    path: str
    parameters: tuple[tuple[str, str], ...]
    execution_view: str
    credential_ref: str | None
    fingerprint: str

    @classmethod
    def create(
        cls,
        *,
        purpose: str,
        safety_confirmed: bool,
        method: str,
        scheme: str,
        host: str,
        port: int,
        path: str,
        parameters: tuple[tuple[str, str], ...],
        execution_view: str,
        credential_ref: str | None,
    ) -> HttpHealthSpec:
        if safety_confirmed is not True:
            raise HttpHealthFailure("safety_confirmation_required")
        if not isinstance(purpose, str) or not purpose.strip() or len(purpose) > 500:
            raise HttpHealthFailure("invalid_purpose")
        if method not in ("GET", "HEAD"):
            raise HttpHealthFailure("unsupported_method")
        if scheme not in ("http", "https"):
            raise HttpHealthFailure("invalid_scheme")
        if not isinstance(host, str) or not host or host != host.strip() or len(host) > 253 or any(c in host for c in "/\\:@%?#"):
            raise HttpHealthFailure("invalid_target")
        try:
            normalized_host = host.encode("idna").decode("ascii").lower().rstrip(".")
        except UnicodeError as exc:
            raise HttpHealthFailure("invalid_target") from exc
        try:
            ipaddress.ip_address(normalized_host)
        except ValueError:
            pass
        else:
            raise HttpHealthFailure("invalid_target")
        if not normalized_host or not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise HttpHealthFailure("invalid_target")
        if not isinstance(path, str) or not path.startswith("/") or "?" in path or "#" in path or "\\" in path or any(ord(c) < 32 for c in path):
            raise HttpHealthFailure("invalid_path")
        if execution_view != "worker":
            raise HttpHealthFailure("invalid_execution_view")
        if credential_ref is not None and (
            not isinstance(credential_ref, str)
            or not re.fullmatch(r"[A-Za-z0-9._-]{1,100}", credential_ref)
        ):
            raise HttpHealthFailure("invalid_credential_reference")
        if not isinstance(parameters, tuple):
            raise HttpHealthFailure("invalid_parameters")
        normalized_parameters: list[tuple[str, str]] = []
        names: set[str] = set()
        for item in parameters:
            if not isinstance(item, tuple) or len(item) != 2 or not all(isinstance(part, str) for part in item):
                raise HttpHealthFailure("invalid_parameters")
            name, value = item
            if not name or len(name) > 200 or len(value) > 2000 or any(ord(c) < 32 for c in name + value) or "{{" in name + value or "${" in name + value:
                raise HttpHealthFailure("invalid_parameters")
            if name in names:
                raise HttpHealthFailure("duplicate_parameter")
            names.add(name)
            normalized_parameters.append((name, value))
        canonical_parameters = tuple(sorted(normalized_parameters))
        canonical = {
            "purpose": purpose.strip(), "method": method, "scheme": scheme,
            "host": normalized_host, "port": port, "path": path,
            "parameters": canonical_parameters, "execution_view": execution_view,
            "credential_ref": credential_ref,
        }
        serialized = json.dumps(canonical, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
        fingerprint = hashlib.sha256(serialized.encode("ascii")).hexdigest()
        return cls(
            purpose=purpose.strip(), method=method, scheme=scheme,
            host=normalized_host, port=port, path=path,
            parameters=canonical_parameters, execution_view=execution_view,
            credential_ref=credential_ref, fingerprint=fingerprint,
        )

    @property
    def request_target(self) -> str:
        suffix = urlencode(self.parameters, doseq=False, quote_via=quote, safe="")
        return f"{self.path}?{suffix}" if suffix else self.path
