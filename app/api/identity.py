"""Explicit loopback-only bearer identities for execution control."""

import hmac
import ipaddress
import re
from typing import Annotated

from fastapi import Depends, HTTPException, Request

from app.api.deps import SettingsDep
from app.registry.graph import OWNER_PATTERN


def local_identity(request: Request, settings: SettingsDep) -> str | None:
    authorization = request.headers.get("Authorization")
    if not settings.execution_control_development:
        if authorization is None:
            return None
        raise HTTPException(403, "Development identities are disabled")
    host = request.client.host if request.client else ""
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    if not loopback or settings.allow_non_local_clients:
        raise HTTPException(403, "Execution control requires loopback development mode")
    scheme, _, credential = (authorization or "").partition(" ")
    if scheme.lower() == "bearer" and credential:
        matches = [
            identity
            for identity, token in settings.execution_control_tokens.items()
            if len(token) >= 32
            and re.fullmatch(OWNER_PATTERN, identity)
            and hmac.compare_digest(token.encode(), credential.encode())
        ]
        if len(matches) == 1:
            return matches[0]
    raise HTTPException(
        401,
        "Development bearer credentials required",
        headers={"WWW-Authenticate": "Bearer"},
    )


IdentityDep = Annotated[str | None, Depends(local_identity)]


def require_identity(identity: IdentityDep) -> str:
    if identity is None:
        raise HTTPException(403, "Development execution control is disabled")
    return identity


RequiredIdentityDep = Annotated[str, Depends(require_identity)]
