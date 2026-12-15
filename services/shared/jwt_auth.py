"""Shared HS256 JWT authentication and RBAC matrix for vin-day28."""

from __future__ import annotations

import os
import time
from typing import Any

import jwt

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES = {"viewer", "analyst", "admin", "research"}

TOOL_ROLES: dict[str, set[str]] = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}

ALLOWED_DOC_MIN_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}


class AuthError(PermissionError):
    """Raised when JWT is missing, invalid, expired, or role is forbidden."""

    def __init__(self, message: str, status_code: int = 401) -> None:
        super().__init__(message)
        self.status_code = status_code


def _secret() -> str:
    sec = os.environ.get("JWT_SECRET", "")
    if not sec:
        raise RuntimeError("JWT_SECRET environment variable is not set")
    return sec


def issue_token(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + int(ttl_seconds),
    }
    return jwt.encode(payload, _secret(), algorithm=JWT_ALGORITHM)


def extract_bearer(auth_header: str | None) -> str:
    if not auth_header:
        raise AuthError("401 Unauthorized: missing Authorization header", status_code=401)
    parts = auth_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthError("401 Unauthorized: expected Bearer token", status_code=401)
    token = parts[1].strip()
    # LiteLLM auth_type=bearer_token may prepend "Bearer " when x-mcp-*-authorization already starts with "Bearer "
    if token.lower().startswith("bearer "):
        token = token.split(" ", 1)[1].strip()
    if not token:
        raise AuthError("401 Unauthorized: empty Bearer token", status_code=401)
    return token


def verify_token(token_or_header: str | None) -> dict[str, Any]:
    raw = (token_or_header or "").strip()
    if raw.lower().startswith("bearer "):
        token = extract_bearer(raw)
    elif raw:
        token = raw
    else:
        raise AuthError("401 Unauthorized: missing bearer token", status_code=401)

    try:
        header = jwt.get_unverified_header(token)
        if header.get("alg") != JWT_ALGORITHM:
            raise AuthError(f"401 Unauthorized: disallowed JWT algorithm {header.get('alg')}", status_code=401)
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            leeway=30,
            options={"require": ["exp", "sub", "role", "iss"]},
        )
    except AuthError:
        raise
    except jwt.ExpiredSignatureError as exc:
        raise AuthError("401 Unauthorized: token expired", status_code=401) from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"401 Unauthorized: invalid token ({exc})", status_code=401) from exc

    role = str(claims.get("role", ""))
    sub = str(claims.get("sub", ""))
    if not sub or role not in VALID_ROLES:
        raise AuthError(f"403 Forbidden: unknown role '{role}'", status_code=403)
    return {"sub": sub, "role": role, "iss": claims["iss"], "exp": claims["exp"], "iat": claims.get("iat")}


def check_tool_access(claims: dict[str, Any], tool_name: str) -> None:
    allowed = TOOL_ROLES.get(tool_name)
    role = claims.get("role", "")
    if allowed is None:
        raise AuthError(f"404 Not Found: unknown tool '{tool_name}'", status_code=404)
    if role not in allowed:
        raise AuthError(
            f"403 Forbidden: role '{role}' is not permitted to call tool '{tool_name}'",
            status_code=403,
        )


def allowed_doc_roles(role: str) -> list[str]:
    if role not in ALLOWED_DOC_MIN_ROLES:
        raise AuthError(f"403 Forbidden: unsupported role '{role}'", status_code=403)
    return list(ALLOWED_DOC_MIN_ROLES[role])
