"""Shared Streamable HTTP ASGI wrapper for MCP servers with JWT header capture, /health, and /metrics."""

from __future__ import annotations

import contextlib
import contextvars
from typing import Any

from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Mount, Route
from starlette.types import ASGIApp, Receive, Scope, Send

from shared.jwt_auth import AuthError, check_tool_access, verify_token

CURRENT_AUTH_HEADER: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mcp_current_auth_header", default=None
)
CURRENT_TRACEPARENT: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mcp_current_traceparent", default=None
)

MCP_TOOL_CALLS_TOTAL = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool calls handled by server",
    ["server", "tool", "outcome"],
)
MCP_TOOL_DENIED_TOTAL = Counter(
    "day28_mcp_tool_denied_total",
    "Total MCP tool calls denied by RBAC/JWT verification",
    ["server", "tool", "role"],
)


class HeaderCaptureMiddleware:
    """Capture Authorization and traceparent headers into ContextVars for every HTTP request."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in scope.get("headers", [])}
            auth = headers.get("authorization")
            tp = headers.get("traceparent")
            tok_a = CURRENT_AUTH_HEADER.set(auth)
            tok_t = CURRENT_TRACEPARENT.set(tp)
            try:
                await self.app(scope, receive, send)
            finally:
                CURRENT_AUTH_HEADER.reset(tok_a)
                CURRENT_TRACEPARENT.reset(tok_t)
        else:
            await self.app(scope, receive, send)


def authorize_mcp_tool(server_name: str, tool_name: str) -> dict[str, Any]:
    """Verify JWT from current HTTP request headers and enforce TOOL_ROLES."""
    auth_header = CURRENT_AUTH_HEADER.get()
    try:
        claims = verify_token(auth_header)
    except AuthError as exc:
        MCP_TOOL_DENIED_TOTAL.labels(server=server_name, tool=tool_name, role="unauthenticated").inc()
        MCP_TOOL_CALLS_TOTAL.labels(server=server_name, tool=tool_name, outcome="denied").inc()
        raise PermissionError(str(exc)) from exc

    try:
        check_tool_access(claims, tool_name)
    except AuthError as exc:
        MCP_TOOL_DENIED_TOTAL.labels(server=server_name, tool=tool_name, role=claims["role"]).inc()
        MCP_TOOL_CALLS_TOTAL.labels(server=server_name, tool=tool_name, outcome="denied").inc()
        raise PermissionError(str(exc)) from exc

    return claims


def build_mcp_asgi_app(mcp: FastMCP, service_name: str) -> ASGIApp:
    """Build Starlette app exposing /health, /metrics, and Streamable HTTP MCP at /mcp."""
    mcp_http = mcp.streamable_http_app()

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette):
        async with mcp.session_manager.run():
            yield

    async def health(_request):
        return JSONResponse({"status": "ok", "service": service_name})

    async def metrics(_request):
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    app = Starlette(
        routes=[
            Route("/health", health, methods=["GET"]),
            Route("/metrics", metrics, methods=["GET"]),
            Mount("/", app=mcp_http),
        ],
        lifespan=lifespan,
    )
    return HeaderCaptureMiddleware(app)
