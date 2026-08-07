"""Shared API dependencies: authentication, role gates, SSE plumbing, error shape."""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable

from fastapi import Depends, Header, HTTPException, Request
from fastapi.responses import StreamingResponse

from app.core.accounts import User, role_at_least
from app.core.auth import TokenError
from app.dependencies import Container, get_container


@dataclass
class Principal:
    user: User
    org_id: str
    role: str


def api_error(status: int, code: str, message: str, **details: Any) -> HTTPException:
    return HTTPException(status_code=status,
                         detail={"error": {"code": code, "message": message, **details}})


def container() -> Container:
    return get_container()


async def writable_hub(box: Container, principal: Principal, hub_id: str) -> Any:
    """Validate the ownership target used by resource create endpoints."""
    # `local` is a per-org sentinel carried by every UI-created resource, not a globally
    # unique hub UUID. Repository keys are global, so looking it up would return whichever
    # org initialized last in a multi-tenant process.
    if hub_id == "local":
        return None
    hub = await box.hubs.get(hub_id)
    if hub is None or hub.org_id != principal.org_id:
        raise api_error(404, "hub.not_found", "hub not found")
    if hub.read_only:
        raise api_error(400, "hub.read_only", f"hub {hub.name!r} is read-only")
    return hub


async def current_principal(
    request: Request,
    authorization: str | None = Header(default=None),
    x_zidane_token: str | None = Header(default=None),
    box: Container = Depends(container),
) -> Principal:
    """Accept either a web JWT (`Authorization: Bearer`) or a user token
    (`X-Zidane-Token`), which is what automation uses."""
    def remember(principal: "Principal") -> "Principal":
        # The audit middleware runs after the route and reads this; resolving the token
        # twice would double every auth lookup.
        request.state.principal = principal
        return principal

    if authorization and authorization.lower().startswith("bearer "):
        try:
            claims = box.token_service.verify_access_token(authorization.split(" ", 1)[1])
        except TokenError as exc:
            raise api_error(401, "auth.invalid_token", str(exc)) from exc
        user = await box.users.get(claims.get("sub", ""))
        if user is None or user.disabled:
            raise api_error(401, "auth.unknown_user", "user no longer exists")
        return remember(Principal(user=user, org_id=user.org_id, role=user.role))

    if x_zidane_token:
        token = await box.user_tokens.verify(x_zidane_token)
        if token is None:
            raise api_error(401, "auth.invalid_token", "invalid or expired token")
        user = await box.users.get(token.owner)
        if user is None or user.disabled:
            raise api_error(401, "auth.unknown_user", "token owner no longer exists")
        return remember(Principal(user=user, org_id=token.org_id, role=user.role))

    raise api_error(401, "auth.missing_credentials",
                    "provide an Authorization bearer token or X-Zidane-Token header")


def require_role(minimum: str) -> Callable:
    async def guard(principal: Principal = Depends(current_principal)) -> Principal:
        if not role_at_least(principal.role, minimum):
            raise api_error(403, "auth.forbidden",
                            f"this action requires the {minimum} role or higher",
                            role=principal.role, required=minimum)
        return principal

    return guard


require_viewer = require_role("viewer")
require_operator = require_role("operator")
require_admin = require_role("admin")
require_owner = require_role("owner")


def sse(source: AsyncIterator[dict[str, Any]], *, keepalive: float = 15.0
        ) -> StreamingResponse:
    """Server-sent events with a keepalive comment.

    SSE rather than a WebSocket for browser streams: one-directional, survives proxies,
    and reconnects natively.
    """

    async def generate() -> AsyncIterator[bytes]:
        queue: asyncio.Queue = asyncio.Queue()

        async def pump() -> None:
            try:
                async for event in source:
                    await queue.put(event)
            finally:
                await queue.put(None)

        pump_task = asyncio.create_task(pump())
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=keepalive)
                except asyncio.TimeoutError:
                    yield b": keepalive\n\n"
                    continue
                if event is None:
                    return
                payload = json.dumps(event, default=str)
                yield f"data: {payload}\n\n".encode()
        finally:
            pump_task.cancel()

    return StreamingResponse(generate(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache",
                                      "X-Accel-Buffering": "no"})
