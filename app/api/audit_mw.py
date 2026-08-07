"""Middleware that audits every mutating request.

Coverage is the point. Auditing by hand in each handler means the one route someone forgets
is invisible — and it is always the interesting one. So the middleware records *every*
POST/PUT/PATCH/DELETE that reaches an authenticated route, and handlers that can say
something richer (before/after hashes, resolved names) add an explicit record on top.

The action name is derived from the matched route template, not the raw path, so
`POST /workflows/{workflow_id}/run` is always `workflow.run` and never leaks an id into
the action field.
"""
from __future__ import annotations

import logging
import re
from typing import Any, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from app.core.audit import ACTOR_LLM, ACTOR_USER

logger = logging.getLogger("zidane.audit_mw")

MUTATING = {"POST", "PUT", "PATCH", "DELETE"}

# Routes that are noisy and carry no state change worth keeping.
SKIP_PATHS = {"/api/v1/auth/refresh", "/api/v1/workflows/validate",
              "/api/v1/scripts/check", "/api/v1/skills/validate"}

_PARAM = re.compile(r"\{[^}]+\}")

# Verb suffixes that read better than the HTTP method.
_VERBS = {"POST": "create", "PUT": "update", "PATCH": "update", "DELETE": "delete"}


def action_for(method: str, template: str) -> str:
    """`POST /api/v1/workflows/{workflow_id}/run` -> `workflow.run`."""
    path = template.removeprefix("/api/v1").strip("/")
    segments = [s for s in path.split("/") if s]
    if not segments:
        return f"http.{_VERBS.get(method, method.lower())}"

    resource = segments[0].replace("-", "_").rstrip("s") or segments[0]
    # A trailing literal segment is the action: /agents/{id}/drain -> agent.drain
    tail = [s for s in segments[1:] if not _PARAM.fullmatch(s)]
    if tail:
        return f"{resource}.{'.'.join(t.replace('-', '_') for t in tail)}"
    return f"{resource}.{_VERBS.get(method, method.lower())}"


class AuditMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: Any, get_container: Callable[[], Any]):
        super().__init__(app)
        self._get_container = get_container

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        response = await call_next(request)

        if request.method not in MUTATING:
            return response
        if request.url.path in SKIP_PATHS:
            return response

        principal = getattr(request.state, "principal", None)
        if principal is None:
            # Unauthenticated mutation (a failed login, a bad token). Nothing to
            # attribute it to, and recording every probe would just be noise.
            return response

        try:
            box = self._get_container()
        except RuntimeError:
            return response

        route = request.scope.get("route")
        template = getattr(route, "path", request.url.path)
        outcome = "ok" if response.status_code < 400 else (
            "denied" if response.status_code in (401, 403) else "error")

        await box.audit.record(
            org_id=principal.org_id,
            action=action_for(request.method, template),
            actor_kind=getattr(request.state, "actor_kind", ACTOR_USER),
            actor_id=principal.user.user_id,
            actor_label=principal.user.email,
            target_id=_target_id(request),
            outcome=outcome,
            detail=f"{request.method} {template} -> {response.status_code}",
            payload={"query": dict(request.query_params)} if request.query_params else {},
            source_ip=_client_ip(request),
            user_agent=request.headers.get("user-agent", ""))
        return response


def _target_id(request: Request) -> str:
    """The first path parameter that looks like a resource id."""
    params = request.scope.get("path_params") or {}
    for key, value in params.items():
        if key.endswith("_id"):
            return str(value)
    return next((str(v) for v in params.values()), "")


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else ""


def mark_llm_actor(request: Request) -> None:
    """Flag this request as originating from the assistant.

    `full_access` changes whether a human approves an action, never whether it is
    recorded — so the actor kind is the only thing that differs.
    """
    request.state.actor_kind = ACTOR_LLM
