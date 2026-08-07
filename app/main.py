from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api import (
    agents,
    audit,
    auth,
    chat,
    config_maps,
    executions,
    hubs,
    llm,
    ops,
    schedules,
    scripts,
    skills,
    workflows,
)
from app.api.audit_mw import AuditMiddleware
from app.dependencies import Container, get_container, set_container
from app.logging_config import configure_logging
from app.settings import get_settings
from app.ws.agent_ws import PROTOCOL_VERSION

logger = logging.getLogger("zidane.main")

VERSION = "0.1.0"


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(
        settings.app_log_level or ("DEBUG" if settings.debug else "INFO"),
        json_output=not settings.debug,
        file_path=settings.app_log_file,
        max_mb=settings.app_log_max_mb,
        file_count=settings.app_log_file_count)
    container = Container(settings)
    await container.start()
    set_container(container)
    logger.info("zidane backend %s ready on replica %s", VERSION, settings.replica_id)
    try:
        yield
    finally:
        await container.stop()
        set_container(None)


def create_app() -> FastAPI:
    app = FastAPI(title="Zidane", version=VERSION, lifespan=lifespan)
    # Order matters: the audit middleware must sit inside CORS so it sees the resolved
    # route and the principal the auth dependency stashed.
    app.add_middleware(AuditMiddleware, get_container=get_container)
    app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_credentials=True,
        allow_methods=["*"], allow_headers=["*"])

    for router in (auth.router, agents.router, hubs.router, scripts.router,
                   skills.router, config_maps.router, workflows.router,
                   schedules.router, executions.router, llm.router,
                   chat.router, audit.router):
        app.include_router(router, prefix="/api/v1")
    # /metrics and /agent-releases are conventionally unprefixed.
    app.include_router(ops.router)

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        return {"ok": True, "version": VERSION}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        box = get_container()
        status = box.infrastructure.status()
        ready = box.infrastructure.ready
        return JSONResponse({"ready": ready, "services": status},
                            status_code=200 if ready else 503)

    @app.get("/version")
    async def version() -> dict[str, Any]:
        return {"version": VERSION, "protocol_version": PROTOCOL_VERSION}

    @app.websocket("/ws/agent")
    async def agent_socket(ws: WebSocket) -> None:
        await ws.accept()
        await get_container().gateway.handle_connection(ws)

    return app


app = create_app()
