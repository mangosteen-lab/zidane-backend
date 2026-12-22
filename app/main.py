"""A small, agent-centric Zidane control plane.

There is deliberately no task runner, scheduler, workflow compiler, hub synchronizer or
server-side LLM. Agents own their local Pi sessions and work; this process authorizes,
routes, monitors, and persists control-plane state only.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerifyMismatchError
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from pymongo.errors import DuplicateKeyError
from starlette.middleware.gzip import DEFAULT_EXCLUDED_CONTENT_TYPES

from app import skill_repository
from app.discord_bridge import (
    DiscordManager,
    discord_snowflake,
    discord_status_key,
    verify_discord_bot,
    verify_discord_channel,
)
from app.storage import MongoStore

password_hasher = PasswordHasher()
ACTIVE_LLM_AUTH_STATUSES = {"starting", "running", "waiting_input", "waiting_user"}


def now() -> float:
    return time.time()


def ident() -> str:
    return str(uuid.uuid4())


def fail(status: int, code: str, message: str):
    raise HTTPException(status, {"error": {"code": code, "message": message}})


def password_hash(password: str, salt: str | None = None) -> str:
    del salt
    return password_hasher.hash(password)


def password_matches(password: str, stored: str) -> bool:
    try:
        return password_hasher.verify(stored, password)
    except (VerifyMismatchError, InvalidHashError):
        return False


def token_value() -> str:
    return secrets.token_urlsafe(36)


def token_digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def agent_session_lifetime() -> int:
    return int(os.getenv("ZIDANE_AGENT_SESSION_TTL_SECONDS", str(7 * 86400)))


def retention_expiry() -> datetime:
    seconds = int(os.getenv("ZIDANE_EVENT_RETENTION_SECONDS", str(30 * 86400)))
    return datetime.fromtimestamp(now() + seconds, UTC)


def public_url() -> str:
    return os.getenv("ZIDANE_PUBLIC_URL", "http://127.0.0.1:17001").rstrip("/")


@dataclass
class Principal:
    user_id: str
    token_id: str
    token_family_id: str


class ControlPlane:
    def __init__(self, store: MongoStore):
        self.store, self.connections = store, {}
        self.server_id = os.getenv(
            "ZIDANE_SERVER_ID", f"{socket.gethostname()}-{os.getpid()}-{ident()[:8]}"
        )
        self.connection_ids: dict[str, str] = {}
        self.last_pong: dict[str, float] = {}
        self.heartbeat_task: asyncio.Task[None] | None = None
        self.router_task: asyncio.Task[None] | None = None
        self.pending: dict[str, tuple[str, asyncio.Future[dict[str, Any]]]] = {}

    async def start(self) -> None:
        self.heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(), name="agent-heartbeats"
        )
        self.router_task = asyncio.create_task(
            self._router_loop(), name="agent-redis-router"
        )

    async def stop(self) -> None:
        tasks = [task for task in (self.heartbeat_task, self.router_task) if task]
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass

    def presence_key(self, agent_id: str) -> str:
        return f"zidane:agent:online:{agent_id}"

    def presence_ttl(self) -> int:
        return max(30, int(os.getenv("ZIDANE_HEARTBEAT_TIMEOUT_SECONDS", "45")) * 2)

    async def register(self, agent_id: str, ws: WebSocket, timestamp: float) -> None:
        previous = self.connections.get(agent_id)
        if previous and previous is not ws:
            await previous.close(code=1012, reason="agent reconnected")
        connection_id = ident()
        self.connections[agent_id] = ws
        self.connection_ids[agent_id] = connection_id
        self.last_pong[agent_id] = timestamp
        await self.store.redis.set(
            self.presence_key(agent_id),
            json.dumps(
                {
                    "last_seen": timestamp,
                    "server": self.server_id,
                    "connection": connection_id,
                }
            ),
            ex=self.presence_ttl(),
        )

    async def touch(self, agent_id: str, timestamp: float) -> bool:
        connection_id = self.connection_ids.get(agent_id)
        if not connection_id:
            return False
        key = self.presence_key(agent_id)
        value = json.dumps(
            {
                "last_seen": timestamp,
                "server": self.server_id,
                "connection": connection_id,
            }
        )
        raw = await self.store.redis.get(key)
        if not raw:
            # The lease lapsed while this replica still holds the agent's current
            # socket — a stalled heartbeat, a Redis flush. Nobody newer claimed it, so
            # claim it back rather than cutting a healthy connection and dropping the
            # frame that noticed. NX keeps the fence: if another replica registered the
            # agent in between, its key stands and this socket is superseded after all.
            return bool(
                await self.store.redis.set(key, value, ex=self.presence_ttl(), nx=True)
            )
        try:
            presence = json.loads(raw)
        except ValueError:
            return False
        if (
            presence.get("server") != self.server_id
            or presence.get("connection") != connection_id
        ):
            return False
        await self.store.redis.set(
            self.presence_key(agent_id),
            json.dumps(
                {
                    "last_seen": timestamp,
                    "server": self.server_id,
                    "connection": connection_id,
                }
            ),
            ex=self.presence_ttl(),
        )
        return True

    async def unregister(self, agent_id: str, ws: WebSocket) -> bool:
        if self.connections.get(agent_id) is not ws:
            return False
        connection_id = self.connection_ids.pop(agent_id, "")
        self.connections.pop(agent_id, None)
        self.last_pong.pop(agent_id, None)
        deleted = await self.store.redis.eval(
            """
            local value = redis.call('GET', KEYS[1])
            if not value then return 0 end
            local decoded = cjson.decode(value)
            if decoded['server'] == ARGV[1] and decoded['connection'] == ARGV[2] then
              return redis.call('DEL', KEYS[1])
            end
            return 0
            """,
            1,
            self.presence_key(agent_id),
            self.server_id,
            connection_id,
        )
        return bool(deleted)

    async def _heartbeat_loop(self) -> None:
        interval = max(2, int(os.getenv("ZIDANE_HEARTBEAT_INTERVAL_SECONDS", "15")))
        timeout = max(
            interval * 2, int(os.getenv("ZIDANE_HEARTBEAT_TIMEOUT_SECONDS", "45"))
        )
        while True:
            await asyncio.sleep(interval)
            sent_at = now()
            for agent_id, ws in list(self.connections.items()):
                # One agent's socket failing must not end the loop: it is what keeps
                # every agent's presence alive, and once it stops each agent is cut off
                # — its next frame dropped — ninety seconds after it registers.
                try:
                    await self._heartbeat(agent_id, ws, sent_at, timeout)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logging.getLogger("zidane.agent_socket").exception(
                        "heartbeat failed for agent %s", agent_id
                    )

    async def _heartbeat(
        self, agent_id: str, ws: WebSocket, sent_at: float, timeout: int
    ) -> None:
        if not await self.touch(agent_id, sent_at):
            await ws.close(code=1012, reason="connection superseded")
            return
        if sent_at - self.last_pong.get(agent_id, sent_at) > timeout:
            await ws.close(code=1013, reason="heartbeat timeout")
            return
        await self.send(agent_id, "PING", sent_at=sent_at)

    async def send(self, agent_id: str, message_type: str, **fields: Any) -> bool:
        payload = {
            "type": message_type,
            "protocol_version": 1,
            "message_id": ident(),
            **fields,
        }
        ws = self.connections.get(agent_id)
        if ws is not None:
            try:
                await ws.send_json(payload)
                return True
            except (RuntimeError, WebSocketDisconnect):
                return False
        raw = await self.store.redis.get(self.presence_key(agent_id))
        if not raw:
            return False
        try:
            destination = json.loads(raw)["server"]
        except (KeyError, ValueError):
            return False
        if destination == self.server_id:
            return False
        subscribers = await self.store.redis.publish(
            f"zidane:server:{destination}",
            json.dumps(
                {
                    "route": "agent_command",
                    "agent_id": agent_id,
                    "origin_server": self.server_id,
                    "payload": payload,
                }
            ),
        )
        return bool(subscribers)

    async def _router_loop(self) -> None:
        channel = f"zidane:server:{self.server_id}"
        while True:
            try:
                async with self.store.redis.pubsub() as pubsub:
                    await pubsub.subscribe(channel)
                    async for event in pubsub.listen():
                        if event["type"] != "message":
                            continue
                        routed = json.loads(event["data"])
                        if routed.get("route") == "agent_command":
                            ws = self.connections.get(routed.get("agent_id", ""))
                            if ws:
                                payload = routed["payload"]
                                if payload.get("request_id"):
                                    payload["reply_server"] = routed.get(
                                        "origin_server"
                                    )
                                await ws.send_json(payload)
                        elif routed.get("route") == "agent_response":
                            self.resolve(routed["agent_id"], routed["payload"])
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1)

    async def resolve_or_forward(self, agent_id: str, message: dict[str, Any]) -> None:
        if self.resolve(agent_id, message):
            return
        destination = message.get("reply_server")
        if destination and destination != self.server_id:
            await self.store.redis.publish(
                f"zidane:server:{destination}",
                json.dumps(
                    {
                        "route": "agent_response",
                        "agent_id": agent_id,
                        "payload": message,
                    }
                ),
            )

    async def request(
        self, agent_id: str, message_type: str, **fields: Any
    ) -> dict[str, Any]:
        request_id = ident()
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = (agent_id, future)
        try:
            if not await self.send(
                agent_id, message_type, request_id=request_id, **fields
            ):
                fail(409, "agent.offline", "agent is not connected")
            timeout = max(
                1, int(os.getenv("ZIDANE_AGENT_REQUEST_TIMEOUT_SECONDS", "15"))
            )
            return await asyncio.wait_for(future, timeout=timeout)
        except TimeoutError:
            fail(504, "agent.timeout", "agent did not respond in time")
        finally:
            self.pending.pop(request_id, None)

    def resolve(self, agent_id: str, message: dict[str, Any]) -> bool:
        pending = self.pending.get(str(message.get("request_id", "")))
        if not pending or pending[0] != agent_id or pending[1].done():
            return False
        pending[1].set_result(message)
        return True

    def disconnect(self, agent_id: str) -> None:
        for request_id, (pending_agent_id, future) in list(self.pending.items()):
            if pending_agent_id == agent_id and not future.done():
                future.set_exception(
                    HTTPException(
                        409,
                        {
                            "error": {
                                "code": "agent.offline",
                                "message": "agent disconnected",
                            }
                        },
                    )
                )
                self.pending.pop(request_id, None)


store = MongoStore()
plane = ControlPlane(store)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await store.start()
    await plane.start()
    discord_task = None
    try:
        discord_manager = DiscordManager(store, dispatch_discord_prompt)
        discord_task = asyncio.create_task(
            discord_manager.run(), name="discord-manager"
        )
        yield
    finally:
        if discord_task:
            discord_task.cancel()
            await asyncio.gather(discord_task, return_exceptions=True)
        await plane.stop()
        await store.close()


app = FastAPI(title="Zidane Server", version="1.0.0", lifespan=lifespan)
cors_origins = [
    item.strip()
    for item in os.getenv(
        "ZIDANE_CORS_ORIGINS", "http://127.0.0.1:17000,http://localhost:17000"
    ).split(",")
    if item.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
# JSON compresses to roughly a tenth of itself, and the console polls: a transcript, an
# event feed or a model catalog is worth the compression before it is worth the wire.
# `application/x-tar` is what a `.tar.gz` archive is served as, and gzipping a gzip costs
# CPU on both ends to make the file slightly larger. Setting the minimum to 0 turns
# compression off entirely, which is the lever to pull if something between the console
# and here mishandles a compressed response.
GZIP_MIN_BYTES = int(os.getenv("ZIDANE_GZIP_MIN_BYTES", "1024"))
if GZIP_MIN_BYTES > 0:
    app.add_middleware(
        GZipMiddleware,
        minimum_size=GZIP_MIN_BYTES,
        exclude_content_types=(*DEFAULT_EXCLUDED_CONTENT_TYPES, "application/x-tar"),
    )


@app.middleware("http")
async def security_headers_and_rate_limits(request: Request, call_next):
    request_id = request.headers.get("x-request-id", ident())[:120]
    request.state.request_id = request_id
    if request.url.path in {
        "/api/v1/auth/login",
        "/api/v1/auth/signup",
    }:
        client = request.client.host if request.client else "unknown"
        bucket = int(now() // 60)
        key = f"zidane:rate:auth:{client}:{bucket}"
        attempts = await store.redis.incr(key)
        if attempts == 1:
            await store.redis.expire(key, 120)
        if attempts > int(os.getenv("ZIDANE_AUTH_RATE_LIMIT_PER_MINUTE", "20")):
            return JSONResponse(
                {
                    "error": {
                        "code": "auth.rate_limited",
                        "message": "too many authentication attempts",
                    }
                },
                status_code=429,
                headers={"Retry-After": "60", "X-Request-ID": request_id},
            )
    response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    return response


async def principal(request: Request) -> Principal:
    header = request.headers.get("authorization", "")
    if not header.startswith("Bearer "):
        fail(401, "auth.required", "bearer token required")
    token_id = token_digest(header[7:])
    row = await store.find_one("tokens", {"id": token_id})
    if row and row["expires"] <= now():
        row = None
    if not row:
        fail(401, "auth.invalid", "invalid or expired token")
    user = await store.find_one("users", {"id": row["user_id"]})
    if not user:
        fail(401, "auth.invalid", "account no longer exists")
    result = Principal(
        user["id"],
        token_id,
        row["family_id"],
    )
    request.state.principal = result
    return result


def owner(resource_user_id: str, p: Principal):
    if resource_user_id != p.user_id:
        fail(404, "resource.not_found", "resource not found")


class Credentials(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=10)
    # Only read at signup; login ignores it.
    display_name: str = Field(default="", max_length=80)


class ProfileUpdate(BaseModel):
    display_name: str = Field(min_length=1, max_length=80)


class OrgCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class OrgRoleUpdate(BaseModel):
    role: Literal["admin", "member"]


class AgentKeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class AgentUpdate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2_000)
    capacity: int = Field(ge=1, le=1_000)


class AgentIconUpdate(BaseModel):
    """An emoji, or a small picture the browser has already cut down to a square."""

    kind: str = Field(pattern="^(emoji|image)$")
    emoji: str = Field(default="", max_length=16)
    media_type: str = Field(default="", max_length=40)
    # Base64, so a picture rides in on the same JSON channel as everything else rather
    # than pulling multipart into a service that has no other use for it.
    data: str = Field(default="", max_length=700_000)


class Prompt(BaseModel):
    text: str = Field(min_length=1, max_length=100_000)
    # A thread's id is the conversation id the agent keys its session on.
    thread_id: str | None = None
    profile_id: str | None = None


class ThreadWrite(BaseModel):
    title: str = Field(default="", max_length=200)


class AccountScope(BaseModel):
    """Which agents may pull an account resource down into their own storage."""

    visibility: Literal["all", "selected", "none"] = "all"
    agent_ids: list[str] = Field(default_factory=list, max_length=500)


class CategoryWrite(AccountScope):
    """Setting a category's visibility, and optionally making its skills follow it.

    `adopt_all` is the bridge between the two levels. Sharing a category reaches only
    the skills that defer to it, which is right — a per-skill setting has to outrank a
    default or it is not a setting. But somebody who has just narrowed a category
    usually means all of it, so this switches the rest over in the same action instead
    of making them open each skill. It is off by default, because it discards a
    per-skill choice somebody made deliberately.
    """

    adopt_all: bool = False


class SkillScope(AccountScope):
    """A skill's own, which may defer to the category its frontmatter declares.

    Only a skill has this fourth state, because only a skill has a category. `category`
    means "no opinion of my own"; anything else is an opinion and outranks whatever the
    category says, which is the whole point of being able to set one per skill.
    """

    visibility: Literal["all", "selected", "none", "category"] = "all"


class Mapping(AccountScope):
    """A config map: ordinary values inline, secret values by name only.

    `name` is the record's file name on an agent, so it has to be a safe key. A
    secret value is never stored here — the agent resolves each declared name from
    its own environment, seeded from `config-maps/.env`.
    """

    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_.-]{0,119}$")
    title: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2_000)
    normal_values: dict[str, str] = Field(default_factory=dict)
    # Name -> value. A null keeps whatever is already stored for that name, so the
    # browser can edit a map without re-entering credentials it never receives back.
    secret_values: dict[str, str | None] = Field(default_factory=dict, max_length=500)


class ConnectorWrite(AccountScope):
    """An account connector: a SKILL.md, its values, a health check, and an expiry.

    The same shape the agent stores, because that is the point of a connector — the
    account row and the folder on the agent are the same two files. Secret values are
    encrypted here per key and cross only the authenticated agent channel, exactly as a
    config map's do; the browser never reads one back.
    """

    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
    content: str = Field(min_length=1, max_length=1_000_000)
    title: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2_000)
    normal_values: dict[str, str] = Field(default_factory=dict, max_length=100)
    # Name -> value. A null keeps whatever is stored, so the browser can edit a
    # connector without re-entering a credential it never receives back.
    secret_values: dict[str, str | None] = Field(default_factory=dict, max_length=100)
    verify: dict[str, Any] | None = None
    expires: dict[str, Any] | None = None


class ConnectorFromTemplate(AccountScope):
    """Add a catalog template to the account, filling in what only the person knows.

    The template is copied, never linked: what comes out is an ordinary connector row
    the account owns outright. `values` answers the template's declared inputs — the
    secret ones are encrypted on the way in and the rest are stored inline.
    """

    template: str = Field(pattern=r"^[a-z][a-z0-9-]{0,63}$")
    name: str | None = Field(default=None, pattern=r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
    values: dict[str, str] = Field(default_factory=dict, max_length=100)
    expires_at: str | None = Field(default=None, max_length=64)


class KnowledgeWrite(AccountScope):
    """A knowledge article: frontmatter plus markdown, and a place in a tree."""

    name: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=2_000)
    tags: list[str] = Field(default_factory=list, max_length=50)
    content: str = Field(default="", max_length=1_000_000)
    parent_id: str | None = None


class KnowledgeAssetWrite(BaseModel):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")
    # Base64, because an image has to survive JSON and MongoDB alike.
    data: str = Field(min_length=1, max_length=8_000_000)
    content_type: str = Field(default="application/octet-stream", max_length=120)


class SkillWrite(SkillScope):
    name: str = Field(min_length=1, max_length=120)
    content: str = Field(min_length=1, max_length=1_000_000)


class AgentSkillWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    content: str = Field(min_length=1, max_length=1_000_000)


class CronTaskWrite(BaseModel):
    """A scheduled task, as the browser sends it.

    Times are epoch milliseconds so the wire format carries no timezone: the agent
    evaluates every schedule in UTC. `skills` names skills already installed on the
    agent; the agent rejects the task if none of them are.
    """

    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2_000)
    schedule: str = Field(min_length=1, max_length=200)
    skills: list[str] = Field(default_factory=list, max_length=25)
    starts_at: int | None = None
    ends_at: int | None = None
    enabled: bool = True


class AgentConfigWrite(BaseModel):
    """`name` is the record's file name on the agent, so it has to be a safe key.

    `secret_entries` carries values through to the agent's `config-maps/.env` once;
    a null keeps whatever is already there. Nothing is stored on this side.
    """

    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_.-]{0,119}$")
    title: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2_000)
    normal_values: dict[str, str] = Field(default_factory=dict)
    secret_values: list[str] = Field(default_factory=list, max_length=500)
    secret_entries: dict[str, str | None] = Field(default_factory=dict, max_length=500)


class AgentConnectorWrite(BaseModel):
    """A skill and a config map in one folder, plus a health check and an expiry.

    `content` is the connector's `SKILL.md`; the agent stamps its identity into the
    frontmatter on every write, as it does for a skill. `verify` and `expires` are
    passed through as the agent declares them — the control plane runs neither, and
    never sees a value: `secret_entries` crosses once and is stored nowhere here.
    """

    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
    content: str = Field(min_length=1, max_length=1_000_000)
    title: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2_000)
    normal_values: dict[str, str] = Field(default_factory=dict, max_length=100)
    secret_values: list[str] = Field(default_factory=list, max_length=100)
    secret_entries: dict[str, str | None] = Field(default_factory=dict, max_length=100)
    verify: dict[str, Any] | None = None
    expires: dict[str, Any] | None = None


class LLMProfileWrite(BaseModel):
    """Relayed verbatim to the agent, which owns and validates the real record.

    The credential is named, never carried: `secret_value` is the name of a value a
    config map declares, which the agent reads from its own environment.
    """

    name: str = Field(min_length=1, max_length=120)
    provider: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,79}$")
    model: str = Field(min_length=1, max_length=240)
    secret_value: str | None = Field(default=None, max_length=120)
    set_default: bool = False
    base_url: str | None = Field(default=None, max_length=2_000)
    api: (
        Literal[
            "openai-completions",
            "openai-responses",
            "anthropic-messages",
            "google-generative-ai",
        ]
        | None
    ) = None
    thinking_level: Literal[
        "off", "minimal", "low", "medium", "high", "xhigh", "max"
    ] = "medium"
    tools: list[str] = Field(default_factory=list, max_length=32)


class LLMAuthStart(BaseModel):
    provider: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,79}$")
    auth_method: Literal["api_key", "oauth"]
    # The name of a config-map secret value, resolved by the agent.
    secret_value: str | None = Field(default=None, max_length=120)


class LLMAuthInput(BaseModel):
    prompt_id: str = Field(min_length=1, max_length=120)
    value: str = Field(max_length=20_000)


class MemoryWrite(BaseModel):
    text: str = Field(min_length=1, max_length=10_000)
    tags: list[str] = Field(default_factory=list, max_length=20)
    sensitivity: Literal["normal", "private", "restricted"] = "normal"
    ttl_days: int | None = Field(default=None, ge=1, le=3_650)


class RoomCreate(BaseModel):
    name: str = ""
    # A shared room belongs to the caller's organization and has members of its own.
    shared: bool = False


class RoomMemberAdd(BaseModel):
    user_id: str = Field(min_length=1)


class RoomAgentAdd(BaseModel):
    agent_id: str = Field(min_length=1)


class RoomMessage(BaseModel):
    text: str = Field(min_length=1, max_length=100_000)


class ReadMarks(BaseModel):
    """What has been read, named by conversation and counted in messages."""

    marks: dict[str, int] = Field(default_factory=dict)


class SyncRequest(BaseModel):
    config_map_ids: list[str] = Field(default_factory=list)


class ResourceWrite(BaseModel):
    content: str | dict[str, Any] | list[Any] = Field(max_length=1_000_000)


class ImportRequest(BaseModel):
    archive_base64: str = Field(min_length=1, max_length=140_000_000)
    mode: str = "validate"


class SkillRepositoryWrite(BaseModel):
    url: str = Field(min_length=1, max_length=2_000)
    provider: Literal["github", "gitlab"] | None = None
    # A public repository can be read without a token; writing to one still needs it.
    visibility: Literal["public", "private"] = "private"
    # Null keeps the token already stored, the same way a secret value does.
    token: str | None = Field(default=None, max_length=2_000)
    default_branch: str | None = Field(default=None, max_length=200)


class SkillRepositoryFromTemplate(BaseModel):
    """Create the account's resource repository from the public template."""

    name: str = Field(min_length=1, max_length=100)
    token: str = Field(min_length=1, max_length=2_000)
    # Blank creates it under the token's own account; otherwise an organization it may
    # create repositories in.
    owner: str = Field(default="", max_length=100)
    private: bool = True


class SkillPushRequest(BaseModel):
    branch: str = Field(min_length=1, max_length=200)
    base: str | None = Field(default=None, max_length=200)
    message: str = Field(default="Export Zidane account skills", max_length=1_000)


class SkillPullRequest(BaseModel):
    branch: str = Field(min_length=1, max_length=200)


SAFE_ENV_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,119}")


def threads_per_slot() -> int:
    """Live threads an agent may hold per concurrent slot before the oldest compacts."""
    return max(1, int(os.getenv("ZIDANE_THREADS_PER_SLOT", "10")))


# How much of a compacted thread's tail is replayed when it is revived.
REVIVE_MESSAGES = 20
# How long a delivery may sit unfinished before it stops counting as in progress.
WORKING_TTL_SECONDS = 900
SAFE_PROFILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,119}")
MAX_SECRET_BYTES = 1_000_000


async def claimed_skill_id(content: str) -> str:
    """The id this content may keep, or a fresh one.

    A skill carries its id in its own frontmatter, so a copy promoted from an agent, a
    file pulled from a branch, and a paste of either stay the same skill. An id already
    belonging to another row is not transferable that way: identity is asserted by
    whoever mints it, never by submitted content.
    """
    declared = skill_repository.skill_identity(content)
    if declared and not await store.find_one("skills", {"id": declared}):
        return declared
    return ident()


def skill_version(row: dict[str, Any] | None) -> int:
    """A skill row's version, which counts content changes and nothing else.

    It is what makes two-way sync safe: an agent that edits its copy names the version
    it started from, and the write applies only if the row is still there. Rows written
    before any of this carry no version and read as the first one, so the first edit
    either way moves them to 2 and the comparison starts working.
    """
    return max(1, safe_nonnegative_int((row or {}).get("version")))


def account_skill_payload(
    row: dict[str, Any], *, include_content: bool = False
) -> dict[str, Any]:
    payload = {
        "skill_id": row["id"],
        "name": row["name"],
        "version": skill_version(row),
        "category": skill_repository.skill_category(row.get("content", "")),
        "size_bytes": len(row["content"].encode()),
        "visibility": row.get("visibility", "all"),
        "agent_ids": row.get("agent_ids", []),
        "created_at": row["created"],
        "updated_at": row["updated"],
    }
    if include_content:
        payload["content"] = row["content"]
    return payload


async def unique_account_name(
    collection: str,
    name: str,
    user_id: str,
    code: str,
    label: str,
    exclude_id: str | None = None,
) -> None:
    """Each collection carries a unique (user_id, name) index; answer 409, not 500."""
    existing = await store.find_one(collection, {"user_id": user_id, "name": name})
    if existing and existing["id"] != exclude_id:
        fail(409, f"{code}.duplicate_name", f"a {label} named {name} already exists")


def visible_to_agent(
    row: dict[str, Any],
    agent_id: str,
    categories: dict[str, dict[str, Any]] | None = None,
) -> bool:
    """Account resources are visible to every agent unless the owner narrows them.

    A skill may answer `category` instead, meaning it has no opinion and defers to the
    one its frontmatter declares. Anything else it says outranks the category, which is
    what makes a per-skill setting worth having: a category is a default for the skills
    that want one, never an override of the skills that do not.

    Three states resolve here, and the difference matters:

    - the skill names a category nobody has narrowed — visible, like any other resource
      the owner has not restricted;
    - the skill names a category that has been narrowed — whatever that category says;
    - the skill defers but names no category at all — visible to nothing. It delegated
      the decision and there is no delegate, so there is no permission to inherit.
      Inventing one would be guessing, and what it is guessing about is a credential.
    """
    visibility = row.get("visibility", "all")
    if visibility == "category":
        name = skill_repository.skill_category(row.get("content", ""))
        if not name:
            return False
        row = (categories or {}).get(name) or {"visibility": "all"}
        visibility = row.get("visibility", "all")
    if visibility == "all":
        return True
    if visibility == "selected":
        return agent_id in (row.get("agent_ids") or [])
    return False


async def category_visibility(user_id: str) -> dict[str, dict[str, Any]]:
    """Every category this account has narrowed, by name. Absent means unnarrowed."""
    return {
        row["name"]: row
        for row in await store.find_many("skill_categories", {"user_id": user_id})
    }


def account_scope_fields(body: AccountScope) -> dict[str, Any]:
    return {
        "visibility": body.visibility,
        "agent_ids": list(dict.fromkeys(body.agent_ids))
        if body.visibility == "selected"
        else [],
    }


async def validate_account_scope(body: AccountScope, user_id: str) -> None:
    if body.visibility != "selected":
        return
    if not body.agent_ids:
        fail(
            400,
            "scope.no_agents",
            "select at least one agent, or change the visibility",
        )
    for agent_id in dict.fromkeys(body.agent_ids):
        agent = await store.find_one("agents", {"id": agent_id})
        if not agent or agent["user_id"] != user_id:
            fail(404, "agent.not_found", "agent not found")


def validate_skill_scope(body: SkillWrite) -> None:
    """A skill can only follow a category it is actually in.

    Refused at the point of writing rather than resolved later, because the two are
    edited in the same form: saying so here is a sentence somebody can act on, where
    the alternative is a skill that quietly reaches no agent at all.
    """
    if body.visibility != "category":
        return
    if not skill_repository.skill_category(body.content):
        fail(
            400,
            "skill.no_category",
            "this skill follows its category, but its frontmatter declares none — "
            "add a `category:` line, or give the skill a visibility of its own",
        )


async def shared_account_row(
    collection: str, row_id: str, user_id: str, agent_id: str, code: str, label: str
) -> dict[str, Any]:
    row = await store.find_one(collection, {"id": row_id})
    if not row or row["user_id"] != user_id:
        fail(404, f"{code}.not_found", f"{label} not found")
    if not visible_to_agent(row, agent_id):
        fail(403, f"{code}.not_visible", f"this {label} is not shared with this agent")
    return row


def normalize_email(value: str) -> str:
    email = value.strip().lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
        fail(400, "auth.invalid_email", "a valid email address is required")
    return email


async def issue(user_id: str, family_id: str | None = None) -> dict[str, str]:
    access, refresh = token_value(), token_value()
    family_id = family_id or ident()
    expires = now() + 8 * 3600
    await store.insert(
        "tokens",
        {
            "id": token_digest(access),
            "user_id": user_id,
            "family_id": family_id,
            "expires": expires,
            "expires_at": datetime.fromtimestamp(expires, UTC),
            "kind": "access",
        },
    )
    refresh_expires = now() + 30 * 86400
    await store.insert(
        "tokens",
        {
            "id": token_digest(refresh),
            "user_id": user_id,
            "family_id": family_id,
            "expires": refresh_expires,
            "expires_at": datetime.fromtimestamp(refresh_expires, UTC),
            "kind": "refresh",
        },
    )
    return {"access_token": access, "refresh_token": refresh, "token_type": "bearer"}


@app.post("/api/v1/auth/signup")
async def signup(body: Credentials):
    email = normalize_email(body.email)
    if await store.find_one("users", {"email": email}):
        fail(409, "auth.exists", "email already registered")
    user_id = ident()
    timestamp = now()
    await store.insert(
        "users",
        {
            "id": user_id,
            "email": email,
            "password": password_hash(body.password),
            "display_name": body.display_name.strip(),
            "created": timestamp,
        },
    )
    await store.default_room(user_id, ident(), timestamp)
    return {
        **(await issue(user_id)),
        "user": {"user_id": user_id, "email": email},
    }


@app.post("/api/v1/auth/login")
async def login(body: Credentials):
    email = normalize_email(body.email)
    user = await store.find_one("users", {"email": email})
    if not user or not password_matches(body.password, user["password"]):
        fail(401, "auth.invalid", "invalid email or password")
    return {
        **(await issue(user["id"])),
        "user": {"user_id": user["id"], "email": user["email"]},
    }


@app.post("/api/v1/auth/refresh")
async def refresh(body: dict[str, str]):
    row = await store.consume(
        "tokens", {"id": token_digest(body.get("refresh_token", ""))}
    )
    if not row or row["kind"] != "refresh" or row["expires"] <= now():
        fail(401, "auth.invalid", "invalid refresh token")
    return await issue(row["user_id"], row["family_id"])


@app.post("/api/v1/auth/logout")
async def logout(p: Principal = Depends(principal)):
    await store.delete_many("tokens", {"family_id": p.token_family_id})
    return {"ok": True}


@app.get("/api/v1/auth/signup-available")
async def signup_available():
    return {"enabled": True}


@app.get("/api/v1/users/me")
async def me(p: Principal = Depends(principal)):
    user = await store.find_one("users", {"id": p.user_id})
    return {
        "user_id": user["id"],
        "email": user["email"],
        "display_name": display_name(user),
        "created": user["created"],
    }


@app.patch("/api/v1/users/me")
async def update_me(body: ProfileUpdate, p: Principal = Depends(principal)):
    name = body.display_name.strip()
    if not name:
        fail(400, "user.invalid_name", "a display name cannot be blank")
    await store.update("users", p.user_id, {"display_name": name})
    return await me(p)


def display_name(user: dict[str, Any] | None) -> str:
    """What other people see a person called: their chosen name, or their mailbox."""
    if not user:
        return "Former member"
    return (user.get("display_name") or "").strip() or user["email"].split("@")[0]


async def user_names(user_ids: set[str]) -> dict[str, str]:
    """Display names for a set of people, in one query."""
    if not user_ids:
        return {}
    rows = await store.find_many(
        "users",
        {"id": {"$in": sorted(user_ids)}},
        fields=["id", "email", "display_name"],
    )
    names = {row["id"]: display_name(row) for row in rows}
    return {user_id: names.get(user_id, display_name(None)) for user_id in user_ids}


ORG_INVITE_TTL_SECONDS = 7 * 86400


async def membership_of(user_id: str) -> dict[str, Any] | None:
    return await store.find_one("org_memberships", {"user_id": user_id})


async def active_membership(p: Principal, *, admin: bool = False) -> dict[str, Any]:
    """The caller's place in their organization, which they must actually hold."""
    row = await membership_of(p.user_id)
    if not row or row["status"] != "active":
        fail(404, "org.not_found", "you do not belong to an organization")
    if admin and row["role"] != "admin":
        fail(403, "org.admin_required", "only an organization admin can do this")
    return row


async def is_org_admin(user_id: str, org_id: str | None) -> bool:
    if not org_id:
        return False
    row = await membership_of(user_id)
    return bool(
        row
        and row["org_id"] == org_id
        and row["status"] == "active"
        and row["role"] == "admin"
    )


def org_payload(org: dict[str, Any]) -> dict[str, Any]:
    return {"org_id": org["id"], "name": org["name"], "created": org["created"]}


def membership_payload(row: dict[str, Any], names: dict[str, str]) -> dict[str, Any]:
    return {
        "user_id": row["user_id"],
        "display_name": names.get(row["user_id"], display_name(None)),
        "role": row["role"],
        "status": row["status"],
        "created": row["created"],
        "joined": row.get("joined"),
    }


@app.get("/api/v1/org")
async def my_org(p: Principal = Depends(principal)):
    """The caller's organization, or the one they have asked to join, or neither."""
    row = await membership_of(p.user_id)
    org = row and await store.find_one("orgs", {"id": row["org_id"]})
    if not row or not org:
        return {"org": None, "membership": None}
    return {
        "org": org_payload(org),
        "membership": {
            "role": row["role"],
            "status": row["status"],
            "created": row["created"],
            "joined": row.get("joined"),
        },
    }


@app.post("/api/v1/orgs", status_code=201)
async def create_org(body: OrgCreate, p: Principal = Depends(principal)):
    """Found an organization. Anyone outside one may; they become its first admin.

    The membership is written before the organization, because its unique index is what
    decides whether the caller is free to found one — two racing requests cannot both
    pass a check they made before either wrote.
    """
    name = body.name.strip()
    if not name:
        fail(400, "org.invalid_name", "an organization needs a name")
    org_id, timestamp = ident(), now()
    try:
        await store.insert(
            "org_memberships",
            {
                "id": ident(),
                "org_id": org_id,
                "user_id": p.user_id,
                "role": "admin",
                "status": "active",
                "created": timestamp,
                "joined": timestamp,
            },
        )
    except DuplicateKeyError:
        fail(
            409,
            "org.already_member",
            "you already belong to an organization, or have asked to join one",
        )
    org = await store.insert(
        "orgs",
        {"id": org_id, "name": name, "created_by": p.user_id, "created": timestamp},
    )
    await join_org_room(org_id, p.user_id)
    return org_payload(org)


@app.patch("/api/v1/org")
async def rename_org(body: OrgCreate, p: Principal = Depends(principal)):
    membership = await active_membership(p, admin=True)
    name = body.name.strip()
    if not name:
        fail(400, "org.invalid_name", "an organization needs a name")
    await store.update("orgs", membership["org_id"], {"name": name})
    return org_payload(await store.find_one("orgs", {"id": membership["org_id"]}))


@app.get("/api/v1/org/members")
async def org_members(p: Principal = Depends(principal)):
    """Everyone in the organization. Only an admin also sees who is waiting to join."""
    membership = await active_membership(p)
    query: dict[str, Any] = {"org_id": membership["org_id"]}
    if membership["role"] != "admin":
        query["status"] = "active"
    rows = await store.find_many("org_memberships", query, sort=[("created", 1)])
    names = await user_names({row["user_id"] for row in rows})
    return {"items": [membership_payload(row, names) for row in rows]}


@app.post("/api/v1/org/invites", status_code=201)
async def create_org_invite(p: Principal = Depends(principal)):
    """A link that lets somebody ask to join. It admits nobody by itself.

    Stored as a digest like every other bearer value here, so the code is shown once;
    an admin who lost it makes another.
    """
    membership = await active_membership(p, admin=True)
    code, timestamp = token_value(), now()
    row = await store.insert(
        "org_invites",
        {
            "id": ident(),
            "digest": token_digest(code),
            "org_id": membership["org_id"],
            "created_by": p.user_id,
            "created": timestamp,
            "expires": timestamp + ORG_INVITE_TTL_SECONDS,
            "expires_at": datetime.fromtimestamp(
                timestamp + ORG_INVITE_TTL_SECONDS, UTC
            ),
        },
    )
    return {
        "invite_id": row["id"],
        "code": code,
        "created": row["created"],
        "expires": row["expires"],
    }


@app.get("/api/v1/org/invites")
async def list_org_invites(p: Principal = Depends(principal)):
    membership = await active_membership(p, admin=True)
    rows = await store.find_many(
        "org_invites",
        {"org_id": membership["org_id"], "expires": {"$gt": now()}},
        sort=[("created", -1)],
    )
    names = await user_names({row["created_by"] for row in rows})
    return {
        "items": [
            {
                "invite_id": row["id"],
                "created_by": {
                    "user_id": row["created_by"],
                    "display_name": names[row["created_by"]],
                },
                "created": row["created"],
                "expires": row["expires"],
            }
            for row in rows
        ]
    }


@app.delete("/api/v1/org/invites/{invite_id}")
async def revoke_org_invite(invite_id: str, p: Principal = Depends(principal)):
    membership = await active_membership(p, admin=True)
    row = await store.find_one("org_invites", {"id": invite_id})
    if not row or row["org_id"] != membership["org_id"]:
        fail(404, "invite.not_found", "invite not found")
    await store.delete("org_invites", invite_id)
    return {"deleted": True}


async def live_invite(code: str) -> tuple[dict[str, Any], dict[str, Any]]:
    row = await store.find_one("org_invites", {"digest": token_digest(code)})
    org = row and await store.find_one("orgs", {"id": row["org_id"]})
    # The TTL index sweeps expired invites only once a minute or so.
    if not row or not org or row["expires"] <= now():
        fail(404, "invite.invalid", "this invite link is invalid or has expired")
    return row, org


@app.get("/api/v1/invites/{code}")
async def read_invite(code: str, p: Principal = Depends(principal)):
    """What an invite link leads to, so the person can decide before asking."""
    _, org = await live_invite(code)
    return {"org": org_payload(org)}


@app.post("/api/v1/invites/{code}/accept", status_code=201)
async def accept_invite(code: str, p: Principal = Depends(principal)):
    """Ask to join. An admin still has to approve before anything in the org is visible."""
    invite, org = await live_invite(code)
    try:
        await store.insert(
            "org_memberships",
            {
                "id": ident(),
                "org_id": org["id"],
                "user_id": p.user_id,
                "role": "member",
                "status": "pending",
                "invite_id": invite["id"],
                "created": now(),
            },
        )
    except DuplicateKeyError:
        fail(
            409,
            "org.already_member",
            "you already belong to an organization, or have asked to join one",
        )
    return await my_org(p)


async def org_room(org_id: str, owner_id: str) -> dict[str, Any]:
    """The room every member of an organization is in, made if it is not there yet.

    An organization has one from the moment it is founded, the way an account has its own
    default room: somewhere to talk before anybody has thought about rooms. It cannot be
    deleted or left — being in it *is* being in the organization — so membership is kept
    where membership is decided, and read back here rather than depended upon.
    """
    row = await store.find_one("rooms", {"org_id": org_id, "is_default": True})
    if row:
        return row
    room = {
        "id": ident(),
        "user_id": owner_id,
        "name": "All members",
        "is_default": True,
        "org_id": org_id,
        "created_by": owner_id,
        "member_ids": [],
        "agents": [],
        "created": now(),
    }
    try:
        await store.insert("rooms", room)
    except DuplicateKeyError:
        # Two members arriving at once; the index says which room won.
        return await store.find_one("rooms", {"org_id": org_id, "is_default": True})
    return room


async def org_room_owner(org_id: str, fallback: str) -> str:
    """Who holds the room every member is in: the oldest admin there is."""
    admins = await store.find_many(
        "org_memberships",
        {"org_id": org_id, "status": "active", "role": "admin"},
        sort=[("joined", 1)],
        limit=1,
    )
    return admins[0]["user_id"] if admins else fallback


async def join_org_room(org_id: str, user_id: str) -> None:
    room = await org_room(org_id, await org_room_owner(org_id, user_id))
    await store.update_where(
        "rooms", {"id": room["id"]}, {"$addToSet": {"member_ids": user_id}}
    )


async def org_member(org_id: str, user_id: str) -> dict[str, Any]:
    row = await membership_of(user_id)
    if not row or row["org_id"] != org_id:
        fail(404, "org.member_not_found", "member not found")
    return row


@app.post("/api/v1/org/members/{user_id}/approve")
async def approve_org_member(user_id: str, p: Principal = Depends(principal)):
    membership = await active_membership(p, admin=True)
    row = await org_member(membership["org_id"], user_id)
    if row["status"] == "pending":
        await store.update(
            "org_memberships",
            row["id"],
            {"status": "active", "joined": now(), "approved_by": p.user_id},
        )
        # Being let in is being in the room everybody is in.
        await join_org_room(membership["org_id"], user_id)
        row = await membership_of(user_id)
    names = await user_names({user_id})
    return membership_payload(row, names)


@app.patch("/api/v1/org/members/{user_id}")
async def set_org_member_role(
    user_id: str, body: OrgRoleUpdate, p: Principal = Depends(principal)
):
    membership = await active_membership(p, admin=True)
    row = await org_member(membership["org_id"], user_id)
    if row["status"] != "active":
        fail(409, "org.member_pending", "approve this request before giving it a role")
    if row["role"] == "admin" and body.role != "admin":
        await refuse_losing_last_admin(membership["org_id"], allow_empty=False)
    await store.update("org_memberships", row["id"], {"role": body.role})
    names = await user_names({user_id})
    return membership_payload({**row, "role": body.role}, names)


async def refuse_losing_last_admin(org_id: str, *, allow_empty: bool) -> None:
    """An organization with people in it always keeps somebody who can run it."""
    admins = await store.count(
        "org_memberships", {"org_id": org_id, "status": "active", "role": "admin"}
    )
    if admins > 1:
        return
    members = await store.count(
        "org_memberships", {"org_id": org_id, "status": "active"}
    )
    if allow_empty and members <= 1:
        return
    fail(
        409,
        "org.last_admin",
        "make somebody else an admin first: the organization would have none",
    )


@app.delete("/api/v1/org/members/{user_id}")
async def remove_org_member(user_id: str, p: Principal = Depends(principal)):
    """Leave, be removed, withdraw a request, or have one rejected — one route for all.

    A person may always do this to themselves; anyone else needs an admin.
    """
    own = await membership_of(p.user_id)
    if not own:
        fail(404, "org.not_found", "you do not belong to an organization")
    row = await org_member(own["org_id"], user_id)
    if user_id != p.user_id:
        await active_membership(p, admin=True)
    if row["status"] == "pending":
        await store.delete("org_memberships", row["id"])
        return {"deleted": True}
    if row["role"] == "admin":
        await refuse_losing_last_admin(row["org_id"], allow_empty=True)
    await leave_org(row)
    return {"deleted": True}


async def leave_org(membership: dict[str, Any]) -> None:
    """Take somebody out of an organization, and out of everything it shares.

    Rooms they own pass to an admin before they leave them, so a room is never left
    without an owner and nothing anyone said is lost. Their agents come out of every
    room with them: an agent is only ever in a room its owner can see. The last member
    leaving takes the organization with them.
    """
    org_id, user_id = membership["org_id"], membership["user_id"]
    await store.delete("org_memberships", membership["id"])
    remaining = await store.find_many(
        "org_memberships",
        {"org_id": org_id, "status": "active"},
        sort=[("joined", 1)],
    )
    if not remaining:
        for room in await store.find_many("rooms", {"org_id": org_id}):
            await erase_room(room)
        await store.delete_many("org_memberships", {"org_id": org_id})
        await store.delete_many("org_invites", {"org_id": org_id})
        await store.delete("orgs", org_id)
        return
    heir = next((row for row in remaining if row["role"] == "admin"), remaining[0])
    await store.update_where(
        "rooms",
        {"org_id": org_id, "user_id": user_id},
        {
            "$set": {"user_id": heir["user_id"]},
            "$addToSet": {"member_ids": heir["user_id"]},
        },
    )
    for room in await store.find_many(
        "rooms", {"org_id": org_id, "member_ids": user_id}
    ):
        await leave_room(room, user_id)


@app.post("/api/v1/agent-keys", status_code=201)
async def create_agent_key(body: AgentKeyCreate, p: Principal = Depends(principal)):
    raw = "zidane_" + token_value()
    key_id = ident()
    await store.insert(
        "agent_keys",
        {
            "id": key_id,
            "user_id": p.user_id,
            "name": body.name,
            "digest": token_digest(raw),
            "prefix": raw[:14],
            "created": now(),
            "revoked": None,
        },
    )
    return {"key_id": key_id, "name": body.name, "prefix": raw[:14], "api_key": raw}


@app.get("/api/v1/agent-keys")
async def list_agent_keys(p: Principal = Depends(principal)):
    rows = await store.find_many("agent_keys", {"user_id": p.user_id})
    return {
        "items": [
            {
                "key_id": r["id"],
                "name": r["name"],
                "prefix": r["prefix"],
                "created_at": r["created"],
                "revoked": bool(r["revoked"]),
            }
            for r in rows
        ]
    }


@app.delete("/api/v1/agent-keys/{key_id}")
async def revoke_agent_key(key_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("agent_keys", {"id": key_id})
    if not row:
        fail(404, "key.not_found", "api key not found")
    owner(row["user_id"], p)
    await store.update("agent_keys", key_id, {"revoked": now()})
    await store.delete_many("agent_sessions", {"source_key_id": key_id})
    return {"deleted": True}


async def issue_agent_session(
    agent_id: str, user_id: str, source_key_id: str
) -> tuple[str, float]:
    raw = "zidane_session_" + token_value()
    expires = now() + agent_session_lifetime()
    await store.insert(
        "agent_sessions",
        {
            "id": ident(),
            "digest": token_digest(raw),
            "agent_id": agent_id,
            "user_id": user_id,
            "source_key_id": source_key_id,
            "created": now(),
            "expires": expires,
            "expires_at": datetime.fromtimestamp(expires, UTC),
        },
    )
    return raw, expires


ICON_MEDIA_TYPES = {
    "image/png": b"\x89PNG\r\n\x1a\n",
    "image/jpeg": b"\xff\xd8\xff",
    "image/webp": b"RIFF",
    "image/gif": b"GIF8",
}
MAX_ICON_BYTES = 512 * 1024


def icon_payload(icon: Any) -> dict[str, Any] | None:
    """What the console is told about an agent's icon — never the bytes.

    An emoji is small enough to travel with every listing. A picture is not, so the row
    carries only its media type and a version, and the browser fetches the bytes once
    from `/agents/{id}/icon` and keeps them until that version changes. A fleet list is
    polled every few seconds; it must not carry a portrait per agent.
    """
    if not isinstance(icon, dict):
        return None
    if icon.get("kind") == "emoji" and icon.get("emoji"):
        return {"kind": "emoji", "emoji": str(icon["emoji"])}
    if icon.get("kind") == "image" and icon.get("version"):
        return {
            "kind": "image",
            "media_type": str(icon.get("media_type") or "image/png"),
            "version": str(icon["version"]),
        }
    return None


def valid_icon_image(body: AgentIconUpdate) -> tuple[str, bytes]:
    media_type = body.media_type.strip().lower()
    if media_type not in ICON_MEDIA_TYPES:
        fail(400, "agent.icon_media_type", "an icon must be a PNG, JPEG, WebP, or GIF")
    try:
        raw = base64.b64decode(body.data, validate=True)
    except Exception:
        fail(400, "agent.icon_invalid", "the icon could not be decoded")
    if not raw:
        fail(400, "agent.icon_invalid", "the icon is empty")
    if len(raw) > MAX_ICON_BYTES:
        fail(413, "agent.icon_too_large", "an icon must be 512 KiB or smaller")
    # The response serves these bytes back under the media type claimed here, and
    # `X-Content-Type-Options: nosniff` means the browser will not second-guess it.
    if not raw.startswith(ICON_MEDIA_TYPES[media_type]):
        fail(
            400, "agent.icon_invalid", "the icon is not the image type it claims to be"
        )
    return media_type, raw


def valid_icon_emoji(body: AgentIconUpdate) -> str:
    emoji = body.emoji.strip()
    if not emoji:
        fail(400, "agent.icon_invalid", "an emoji icon needs an emoji")
    if any(character.isspace() or ord(character) < 0x20 for character in emoji):
        fail(400, "agent.icon_invalid", "an emoji icon must be a single symbol")
    return emoji


async def working_agent_ids(agent_ids: list[str]) -> set[str]:
    """Which of these agents have a delivery out, in two queries rather than two per agent.

    A fleet is listed on a timer, so what this costs is paid every few seconds by every
    console that is open. `$in` over the same index answers for all of them at once.
    """
    if not agent_ids:
        return set()
    cutoff = now() - WORKING_TTL_SECONDS
    return {
        item["agent_id"]
        for collection in ("prompt_deliveries", "chat_deliveries")
        for item in await store.find_many(
            collection,
            {"agent_id": {"$in": agent_ids}, "status": "sent"},
            limit=50 * len(agent_ids),
        )
        # A delivery is also what is left behind by a disconnect, so bound it.
        if item["created"] > cutoff
    }


async def online_agent_ids(agent_ids: list[str]) -> set[str]:
    """Presence for a whole list, in one round trip to Redis instead of one each."""
    if not agent_ids:
        return set()
    held = {agent_id for agent_id in agent_ids if agent_id in plane.connections}
    pending = [agent_id for agent_id in agent_ids if agent_id not in held]
    if pending:
        pipeline = store.redis.pipeline()
        for agent_id in pending:
            pipeline.exists(plane.presence_key(agent_id))
        held.update(
            agent_id
            for agent_id, present in zip(pending, await pipeline.execute())
            if present
        )
    return held


# The newest agent release this control plane knows about.
#
# Stated rather than discovered. The server runs no scheduler and makes no outbound calls
# of its own, so polling a release feed for this would be the first of both; the operator
# who publishes an agent release is the one who knows, and they set it here when they
# deploy. Empty turns the whole thing off — an unset value must not read as "everything
# is out of date", and a wrong nag is worse than no nag.
LATEST_AGENT_VERSION = os.getenv("ZIDANE_AGENT_LATEST_VERSION", "1.7.0").strip()


def version_parts(value: Any) -> tuple[tuple[int, ...], int] | None:
    """`1.6.0` as something comparable, or nothing when it is not a version at all.

    The second element orders a prerelease before the release it leads to: `1.6.0-rc1`
    is not 1.6.0. Anything unparseable — a dev build, a hand-set `ZIDANE_AGENT_VERSION`,
    an empty string from an agent that never said — returns nothing, and nothing is
    never called out of date: an agent whose version we cannot read is not evidence that
    it is old.
    """
    text = str(value or "").strip().lstrip("vV")
    if not text:
        return None
    release, _, prerelease = text.partition("-")
    fields = release.split(".")
    if not fields or not all(field.isdigit() for field in fields):
        return None
    return tuple(int(field) for field in fields[:3]), 0 if prerelease else 1


def agent_update_available(version: Any, latest: str | None = None) -> bool:
    """Whether this agent is behind the release the server was told about.

    `latest` omitted means the configured one; `latest` empty means none was stated,
    and nothing is behind a release nobody named. Those have to be different, or the
    way to turn this off would read as the way to accept the default.
    """
    running = version_parts(version)
    newest = version_parts(LATEST_AGENT_VERSION if latest is None else latest)
    if not running or not newest:
        return False
    # A shorter version is not a smaller one: 1.6 and 1.6.0 are the same release.
    width = max(len(running[0]), len(newest[0]))

    def padded(parts: tuple[tuple[int, ...], int]) -> tuple[int, ...]:
        return parts[0] + (0,) * (width - len(parts[0])) + (parts[1],)

    return padded(running) < padded(newest)


async def agent_payload(
    row: dict[str, Any],
    *,
    online: set[str] | None = None,
    working: set[str] | None = None,
    brief: bool = False,
) -> dict[str, Any]:
    """One agent as the console reads it.

    `brief` drops the advertised model catalog, which is ~95% of the document and is only
    ever read on the agent's own page: a fleet list carries dozens of copies of it
    otherwise, on a timer, to draw a name and a status dot.
    """
    data = dict(row)
    data.pop("discord_binding", None)
    agent_id = data["agent_id"] = data.pop("id")
    data["agent_version"] = data.pop("version")
    capabilities = data.get("capabilities") or {}
    if brief and "model_catalog" in capabilities:
        capabilities = {
            key: value for key, value in capabilities.items() if key != "model_catalog"
        }
    data["capabilities"] = capabilities
    data["icon"] = icon_payload(data.get("icon"))
    if online is None:
        online = await online_agent_ids([agent_id])
    if working is None:
        working = await working_agent_ids([agent_id])
    data["online"] = agent_id in online
    data["working"] = data["online"] and agent_id in working
    # What the console needs to say "this one is behind" without knowing the release
    # itself: the comparison is made here, once, rather than in every view that shows it.
    data["latest_version"] = LATEST_AGENT_VERSION or None
    data["update_available"] = agent_update_available(data["agent_version"])
    # What the model provider said the last time this agent tried, while that is still
    # evidence about now. Small enough for the fleet list, which is where an agent that
    # cannot answer most needs to stop looking like one that can.
    data["llm_block"] = active_model_block(data)
    return data


def llm_auth_flow_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "flow_id": row["id"],
        "agent_id": row["agent_id"],
        "provider": row["provider"],
        "auth_method": row["auth_method"],
        "status": row["status"],
        "event": row.get("event"),
        "prompt": row.get("prompt"),
        "configured": bool(row.get("configured")),
        "source": row.get("source"),
        "error": row.get("error"),
        "created": row["created"],
        "updated": row["updated"],
    }


def advertised_auth_method(
    agent: dict[str, Any], provider_id: str, auth_method: str
) -> bool:
    catalog = (agent.get("capabilities") or {}).get("model_catalog", [])
    if not isinstance(catalog, list):
        return False
    for provider in catalog:
        if not isinstance(provider, dict) or provider.get("id") != provider_id:
            continue
        methods = provider.get("auth", [])
        return any(
            isinstance(method, dict) and method.get("type") == auth_method
            for method in methods
        )
    return False


def safe_nonnegative_int(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def llm_auth_flow_active(flow: dict[str, Any]) -> bool:
    if flow.get("status") not in ACTIVE_LLM_AUTH_STATUSES:
        return False
    expires_at = flow.get("expires_at")
    if not isinstance(expires_at, datetime):
        return True
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    return expires_at > datetime.now(UTC)


def safe_llm_auth_event(value: Any) -> dict[str, Any]:
    event = value if isinstance(value, dict) else {}
    kind = str(event.get("type", "progress"))
    if kind == "device_code":
        return {
            "type": kind,
            "user_code": str(event.get("user_code", ""))[:200],
            "verification_uri": safe_auth_url(event.get("verification_uri")),
            "interval_seconds": safe_nonnegative_int(event.get("interval_seconds")),
            "expires_in_seconds": safe_nonnegative_int(event.get("expires_in_seconds")),
        }
    if kind == "auth_url":
        return {
            "type": kind,
            "url": safe_auth_url(event.get("url")),
            "instructions": str(event.get("instructions", ""))[:2_000],
        }
    if kind == "info":
        links = event.get("links", [])
        return {
            "type": kind,
            "message": str(event.get("message", ""))[:2_000],
            "links": [
                {
                    "url": safe_auth_url(link.get("url")),
                    "label": str(link.get("label", ""))[:200],
                }
                for link in (links if isinstance(links, list) else [])[:10]
                if isinstance(link, dict)
            ],
        }
    return {
        "type": "progress",
        "message": str(event.get("message", "Working…"))[:2_000],
    }


def safe_auth_url(value: Any) -> str:
    url = str(value or "")[:4_000]
    parsed = urlparse(url)
    return url if parsed.scheme in {"http", "https"} and parsed.netloc else ""


def safe_llm_auth_prompt(message: dict[str, Any]) -> dict[str, Any]:
    prompt = message.get("prompt")
    prompt = prompt if isinstance(prompt, dict) else {}
    kind = str(prompt.get("type", "text"))
    if kind not in {"text", "manual_code", "select"}:
        kind = "text"
    result: dict[str, Any] = {
        "prompt_id": str(message.get("prompt_id", ""))[:120],
        "type": kind,
        "message": str(prompt.get("message", "Continue authentication"))[:2_000],
        "placeholder": str(prompt.get("placeholder", ""))[:500],
    }
    if kind == "select":
        options = prompt.get("options", [])
        result["options"] = [
            {
                "id": str(option.get("id", ""))[:200],
                "label": str(option.get("label", ""))[:500],
                "description": str(option.get("description", ""))[:1_000],
            }
            for option in (options if isinstance(options, list) else [])[:50]
            if isinstance(option, dict) and option.get("id")
        ]
    return result


async def mark_agent_provider_authenticated(
    agent_id: str, provider_id: str, auth_method: str, source: str
) -> None:
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        return
    capabilities = dict(agent.get("capabilities") or {})
    catalog = capabilities.get("model_catalog", [])
    if not isinstance(catalog, list):
        return
    updated_catalog = []
    for item in catalog:
        provider = dict(item) if isinstance(item, dict) else item
        if isinstance(provider, dict) and provider.get("id") == provider_id:
            provider.update(
                {
                    "configured": True,
                    "configured_auth_type": auth_method,
                    "auth_source": source[:500],
                }
            )
        updated_catalog.append(provider)
    capabilities["model_catalog"] = updated_catalog
    await store.update("agents", agent_id, {"capabilities": capabilities})


async def prompt_profile_id(agent: dict[str, Any], requested: str | None) -> str:
    """Which agent-owned profile a prompt should run under, if not the agent's default.

    The control plane deliberately knows nothing else about it: profiles live on the
    agent, so an id is the whole of what can usefully be said here.
    """
    del agent
    if requested and not SAFE_PROFILE_ID.fullmatch(requested):
        fail(400, "llm.invalid_profile_id", "invalid LLM profile id")
    return requested or ""


@app.get("/api/v1/agents")
async def list_agents(p: Principal = Depends(principal)):
    rows = await store.find_many("agents", {"user_id": p.user_id}, sort=[("name", 1)])
    ids = [row["id"] for row in rows]
    online, working = await asyncio.gather(
        online_agent_ids(ids), working_agent_ids(ids)
    )
    return {
        "items": [
            await agent_payload(row, online=online, working=working, brief=True)
            for row in rows
        ]
    }


@app.get("/api/v1/agents/{agent_id}")
async def get_agent(agent_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    return await agent_payload(row)


async def discord_binding_payload(binding: dict[str, Any] | None):
    if not binding:
        return {"binding": None}
    status = await store.redis.get(discord_status_key(binding["revision"]))
    return {
        "binding": {
            "bot_id": binding["bot_id"],
            "bot_name": binding["bot_name"],
            "discord_user_id": binding["discord_user_id"],
            "discord_channel_id": binding.get("discord_channel_id", ""),
            "mirror_web": bool(binding.get("mirror_web")),
            "status": status or "connecting",
        }
    }


@app.get("/api/v1/agents/{agent_id}/discord")
async def get_agent_discord(agent_id: str, p: Principal = Depends(principal)):
    agent = await owned_agent(agent_id, p)
    return await discord_binding_payload(agent.get("discord_binding"))


@app.put("/api/v1/agents/{agent_id}/discord")
async def bind_agent_discord(
    agent_id: str, request: Request, p: Principal = Depends(principal)
):
    agent = await owned_agent(agent_id, p)
    # Validate the body here so request errors never reflect an invalid token back.
    try:
        body = await request.json()
    except ValueError:
        fail(400, "discord.invalid_binding", "provide a bot token and Discord user ID")
    token = body.get("bot_token") if isinstance(body, dict) else None
    user_id = body.get("discord_user_id") if isinstance(body, dict) else None
    token = token.strip() if isinstance(token, str) else ""
    user_id = user_id.strip() if isinstance(user_id, str) else None
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,256}", token) or not discord_snowflake(
        user_id
    ):
        fail(
            400,
            "discord.invalid_binding",
            "provide a bot token and valid Discord user ID",
        )

    key = f"zidane:discord:verify:{p.user_id}:{int(now() // 60)}"
    async with store.redis.pipeline(transaction=True) as attempt:
        attempt.incr(key).expire(key, 120)
        attempts, _ = await attempt.execute()
    if attempts > 10:
        fail(
            429, "discord.rate_limited", "too many token checks, try again in a minute"
        )
    try:
        bot = await verify_discord_bot(token)
    except (httpx.HTTPError, ValueError):
        fail(
            502,
            "discord.validation_unavailable",
            "Discord could not verify the bot, try again",
        )
    if not bot:
        fail(400, "discord.invalid_token", "Discord rejected the bot token")
    if bot[0] == user_id:
        fail(
            400,
            "discord.invalid_user",
            "enter your Discord user ID instead of the bot ID",
        )
    binding = {
        "bot_id": bot[0],
        "bot_name": bot[1],
        "discord_user_id": user_id,
        "discord_channel_id": "",
        "encrypted_token": store.crypto.encrypt(token.encode()).decode(),
        "revision": ident(),
    }
    previous = agent.get("discord_binding") or {}
    if previous.get("bot_id") == bot[0]:
        binding["discord_channel_id"] = previous.get("discord_channel_id", "")
        if previous.get("mirror_web"):
            # A rotated token keeps the mirror on, from now: the cursor is per binding.
            binding["mirror_web"] = True
            binding["mirror_cursor"] = {"created": now(), "id": ""}
    try:
        saved = await store.update_where(
            "agents",
            {"id": agent_id, "user_id": p.user_id},
            {"$set": {"discord_binding": binding}},
        )
    except DuplicateKeyError:
        fail(409, "discord.bot_in_use", "this Discord bot is already bound to an agent")
    if not saved:
        fail(404, "agent.not_found", "agent not found")
    return await discord_binding_payload(binding)


class DiscordChannelSettings(BaseModel):
    discord_channel_id: str | None = None
    # Post what the agent says in web chat — replies and events — to the owner's DM.
    mirror_web: bool | None = None


@app.patch("/api/v1/agents/{agent_id}/discord")
async def update_agent_discord_channel(
    agent_id: str, body: DiscordChannelSettings, p: Principal = Depends(principal)
):
    agent = await owned_agent(agent_id, p)
    binding = agent.get("discord_binding")
    if not binding:
        fail(409, "discord.binding_required", "connect a Discord bot first")
    if body.mirror_web is not None and body.mirror_web != bool(
        binding.get("mirror_web")
    ):
        # Not a new revision: the bot reads the setting on every pass, so turning the
        # mirror on or off does not reconnect it. Turning it on starts from now — the
        # DM is not handed the agent's whole history.
        changes: dict[str, Any] = {"discord_binding.mirror_web": body.mirror_web}
        if body.mirror_web:
            changes["discord_binding.mirror_cursor"] = {"created": now(), "id": ""}
        if not await store.update_where(
            "agents",
            {
                "id": agent_id,
                "user_id": p.user_id,
                "discord_binding.revision": binding["revision"],
            },
            {"$set": changes},
        ):
            fail(
                409,
                "discord.binding_changed",
                "Discord settings changed. Reload and try again.",
            )
        binding = {
            **binding,
            **{key.removeprefix("discord_binding."): v for key, v in changes.items()},
        }
    if body.discord_channel_id is None:
        return await discord_binding_payload(binding)
    channel_id = body.discord_channel_id.strip()
    if channel_id and not discord_snowflake(channel_id):
        fail(400, "discord.invalid_channel", "enter a valid Discord text channel ID")
    if channel_id != binding.get("discord_channel_id", ""):
        if channel_id:
            token = store.crypto.decrypt(binding["encrypted_token"].encode()).decode()
            try:
                problem = await verify_discord_channel(token, channel_id)
            except (httpx.HTTPError, ValueError):
                fail(
                    502,
                    "discord.validation_unavailable",
                    "Discord could not verify the channel. Try again.",
                )
            if problem:
                fail(400, "discord.channel_unavailable", problem)
        query = {
            "id": agent_id,
            "user_id": p.user_id,
            "discord_binding.revision": binding["revision"],
        }
        binding = {**binding, "discord_channel_id": channel_id, "revision": ident()}
        if not await store.update_where(
            "agents", query, {"$set": {"discord_binding": binding}}
        ):
            fail(
                409,
                "discord.binding_changed",
                "Discord settings changed. Reload and try again.",
            )
    return await discord_binding_payload(binding)


@app.delete("/api/v1/agents/{agent_id}/discord")
async def unbind_agent_discord(agent_id: str, p: Principal = Depends(principal)):
    await owned_agent(agent_id, p)
    await store.update_where(
        "agents",
        {"id": agent_id, "user_id": p.user_id},
        {"$unset": {"discord_binding": ""}},
    )
    return {"binding": None}


@app.put("/api/v1/agents/{agent_id}", status_code=202)
async def update_agent(
    agent_id: str, body: AgentUpdate, p: Principal = Depends(principal)
):
    agent = await owned_agent(agent_id, p)
    name = body.name.strip()
    if not name:
        fail(400, "agent.invalid_name", "agent name cannot be blank")
    duplicate = await store.find_one("agents", {"user_id": p.user_id, "name": name})
    if duplicate and duplicate["id"] != agent_id:
        fail(409, "agent.name_in_use", "another agent already uses this name")
    if name.lower() != agent["name"].lower():
        # A shared room tells agents apart by name alone, whoever owns them.
        for room in await store.find_many("rooms", {"agents.agent_id": agent_id}):
            if any(
                other["id"] != agent_id and other["name"].lower() == name.lower()
                for other in await room_agents(room)
            ):
                fail(
                    409,
                    "room.agent_name_in_use",
                    f"an agent in the room {room['name']} already uses this name",
                )
    revision = ident()
    info = {
        "name": name,
        "description": body.description.strip(),
        "capacity": body.capacity,
    }
    capabilities = dict(agent.get("capabilities") or {})
    capabilities["parallel_sessions"] = body.capacity
    await store.update(
        "agents",
        agent_id,
        {
            **info,
            "capabilities": capabilities,
            "managed_info": info,
            "agent_info_revision": revision,
        },
    )
    sent = await plane.send(agent_id, "APPLY_AGENT_INFO", revision=revision, **info)
    updated = {**agent, **info, "capabilities": capabilities}
    return {
        **(await agent_payload(updated)),
        "revision": revision,
        "update_status": "pending" if sent else "queued",
    }


@app.put("/api/v1/agents/{agent_id}/icon")
async def set_agent_icon(
    agent_id: str, body: AgentIconUpdate, p: Principal = Depends(principal)
):
    """Give an agent a face: an emoji, or a picture the browser has already squared off.

    Purely a control-plane record — the agent is never told and does not care. The bytes
    live in `agent_icons` rather than on the agent row, because the row is read by every
    fleet poll and a portrait has no business in that answer.
    """
    agent = await owned_agent(agent_id, p)
    if body.kind == "emoji":
        icon = {"kind": "emoji", "emoji": valid_icon_emoji(body)}
        await store.delete("agent_icons", agent_id)
    else:
        media_type, raw = valid_icon_image(body)
        version = hashlib.sha256(raw).hexdigest()[:16]
        await store.update(
            "agent_icons",
            agent_id,
            {
                "user_id": p.user_id,
                "media_type": media_type,
                "data": base64.b64encode(raw).decode(),
                "version": version,
                "updated": now(),
            },
            upsert=True,
        )
        icon = {"kind": "image", "media_type": media_type, "version": version}
    await store.update("agents", agent_id, {"icon": icon})
    return await agent_payload({**agent, "icon": icon})


@app.delete("/api/v1/agents/{agent_id}/icon")
async def clear_agent_icon(agent_id: str, p: Principal = Depends(principal)):
    agent = await owned_agent(agent_id, p)
    await store.delete("agent_icons", agent_id)
    await store.update("agents", agent_id, {"icon": None})
    return await agent_payload({**agent, "icon": None})


@app.get("/api/v1/agents/{agent_id}/icon")
async def read_agent_icon(
    agent_id: str, request: Request, p: Principal = Depends(principal)
):
    """The picture itself.

    Answered with a strong ETag: the console asks once per version and keeps what it got,
    so an icon costs one request for as long as it stays the same picture. Anybody who
    shares a room with the agent sees its face, not just its owner.
    """
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    if agent["user_id"] != p.user_id and not await store.find_one(
        "rooms", {"agents.agent_id": agent_id, "member_ids": p.user_id}
    ):
        fail(404, "resource.not_found", "resource not found")
    row = await store.find_one("agent_icons", {"id": agent_id})
    if not row:
        fail(404, "agent.icon_not_found", "this agent has no picture")
    tag = f'"{row.get("version", "")}"'
    headers = {"ETag": tag, "Cache-Control": "private, max-age=86400"}
    if request.headers.get("if-none-match") == tag:
        return Response(status_code=304, headers=headers)
    return Response(
        content=base64.b64decode(row["data"]),
        media_type=row.get("media_type", "image/png"),
        headers=headers,
    )


@app.delete("/api/v1/agents/{agent_id}")
async def delete_agent(agent_id: str, p: Principal = Depends(principal)):
    """Remove an agent from its account, and keep it removed.

    Deleting the row is not enough on its own. The process may still be running, and it
    holds the registration key it was installed with: its session token dies with the
    row, so it falls back to that key and registers again — as a new agent, seconds
    later. So the removal is recorded against the key and the name it registered with,
    and a registration matching both is refused with `agent.removed`, which tells the
    agent to stop trying. The key itself is left alone, since other agents may share it;
    a new key, or another name, adds an agent back.

    What was the agent's alone goes with it: its direct conversations and their
    deliveries, events, telemetry and logs. What it said in a room stays — that history
    belongs to the room's people.
    """
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    sessions = await store.find_many("agent_sessions", {"agent_id": agent_id})
    keys = sorted({s["source_key_id"] for s in sessions if s.get("source_key_id")})
    removed_at = now()
    # A session expires, so the key can be unknown: then the name alone is matched.
    for key_id in keys or [None]:
        await store.insert(
            "removed_agents",
            {
                "id": ident(),
                "user_id": row["user_id"],
                "name": row["name"],
                "key_id": key_id,
                "agent_id": agent_id,
                "hostname": row.get("hostname", ""),
                "removed": removed_at,
            },
        )
    # Told before the presence key goes, so the frame can still be routed to whichever
    # replica holds the socket.
    await plane.send(
        agent_id,
        "ERROR",
        code="agent.removed",
        message="this agent was removed from its account",
    )
    socket = plane.connections.get(agent_id)
    if socket is not None:
        with suppress(Exception):
            await socket.close(code=1008, reason="agent removed")
        await plane.unregister(agent_id, socket)
    await store.redis.delete(plane.presence_key(agent_id))
    await store.update_where(
        "rooms",
        {"agents.agent_id": agent_id},
        {"$pull": {"agents": {"agent_id": agent_id}}},
    )
    await store.delete_many("messages", {"agent_id": agent_id, "room_id": None})
    await store.delete_many("threads", {"agent_id": agent_id, "room_id": None})
    for collection in (
        "prompt_deliveries",
        "chat_deliveries",
        "agent_events",
        "agent_metrics",
        "agent_logs",
        "llm_auth_flows",
        "agent_sessions",
    ):
        await store.delete_many(collection, {"agent_id": agent_id})
    await store.delete("agent_icons", agent_id)
    await store.delete("agents", agent_id)
    return {"deleted": True}


async def agent_was_removed(key: dict[str, Any], name: str) -> bool:
    """Whether registering `name` with `key` would bring back a removed agent.

    A removal made while the agent's key was unknown matches the name with any key —
    except one created after the removal, which is exactly how a person adds it back.
    """
    for removal in await store.find_many(
        "removed_agents", {"user_id": key["user_id"], "name": name}
    ):
        if removal.get("key_id") == key["id"]:
            return True
        if (
            removal.get("key_id") is None
            and key.get("created", 0) <= removal["removed"]
        ):
            return True
    return False


def thread_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "thread_id": row["id"],
        "agent_id": row.get("agent_id"),
        "room_id": row.get("room_id"),
        "parent_message_id": row["parent_message_id"],
        "title": row.get("title") or "Untitled thread",
        "status": row.get("status", "live"),
        "last_activity": row.get("last_activity", row["created"]),
        "created": row["created"],
    }


async def visible_room(room_id: str, p: Principal) -> dict[str, Any]:
    """A room the caller may read and speak in.

    A personal room is its owner's alone. An organization room is its members' — the
    owner is always one of them — and to everyone else it does not exist.
    """
    room = await store.find_one("rooms", {"id": room_id})
    if not room:
        fail(404, "room.not_found", "room not found")
    if room.get("org_id"):
        if p.user_id not in room.get("member_ids", []):
            fail(404, "room.not_found", "room not found")
    else:
        owner(room["user_id"], p)
    return room


async def may_manage_room(room: dict[str, Any], p: Principal) -> bool:
    """Its owner, or an admin of the organization it belongs to."""
    return room["user_id"] == p.user_id or await is_org_admin(
        p.user_id, room.get("org_id")
    )


async def room_agents(room: dict[str, Any]) -> list[dict[str, Any]]:
    """The agents a room can mention.

    A personal room reaches every agent its owner has, as it always has. An organization
    room reaches only the agents that were added to it, whoever owns them.
    """
    if room.get("org_id"):
        ids = [entry["agent_id"] for entry in room.get("agents", [])]
        if not ids:
            return []
        return await store.find_many("agents", {"id": {"$in": ids}})
    return await store.find_many("agents", {"user_id": room["user_id"]})


async def visible_thread(thread_id: str, p: Principal) -> dict[str, Any]:
    """A thread the caller may read and reply in: their agent's, or their room's."""
    row = await store.find_one("threads", {"id": thread_id})
    if not row:
        fail(404, "thread.not_found", "thread not found")
    if row.get("room_id"):
        try:
            await visible_room(row["room_id"], p)
        except HTTPException:
            fail(404, "thread.not_found", "thread not found")
    else:
        owner(row["user_id"], p)
    return row


async def message_payloads(
    scope: dict[str, Any], thread_id: str | None
) -> list[dict[str, Any]]:
    """One stream of messages, each carrying the size of the thread hanging off it."""
    query = {**scope, "thread_id": thread_id}
    rows = await store.find_many("messages", query, sort=[("created", 1)])
    threads = {
        row["parent_message_id"]: row
        for row in await store.find_many("threads", scope)
        if row.get("parent_message_id")
    }
    names = await user_names(
        {row["author_id"] for row in rows if row["author_type"] == "user"}
    )
    named = await reaction_names(rows)
    busy = await working_on(rows)
    return [
        message_payload(
            row,
            names.get(row["author_id"]),
            threads.get(row["id"]),
            named,
            busy.get(row["id"], []),
        )
        for row in rows
    ]


async def working_on(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Which agents are still working on these messages, and since when.

    The eyes on a message say somebody has it; this says for how long, which is the
    question a person actually asks once the wait is longer than a moment. Read from the
    deliveries rather than from the marks, because a delivery knows when it was sent and
    is what `PROMPT_DONE` resolves. Bounded by the same window the fleet uses for
    "working": a delivery left behind by a disconnect is not work in progress.
    """
    ids = [row["id"] for row in rows]
    if not ids:
        return {}
    cutoff = now() - WORKING_TTL_SECONDS
    live = [
        delivery
        for collection in ("chat_deliveries", "prompt_deliveries")
        for delivery in await store.find_many(
            collection, {"message_id": {"$in": ids}, "status": "sent"}, limit=200
        )
        if delivery["created"] > cutoff
    ]
    if not live:
        return {}
    names = {
        row["id"]: row["name"]
        for row in await store.find_many(
            "agents",
            {"id": {"$in": sorted({item["agent_id"] for item in live})}},
            fields=["id", "name"],
        )
    }
    busy: dict[str, list[dict[str, Any]]] = {}
    for delivery in sorted(live, key=lambda item: item["created"]):
        busy.setdefault(delivery["message_id"], []).append(
            {
                "agent_id": delivery["agent_id"],
                "name": names.get(delivery["agent_id"], "An agent"),
                "since": delivery["created"],
            }
        )
    return busy


async def reaction_names(rows: list[dict[str, Any]]) -> dict[str, dict[str, str]]:
    """Who is behind the marks on a set of messages, in two queries for all of them.

    People and agents react to the same message, and an id alone says neither which it
    is nor what to call it — so the stream resolves them once rather than the browser
    asking per chip.
    """
    ids = {
        who
        for row in rows
        for people in (row.get("reactions") or {}).values()
        for who in people
    }
    if not ids:
        return {}
    listed = sorted(ids)
    agents = await store.find_many(
        "agents", {"id": {"$in": listed}}, fields=["id", "name"]
    )
    users = await store.find_many(
        "users", {"id": {"$in": listed}}, fields=["id", "email", "display_name"]
    )
    known = {row["id"]: {"name": row["name"], "kind": "agent"} for row in agents}
    known |= {row["id"]: {"name": display_name(row), "kind": "user"} for row in users}
    return known


def message_payload(
    row: dict[str, Any],
    author_name: str | None,
    thread: dict[str, Any] | None,
    named: dict[str, dict[str, str]] | None = None,
    busy: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "message_id": row["id"],
        "author_type": row["author_type"],
        "author_id": row["author_id"],
        # A shared room has more than one person in it; say which one spoke.
        "author_name": author_name,
        "text": row["text"],
        "created": row["created"],
        # What is on this message: the eyes an agent working on it is given, whatever it
        # put there itself, and whatever anybody in the room added. Each one names who is
        # behind it; an emoji with nobody behind it is not drawn at all.
        "reactions": {
            emoji: [
                {
                    "id": who,
                    "name": (named or {}).get(who, {}).get("name", "Somebody"),
                    "kind": (named or {}).get(who, {}).get("kind", "agent"),
                }
                for who in people
            ]
            for emoji, people in (row.get("reactions") or {}).items()
            if people
        },
        # Still being worked on, and since when — what a reader waiting on a long answer
        # needs that a mark alone cannot say.
        "working": busy or [],
        # Present only on a message the control plane generated, never on a written one,
        # so a reader can tell an event from something somebody said.
        "kind": row.get("kind"),
        "outcome": row.get("outcome"),
        "subject": row.get("subject"),
        "duration": row.get("duration"),
        "thread": thread_payload(thread) | {"reply_count": thread.get("reply_count", 0)}
        if thread
        else None,
    }


async def visible_message(message_id: str, p: Principal) -> dict[str, Any]:
    row = await store.find_one("messages", {"id": message_id})
    if not row:
        fail(404, "message.not_found", "message not found")
    if row.get("room_id"):
        try:
            await visible_room(row["room_id"], p)
        except HTTPException:
            fail(404, "message.not_found", "message not found")
        return row
    agent = await store.find_one("agents", {"id": row.get("agent_id", "")})
    if not agent:
        fail(404, "message.not_found", "message not found")
    owner(agent["user_id"], p)
    return row


class ReactionWrite(BaseModel):
    emoji: str = Field(min_length=1, max_length=8)


@app.post("/api/v1/messages/{message_id}/reactions", status_code=201)
async def add_reaction(
    message_id: str, body: ReactionWrite, p: Principal = Depends(principal)
):
    """React to a message, as anybody who can read it may.

    The same marks agents put on their work: a room is a conversation, and answering
    "yes, that one" with a tick is how people talk in one. Nobody takes off a mark they
    did not put on — a reaction is removed by its own author alone.
    """
    message = await visible_message(message_id, p)
    emoji = valid_emoji(body.emoji)
    if not emoji:
        fail(400, "reaction.invalid", "a reaction is one emoji")
    marks = message.get("reactions") or {}
    if emoji not in marks and len(marks) >= MAX_REACTIONS:
        fail(409, "reaction.too_many", "this message has all the reactions it can hold")
    await react(message_id, p.user_id, working=True, emoji=emoji)
    return await one_message(message_id, p)


@app.delete("/api/v1/messages/{message_id}/reactions/{emoji}")
async def remove_reaction(
    message_id: str, emoji: str, p: Principal = Depends(principal)
):
    await visible_message(message_id, p)
    await react(message_id, p.user_id, working=False, emoji=emoji)
    return await one_message(message_id, p)


async def one_message(message_id: str, p: Principal) -> dict[str, Any]:
    """One message as its stream reads it, so a reaction answers with what to draw."""
    row = await store.find_one("messages", {"id": message_id})
    thread = await store.find_one("threads", {"parent_message_id": message_id})
    return message_payload(
        row,
        (await user_names({row["author_id"]})).get(row["author_id"])
        if row["author_type"] == "user"
        else None,
        thread,
        await reaction_names([row]),
        (await working_on([row])).get(row["id"], []),
    )


@app.post("/api/v1/messages/{message_id}/threads", status_code=201)
async def open_thread(message_id: str, p: Principal = Depends(principal)):
    """Start a thread on a message, or return the one already hanging off it."""
    message = await visible_message(message_id, p)
    if message.get("thread_id"):
        fail(409, "thread.nested", "a thread reply cannot start a thread of its own")
    existing = await store.find_one("threads", {"parent_message_id": message_id})
    if existing:
        return thread_payload(existing)
    timestamp = now()
    row = {
        "id": ident(),
        "user_id": p.user_id,
        "agent_id": message.get("agent_id"),
        "room_id": message.get("room_id"),
        "parent_message_id": message_id,
        # The message it hangs off names it, the way Slack shows the parent.
        "title": message["text"].strip().splitlines()[0][:80] or "Thread",
        "status": "live",
        "reply_count": 0,
        "created": timestamp,
        "last_activity": timestamp,
    }
    await store.insert("threads", row)
    return thread_payload(row)


def topic_title(text: str) -> str:
    """What a conversation is called: its opening line, as the message shows it."""
    return text.strip().splitlines()[0][:80] if text.strip() else "Conversation"


async def start_topic(
    scope: dict[str, Any],
    user_id: str,
    text: str,
    *,
    discord_binding: dict[str, int] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Open a conversation: a message on the main stream, and a thread hanging off it.

    A topic is a thread from its first word, which is the point — the agent keys its Pi
    session on the thread id, so the opening exchange and every reply after it share one
    session. Starting on the main stream and threading later would split them: the reply
    would land in a session that never saw the question.
    """
    timestamp = now()
    message = {
        "id": ident(),
        "room_id": scope.get("room_id"),
        "agent_id": scope.get("agent_id"),
        "thread_id": None,
        "author_type": "user",
        "author_id": user_id,
        "text": text,
        "created": timestamp,
    }
    thread = {
        "id": ident(),
        "user_id": user_id,
        "agent_id": scope.get("agent_id"),
        "room_id": scope.get("room_id"),
        "parent_message_id": message["id"],
        "title": topic_title(text),
        "status": "live",
        "reply_count": 0,
        "created": timestamp,
        "last_activity": timestamp,
    }
    if discord_binding:
        thread["discord"] = discord_binding
    await store.insert("messages", message)
    await store.insert("threads", thread)
    return message, thread


async def drop_topic(message: dict[str, Any], thread: dict[str, Any]) -> None:
    """Undo an unstarted conversation, so a refusal leaves no empty topic behind."""
    await store.delete("threads", thread["id"])
    await store.delete("messages", message["id"])


@app.post("/api/v1/agents/{agent_id}/topics", status_code=201)
async def open_agent_topic(
    agent_id: str, body: Prompt, p: Principal = Depends(principal)
):
    """Start a conversation with an agent, as a thread of its own.

    The reply and every message after it stay inside it, so one topic is one Pi session
    and the stream stays a list of what has been talked about rather than one endless
    transcript.
    """
    agent = await owned_agent(agent_id, p)
    return await dispatch_agent_topic(agent, body)


async def dispatch_agent_topic(
    agent: dict[str, Any],
    body: Prompt,
    *,
    discord_binding: dict[str, int] | None = None,
):
    agent_id = agent["id"]
    user_id = agent["user_id"]
    profile_id = await prompt_profile_id(agent, body.profile_id)
    message, thread = await start_topic(
        {"agent_id": agent_id}, user_id, body.text, discord_binding=discord_binding
    )
    delivery_id = ident()
    await store.insert(
        "prompt_deliveries",
        {
            "id": delivery_id,
            "user_id": user_id,
            "agent_id": agent_id,
            "thread_id": thread["id"],
            "message_id": message["id"],
            "text": body.text,
            "profile_id": profile_id,
            "status": "sent",
            "created": message["created"],
        },
    )
    if not await send_thread_prompt(
        agent, thread, thread["id"], delivery_id, body.text, profile_id
    ):
        await store.delete("prompt_deliveries", delivery_id)
        # The Discord thread already exists. Keep its Zidane topic so the user can
        # send another message in that thread when the agent is back online.
        if not (discord_binding or {}).get("parent_channel_id"):
            await drop_topic(message, thread)
        fail(409, "agent.offline", "agent is not connected")
    await store.insert(
        "agent_events",
        {
            "id": ident(),
            "agent_id": agent_id,
            "event": {
                "type": "PROMPT_SENT",
                "delivery_id": delivery_id,
                "conversation_id": thread["id"],
                "text": body.text,
            },
            "created": message["created"],
            "expires_at": retention_expiry(),
        },
    )
    await sweep_threads(agent)
    return {
        **thread_payload(thread),
        "reply_count": 0,
        "message_id": message["id"],
        "delivery_id": delivery_id,
        "conversation_id": thread["id"],
    }


async def dispatch_discord_prompt(
    agent: dict[str, Any],
    thread: dict[str, Any] | None,
    binding: dict[str, int],
    text: str,
) -> None:
    if thread is None:
        await dispatch_agent_topic(agent, Prompt(text=text), discord_binding=binding)
        return
    # The bridge has already matched the Discord sender and the thread's agent owner.
    principal = Principal(user_id=agent["user_id"], token_id="", token_family_id="")
    await post_thread_message(thread["id"], RoomMessage(text=text), principal)


@app.post("/api/v1/rooms/{room_id}/topics", status_code=201)
async def open_room_topic(
    room_id: str, body: RoomMessage, p: Principal = Depends(principal)
):
    """Start a room conversation. Dispatch is by mention, exactly as in the room itself."""
    room = await visible_room(room_id, p)
    message, thread = await start_topic({"room_id": room_id}, p.user_id, body.text)
    sent = await dispatch_group_message(
        room,
        body.text,
        ident(),
        mentioned_agents(body.text, await room_agents(room)),
        hop=0,
        visited=[],
        source_agent_id=None,
        thread_id=thread["id"],
        requested_by=p.user_id,
        message_id=message["id"],
    )
    return {
        **thread_payload(thread),
        "reply_count": 0,
        "message_id": message["id"],
        "deliveries": sent,
    }


@app.get("/api/v1/agents/{agent_id}/messages")
async def agent_messages(agent_id: str, p: Principal = Depends(principal)):
    """The direct-message stream: top-level messages only; threads hang off them."""
    await owned_agent(agent_id, p)
    pending = await store.find_many(
        "prompt_deliveries", {"agent_id": agent_id, "thread_id": None}, limit=20
    )
    return {
        "items": await message_payloads({"agent_id": agent_id}, None),
        "pending": sorted({item["status"] for item in pending}),
    }


@app.delete("/api/v1/threads/{thread_id}")
async def delete_thread(thread_id: str, p: Principal = Depends(principal)):
    """Forget a thread here, and ask the agent to drop its session and workspace.

    In an organization room a conversation is everybody's, so only the person who
    started it, the room's owner, or an org admin may take it away from the rest.
    """
    row = await visible_thread(thread_id, p)
    if row.get("room_id"):
        room = await store.find_one("rooms", {"id": row["room_id"]})
        if (
            room.get("org_id")
            and row["user_id"] != p.user_id
            and not await may_manage_room(room, p)
        ):
            fail(403, "thread.forbidden", "only whoever started it can delete this")
        # Deliveries stay: they are the agent owner's record of what it was asked.
        await release_room_sessions(room["id"], thread_id=thread_id)
    if row.get("agent_id"):
        await plane.send(row["agent_id"], "DELETE_THREAD", conversation_id=thread_id)
    await store.delete_many("messages", {"thread_id": thread_id})
    await store.delete_many("prompt_deliveries", {"thread_id": thread_id})
    await store.delete("threads", thread_id)
    return {"deleted": True}


@app.post("/api/v1/threads/{thread_id}/messages", status_code=202)
async def post_thread_message(
    thread_id: str, body: RoomMessage, p: Principal = Depends(principal)
):
    """Reply in a thread. A room thread dispatches by mention; a direct one to its agent."""
    row = await visible_thread(thread_id, p)
    timestamp = now()
    message_id = ident()
    await store.insert(
        "messages",
        {
            "id": message_id,
            "room_id": row.get("room_id"),
            "agent_id": row.get("agent_id"),
            "thread_id": thread_id,
            "author_type": "user",
            "author_id": p.user_id,
            "text": body.text,
            "created": timestamp,
        },
    )
    await store.update(
        "threads",
        thread_id,
        {
            "last_activity": timestamp,
            "reply_count": int(row.get("reply_count", 0)) + 1,
        },
    )
    if row.get("room_id"):
        room = await store.find_one("rooms", {"id": row["room_id"]})
        agents = await room_agents(room)
        targets = mentioned_agents(body.text, agents)
        if not targets:
            targets = await answering_agent(row, agents)
        sent = await dispatch_group_message(
            room,
            body.text,
            ident(),
            targets,
            hop=0,
            visited=[],
            source_agent_id=None,
            thread_id=thread_id,
            requested_by=p.user_id,
            message_id=message_id,
        )
        return {"accepted": True, "dispatched": sent}

    agent = await store.find_one("agents", {"id": row["agent_id"]})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    delivery_id = ident()
    await store.insert(
        "prompt_deliveries",
        {
            "id": delivery_id,
            "user_id": p.user_id,
            "agent_id": agent["id"],
            "thread_id": thread_id,
            "message_id": message_id,
            "text": body.text,
            "profile_id": "",
            "status": "sent",
            "created": timestamp,
        },
    )
    if not await send_thread_prompt(agent, row, thread_id, delivery_id, body.text, ""):
        await store.delete("prompt_deliveries", delivery_id)
        fail(409, "agent.offline", "agent is not connected")
    return {"accepted": True, "delivery_id": delivery_id}


@app.get("/api/v1/threads/{thread_id}/messages")
async def thread_messages(thread_id: str, p: Principal = Depends(principal)):
    """A thread's replies, with the message it hangs off."""
    row = await visible_thread(thread_id, p)
    parent = await store.find_one("messages", {"id": row["parent_message_id"]})
    pending = await store.find_many(
        "prompt_deliveries", {"thread_id": thread_id}, limit=20
    )
    scope = (
        {"room_id": row["room_id"]}
        if row.get("room_id")
        else {"agent_id": row.get("agent_id")}
    )
    return {
        "thread": thread_payload(row),
        # The opening message is read here as it is read in the list it came from — it
        # carries who wrote it, and the marks of whoever is working on it.
        "parent": message_payload(
            parent,
            (await user_names({parent["author_id"]})).get(parent["author_id"])
            if parent["author_type"] == "user"
            else None,
            None,
            await reaction_names([parent]),
            (await working_on([parent])).get(parent["id"], []),
        )
        if parent
        else None,
        "pending": sorted({item["status"] for item in pending}),
        "items": await message_payloads(scope, thread_id),
    }


async def answering_agent(
    thread: dict[str, Any], agents: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Who a reply that mentions nobody is for: whoever spoke last in the conversation.

    Saying "and the other one?" into a conversation is addressed to whoever has been
    answering it, the way it is in any messaging app — a person should not have to name
    an agent again to keep talking to it. The newest agent turn wins, so a conversation
    that has been handed from one agent to another follows the hand-off; the message the
    thread hangs off is the last resort, which is what makes a scheduled run's report
    resumable. An agent that has since left the room answers for nothing.
    """
    here = {agent["id"]: agent for agent in agents}
    recent = await store.find_many(
        "messages",
        {"thread_id": thread["id"], "author_type": "agent"},
        sort=[("created", -1)],
        limit=20,
    )
    parent = await store.find_one("messages", {"id": thread["parent_message_id"]})
    if parent and parent["author_type"] == "agent":
        recent.append(parent)
    for message in recent:
        if message["author_id"] in here:
            return [here[message["author_id"]]]
    return []


async def send_thread_prompt(
    agent: dict[str, Any],
    thread: dict[str, Any] | None,
    conversation_id: str,
    delivery_id: str,
    text: str,
    profile_id: str,
) -> bool:
    """Dispatch one prompt, replaying context if its thread was compacted."""
    prefix = ""
    if thread and thread.get("status") == "compacted":
        recent = await store.find_many(
            "messages",
            {"thread_id": thread["id"]},
            sort=[("created", -1)],
            limit=REVIVE_MESSAGES,
        )
        lines = [
            f"{'You' if m['author_type'] == 'user' else 'Assistant'}: {m['text']}"
            for m in reversed(recent)
        ]
        # The session was deleted, so the model is given back its own summary plus the
        # tail of the transcript rather than nothing at all.
        prefix = (
            "This thread was archived and its session discarded. Here is your own "
            f"summary of it:\n\n{thread.get('summary', '')}\n\nAnd the most recent "
            "messages:\n\n" + "\n".join(lines) + "\n\n---\n\n"
        )
    return await plane.send(
        agent["id"],
        "PROMPT",
        delivery_id=delivery_id,
        conversation_id=conversation_id,
        text=prefix + text,
        profile_id=profile_id,
    )


async def drain_prompt_queue(agent_id: str) -> None:
    """Send the oldest queued prompt whose thread is not already running."""
    queued = await store.find_many(
        "prompt_deliveries",
        {"agent_id": agent_id, "status": "queued"},
        sort=[("created", 1)],
        limit=20,
    )
    if not queued:
        return
    running = {
        row["thread_id"]
        for row in await store.find_many(
            "prompt_deliveries", {"agent_id": agent_id, "status": "sent"}, limit=100
        )
    }
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        return
    for row in queued:
        if row["thread_id"] in running:
            continue
        # A null thread is the agent's own direct-message stream.
        thread = (
            await store.find_one("threads", {"id": row["thread_id"]})
            if row.get("thread_id")
            else None
        )
        if row.get("thread_id") and not thread:
            await store.delete("prompt_deliveries", row["id"])
            continue
        conversation_id = thread["id"] if thread else agent_id
        if await send_thread_prompt(
            agent,
            thread,
            conversation_id,
            row["id"],
            row["text"],
            row.get("profile_id", ""),
        ):
            await store.update("prompt_deliveries", row["id"], {"status": "sent"})
        return


async def sweep_threads(agent: dict[str, Any]) -> None:
    """Ask the agent to compact its oldest thread once it holds too many.

    The bound is `capacity * 10`: enough that an agent working several threads at once
    keeps a deep backlog, small enough that session history and workspaces do not grow
    without limit.
    """
    limit = max(1, int(agent.get("capacity", 1))) * threads_per_slot()
    live = await store.find_many(
        "threads",
        {"agent_id": agent["id"], "status": "live"},
        sort=[("last_activity", 1)],
    )
    # A thread with work in flight is not a candidate: compacting it would discard the
    # session out from under a running prompt.
    busy = {
        row["thread_id"]
        for row in await store.find_many(
            "prompt_deliveries", {"agent_id": agent["id"]}, limit=200
        )
    }
    eligible = [thread for thread in live if thread["id"] not in busy]
    for thread in eligible[: max(0, len(live) - limit)]:
        await plane.send(agent["id"], "COMPACT_THREAD", conversation_id=thread["id"])


# A scheduled run's report: the message announcing it, and the two turns the session had.
log = logging.getLogger("zidane.agent_socket")

# Every frame the `/ws/agent` handler acts on. A frame that reaches the server and
# matches nothing is dropped in silence — the agent's send succeeds, nothing is stored,
# and there is no error anywhere to find. That has cost an afternoon at least once, so
# an unrecognised type says so rather than vanishing. Adding a frame means adding it
# here, to the handler, and to `docs/agent-protocol.md`.
KNOWN_AGENT_FRAMES = frozenset(
    {
        "REGISTER",
        "PONG",
        "LOG",
        "MEMORY_RESULT",
        "AGENT_DATA_RESULT",
        "LLM_AUTH_EVENT",
        "LLM_AUTH_PROMPT",
        "LLM_AUTH_DONE",
        "PROMPT_EVENT",
        "PROMPT_DONE",
        "BUSY",
        "REACT",
        "EXPORT_READY",
        "IMPORT_DONE",
        "STATE_APPLIED",
        "STATE_REJECTED",
        "RESOURCE_APPLIED",
        "RESOURCE_REJECTED",
        "THREAD_COMPACTED",
        "THREAD_COMPACT_FAILED",
        "THREAD_DELETED",
        "THREAD_DELETE_FAILED",
        "TASK_REPORT",
        "CONNECTOR_STATUS",
        "ACCOUNT_SYNC_REQUEST",
        "AGENT_INFO_APPLIED",
        "AGENT_INFO_REJECTED",
    }
)

TASK_REPORT_LIMIT = 20_000
TASK_HEADLINE_LIMIT = 2_000


def spoken_duration(ms: Any) -> str:
    """`1m 9s`, `4.1s`, or nothing at all when the agent did not say."""
    try:
        value = int(ms)
    except (TypeError, ValueError):
        return ""
    if value < 0:
        return ""
    if value < 60_000:
        return f"{value / 1000:.1f}s"
    return f"{value // 60_000}m {round((value % 60_000) / 1000)}s"


CONNECTOR_DETAIL_LIMIT = 2_000


async def record_connector_status(agent_id: str, message: dict[str, Any]) -> None:
    """Turn a connector's health-check transition into an event on the agent's stream.

    The agent owns the timer and the probe, so this is the one moment a lapsed
    credential becomes visible to a person. It is recorded as a message carrying a
    `kind`, which the console already renders as a card rather than as speech — the same
    path a scheduled run's report takes. No notification system, and still no scheduler
    on this side.

    Unlike a task report there is no thread: a broken token is not a conversation to
    resume. The owner reads the card, fixes the credential, and the next check clears it
    with a second card.
    """
    agent = await store.find_one("agents", {"id": agent_id})
    connector = str(message.get("connector", ""))[:120]
    transition = str(message.get("transition", ""))
    if not agent or not connector or transition not in {"failed", "recovered"}:
        return
    checked_at = str(message.get("checked_at", ""))[:64]
    # Idempotent on the check that produced it: a frame redelivered after a reconnect
    # must not post the same card twice.
    event_key = f"{connector}:{checked_at}"
    if await store.find_one(
        "messages", {"agent_id": agent_id, "event_key": event_key, "room_id": None}
    ):
        return
    failed = transition == "failed"
    title = str(message.get("title") or connector)[:120]
    detail = str(message.get("detail", ""))[:CONNECTOR_DETAIL_LIMIT].strip()
    if failed:
        headline = f"The {title} connector stopped working."
        body = (
            f"{detail}\n\nUntil it is fixed, anything that needs {title} will fail."
            if detail
            else f"Until it is fixed, anything that needs {title} will fail."
        )
    else:
        headline = f"The {title} connector is working again."
        body = detail
    await store.insert(
        "messages",
        {
            "id": ident(),
            "agent_id": agent_id,
            "room_id": None,
            "thread_id": None,
            "author_type": "agent",
            "author_id": agent_id,
            "text": f"{headline}\n\n{body}".strip(),
            # Additive, like `task_report`: an ordinary message carries no kind, and a
            # reader should not have to infer the type from the prose.
            "kind": "connector_status",
            "outcome": "error" if failed else "success",
            "subject": title,
            "duration": "",
            "event_key": event_key,
            "created": now(),
        },
    )


PROMPT_FAILURE_LIMIT = 2_000

# What the agent reports, and what a person reading a chat needs told. The headline says
# whose problem it is and whether waiting will help; the agent's own message follows, so
# the provider's wording is never thrown away.
PROMPT_FAILURES = {
    "rate_limit": (
        "The model provider is rate-limiting this agent.",
        "The reply was refused because too many requests reached the provider. Waiting "
        "and asking again usually works; if it keeps happening, the agent is sharing a "
        "limit with something else.",
    ),
    "quota": (
        "The model provider refused this agent on billing.",
        "The account behind the agent's model is out of quota or credit. Waiting will "
        "not help — the provider's plan has to be topped up or raised.",
    ),
    "overloaded": (
        "The model provider is overloaded.",
        "The provider turned the request away because it is busy, not because anything "
        "here is wrong. Asking again shortly usually works.",
    ),
    "auth": (
        "The agent could not authenticate with its model provider.",
        "Its credential was refused. Sign in again, or set the API key the LLM profile "
        "names, on the agent's Models page.",
    ),
    "no_model": (
        "The agent has no usable model.",
        "Choose a provider and model for it on the agent's Models page.",
    ),
    "error": (
        "The agent could not finish this reply.",
        "",
    ),
}


# How long a refusal with no stated wait is still worth showing. A provider that
# refused an hour ago is news; one that refused last month is a stale accusation, and
# the agent may simply not have been asked anything since.
MODEL_BLOCK_TTL_SECONDS = 7 * 24 * 60 * 60

# The refusals that say something about the agent rather than about one prompt. An
# `error` is not here: a model that failed on one question is not a model that cannot
# answer, and a badge for it would be on permanently.
MODEL_BLOCK_REASONS = {"rate_limit", "quota", "overloaded", "auth"}


def model_block(message: dict[str, Any]) -> dict[str, Any] | None:
    """What the provider's refusal says about the agent, or nothing when it says nothing.

    A failed prompt is already recorded in the conversation that asked, which answers
    "why did it not reply?" for somebody reading that thread. It does not answer "can
    this agent work at all?", which is the question every other view of an agent is
    implicitly making a claim about — the rail, the chat header, the fleet table all
    said a rate-limited agent was simply Online.

    So the last refusal is kept on the agent. It is a fact with a timestamp, not a
    diagnosis: the control plane never asks a provider anything, so the only thing it
    can honestly say is what happened the last time this agent tried.
    """
    if str(message.get("status", "")) != "error":
        return None
    reason = str(message.get("reason") or "error")
    if reason not in MODEL_BLOCK_REASONS:
        return None
    wait = safe_nonnegative_int(message.get("retry_after_seconds"))
    timestamp = now()
    return {
        "reason": reason,
        "since": timestamp,
        # When the provider named a wait, the badge can count down to it and clear
        # itself. Without one there is no end to promise, and inventing one would have
        # the console announce a recovery that never happened.
        "until": timestamp + wait * 1000 if wait else None,
        "detail": str(message.get("error", "")).strip()[:PROMPT_FAILURE_LIMIT],
    }


def active_model_block(row: dict[str, Any]) -> dict[str, Any] | None:
    """The stored refusal, once it is still worth repeating.

    Two ways it stops being worth repeating: the wait the provider asked for has
    passed, or nothing has been attempted for long enough that the refusal is no
    longer evidence about now. Both are decided here rather than in the console, so a
    browser with a wrong clock cannot invent a state the server never reported.
    """
    block = row.get("llm_block")
    if not isinstance(block, dict) or block.get("reason") not in MODEL_BLOCK_REASONS:
        return None
    timestamp = now()
    until = block.get("until")
    if isinstance(until, int) and until <= timestamp:
        return None
    if (
        timestamp - safe_nonnegative_int(block.get("since"))
        > MODEL_BLOCK_TTL_SECONDS * 1000
    ):
        return None
    return block


def prompt_failure_message(message: dict[str, Any]) -> dict[str, Any] | None:
    """What to record when a prompt ends in an error, or nothing when it did not.

    A failed prompt used to reach nobody: a reply is recorded only when there is one, so
    a provider refusing to serve the request was indistinguishable from an agent that
    simply went quiet. It is recorded as an **event** rather than as speech — the agent
    did not say this, the control plane did — which is the same shape a scheduled run's
    report and a connector's status already use.

    A cancelled prompt is not a failure: somebody stopped it on purpose.
    """
    if str(message.get("status", "")) != "error":
        return None
    reason = str(message.get("reason") or "error")
    headline, advice = PROMPT_FAILURES.get(reason, PROMPT_FAILURES["error"])
    detail = str(message.get("error", "")).strip()[:PROMPT_FAILURE_LIMIT]
    wait = safe_nonnegative_int(message.get("retry_after_seconds"))
    if wait:
        advice = f"{advice} The provider asked for {wait} seconds.".strip()
    body = "\n\n".join(part for part in (advice, detail) if part)
    return {
        "text": f"{headline}\n\n{body}".strip(),
        "kind": "prompt_failed",
        "outcome": "error",
        "subject": reason,
        "duration": "",
    }


async def record_task_report(agent_id: str, message: dict[str, Any]) -> bool:
    """Turn a finished scheduled run into a direct message with a resumable thread.

    The agent owns its schedule and the control plane stores none of it, so this is the
    one moment a scheduled run becomes visible to a person: the agent says what happened
    on its direct stream, and hands over the conversation id the run used. That id *is*
    the thread id, which is what lets a reply land in the session the task actually ran
    in — with its history and its workspace — rather than in a fresh one.

    The prompt is recorded as the user turn because that is the turn it occupied in the
    session: a schedule is a standing instruction, and a reply continues from it.
    """
    agent = await store.find_one("agents", {"id": agent_id})
    conversation = str(message.get("conversation_id", ""))[:200]
    if not agent or not conversation:
        return False
    # Idempotent: a report redelivered after a reconnect must not open a second thread.
    if await store.find_one("threads", {"id": conversation}):
        return True
    name = str(message.get("name") or "Scheduled task")[:120]
    failed = message.get("status") != "success"
    detail = str((message.get("error") if failed else message.get("output")) or "")
    report = detail[:TASK_REPORT_LIMIT] or (
        "The run failed without saying why."
        if failed
        else "The run finished without writing a report."
    )
    spoken = spoken_duration(message.get("duration_ms"))
    headline = (
        f"Scheduled task “{name}” {'failed' if failed else 'completed'}"
        f"{f' in {spoken}' if spoken else ''}."
    )
    excerpt = report[:TASK_HEADLINE_LIMIT]
    if len(report) > len(excerpt):
        excerpt += "\n\n… the full report is in the thread."
    timestamp = now()
    parent_id = ident()
    await store.insert(
        "messages",
        {
            "id": parent_id,
            "agent_id": agent_id,
            "room_id": None,
            "thread_id": None,
            "author_type": "agent",
            "author_id": agent_id,
            "text": f"{headline}\n\n{excerpt}",
            # A run's report is not conversation, and a reader should not have to work
            # that out from its prose. Additive: an ordinary message carries no kind.
            "kind": "task_report",
            "outcome": "error" if failed else "success",
            "subject": name,
            "duration": spoken,
            "created": timestamp,
        },
    )
    await store.insert(
        "threads",
        {
            "id": conversation,
            "user_id": agent["user_id"],
            "agent_id": agent_id,
            "room_id": None,
            "parent_message_id": parent_id,
            "title": name,
            "status": "live",
            "reply_count": 2,
            "created": timestamp,
            "last_activity": timestamp,
        },
    )
    for author_type, author_id, text in (
        ("user", agent["user_id"], str(message.get("prompt", ""))[:TASK_REPORT_LIMIT]),
        ("agent", agent_id, report),
    ):
        if not text:
            continue
        timestamp += 0.001
        row = {
            "id": ident(),
            "agent_id": agent_id,
            "room_id": None,
            "thread_id": conversation,
            "author_type": author_type,
            "author_id": author_id,
            "text": text,
            "created": timestamp,
        }
        if author_type == "agent":
            # The same report the stream message announces. A mirror (Discord) that
            # relays both would say it twice; this tells it which one is the copy.
            row["echo_of"] = parent_id
        await store.insert("messages", row)
    # A cron thread is a thread like any other: it counts against the agent's live
    # threads and is compacted in its turn, which is what bounds the workspaces it keeps.
    await sweep_threads(agent)
    return True


@app.post("/api/v1/agents/{agent_id}/prompts", status_code=202)
async def prompt(agent_id: str, body: Prompt, p: Principal = Depends(principal)):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    delivery_id = ident()
    # A thread's id is the conversation id: the agent derives its Pi workspace and
    # session from it, so one thread is one continuing session. Group chat passes the
    # room id for the same reason.
    thread = None
    if body.thread_id:
        thread = await store.find_one("threads", {"id": body.thread_id})
        if not thread or thread.get("agent_id") != agent_id:
            fail(404, "thread.not_found", "thread not found")
    conversation_id = thread["id"] if thread else agent_id
    profile_id = await prompt_profile_id(row, body.profile_id)
    asked_id = ident()
    await store.insert(
        "prompt_deliveries",
        {
            "id": delivery_id,
            "user_id": p.user_id,
            "agent_id": agent_id,
            "thread_id": thread["id"] if thread else None,
            "message_id": asked_id,
            "text": body.text,
            "profile_id": profile_id,
            "status": "sent",
            "created": now(),
        },
    )
    if not await send_thread_prompt(
        row, thread, conversation_id, delivery_id, body.text, profile_id
    ):
        await store.delete("prompt_deliveries", delivery_id)
        fail(409, "agent.offline", "agent is not connected")
    timestamp = now()
    # `messages` is the durable record for both rooms and threads; `agent_events` keeps
    # the live token stream, and expires.
    await store.insert(
        "messages",
        {
            "id": asked_id,
            "agent_id": agent_id,
            "room_id": None,
            "thread_id": thread["id"] if thread else None,
            "author_type": "user",
            "author_id": p.user_id,
            "text": body.text,
            "created": timestamp,
        },
    )
    if thread:
        await store.update(
            "threads",
            thread["id"],
            {
                "last_activity": timestamp,
                "reply_count": int(thread.get("reply_count", 0)) + 1,
            },
        )
    await store.insert(
        "agent_events",
        {
            "id": ident(),
            "agent_id": agent_id,
            "event": {
                "type": "PROMPT_SENT",
                "delivery_id": delivery_id,
                "conversation_id": conversation_id,
                "text": body.text,
            },
            "created": timestamp,
            "expires_at": retention_expiry(),
        },
    )
    return {
        "accepted": True,
        "delivery_id": delivery_id,
        "thread_id": thread["id"] if thread else None,
        "conversation_id": conversation_id,
    }


@app.post("/api/v1/agents/{agent_id}/prompts/{delivery_id}/cancel")
async def cancel_prompt(
    agent_id: str, delivery_id: str, p: Principal = Depends(principal)
):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    return {
        "accepted": await plane.send(agent_id, "CANCEL_PROMPT", delivery_id=delivery_id)
    }


@app.get("/api/v1/agents/{agent_id}/events")
async def agent_events(
    agent_id: str,
    delivery_id: str | None = None,
    conversation_id: str | None = None,
    limit: int = 500,
    p: Principal = Depends(principal),
):
    """The tail of an agent's event feed, oldest first.

    Read newest-first with a limit and reversed, rather than read whole and sliced: this
    is what a live conversation polls, and an agent's history outlives any one of them by
    thousands of rows. `delivery_id` and `conversation_id` narrow it to one exchange or
    one conversation, so a console watching a reply arrive is not handed the rest.
    """
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    query: dict[str, Any] = {"agent_id": agent_id}
    if delivery_id:
        query["event.delivery_id"] = delivery_id
    if conversation_id:
        query["event.conversation_id"] = conversation_id
    rows = await store.find_many(
        "agent_events",
        query,
        sort=[("created", -1)],
        limit=max(1, min(limit, 2_000)),
    )
    return {
        "items": [{"created": row["created"], **row["event"]} for row in reversed(rows)]
    }


@app.get("/api/v1/agents/{agent_id}/activity")
async def agent_activity(
    agent_id: str, limit: int = 100, p: Principal = Depends(principal)
):
    """Everything this agent was asked in rooms, and by whom — its owner's alone.

    An agent added to a shared room answers anybody in it with its owner's credentials,
    memory, and tools; this is how the owner keeps an eye on that. It outlives a deleted
    thread or organization room, because it is the owner's record rather than the room's.
    """
    await owned_agent(agent_id, p)
    rows = await store.find_many(
        "chat_deliveries",
        {"agent_id": agent_id},
        sort=[("created", -1)],
        limit=max(1, min(limit, 500)),
    )
    rooms = {
        room["id"]: room
        for room in await store.find_many(
            "rooms",
            {"id": {"$in": sorted({row["room_id"] for row in rows})}},
            fields=["id", "name", "org_id", "member_ids"],
        )
    }
    requesters = {row["requested_by"] for row in rows if row.get("requested_by")}
    names = await user_names(requesters)
    return {
        "items": [
            {
                "delivery_id": row["id"],
                "room_id": row["room_id"],
                "room_name": rooms[row["room_id"]]["name"]
                if row["room_id"] in rooms
                else None,
                # Whether the owner can still open the conversation it happened in.
                "room_visible": row["room_id"] in rooms
                and (
                    not rooms[row["room_id"]].get("org_id")
                    or p.user_id in rooms[row["room_id"]].get("member_ids", [])
                ),
                "thread_id": row.get("thread_id"),
                "requested_by": {
                    "user_id": row["requested_by"],
                    "display_name": names[row["requested_by"]],
                    "is_owner": row["requested_by"] == p.user_id,
                }
                if row.get("requested_by")
                else None,
                "source_agent_id": row.get("source_agent_id"),
                "text": row.get("text"),
                "status": row["status"],
                "created": row["created"],
            }
            for row in rows
        ]
    }


@app.get("/api/v1/agents/{agent_id}/metrics")
async def agent_metrics(
    agent_id: str, limit: int = 120, p: Principal = Depends(principal)
):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    limit = max(1, min(limit, 1000))
    rows = await store.find_many(
        "agent_metrics", {"agent_id": agent_id}, sort=[("created", -1)], limit=limit
    )
    return {
        "current": agent.get("telemetry", {}),
        "items": [
            {"metric_id": row["id"], "created": row["created"], **row["values"]}
            for row in reversed(rows)
        ],
    }


@app.get("/api/v1/agents/{agent_id}/logs")
async def agent_logs(
    agent_id: str,
    level: str | None = None,
    limit: int = 200,
    p: Principal = Depends(principal),
):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    query: dict[str, Any] = {"agent_id": agent_id}
    if level:
        query["level"] = level.lower()
    limit = max(1, min(limit, 1000))
    rows = await store.find_many(
        "agent_logs", query, sort=[("created", -1)], limit=limit
    )
    return {
        "items": [
            {
                "log_id": row["id"],
                "created": row["created"],
                "level": row["level"],
                "message": row["message"],
                "fields": row["fields"],
            }
            for row in reversed(rows)
        ]
    }


@app.put("/api/v1/agents/{agent_id}/resources/{resource_type}/{name}", status_code=202)
async def put_agent_resource(
    agent_id: str,
    resource_type: str,
    name: str,
    body: ResourceWrite,
    p: Principal = Depends(principal),
):
    if resource_type not in {"soul", "skill", "memory", "knowledge"}:
        fail(
            400,
            "resource.invalid",
            "resource type must be soul, skill, memory, or knowledge",
        )
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    revision = ident()
    sent = await plane.send(
        agent_id,
        "APPLY_RESOURCE",
        revision=revision,
        resource_type=resource_type,
        name=name,
        content=body.content,
    )
    if not sent:
        fail(409, "agent.offline", "agent is not connected")
    await store.update("agents", agent_id, {"desired": revision})
    return {"revision": revision, "status": "pending"}


async def owned_agent(agent_id: str, p: Principal) -> dict[str, Any]:
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    return agent


async def agent_storage_request(
    agent_id: str,
    p: Principal,
    operation: str,
    *,
    min_version: int = 2,
    **fields: Any,
) -> dict[str, Any]:
    agent = await owned_agent(agent_id, p)
    capability = (agent.get("capabilities") or {}).get("agent_storage")
    if (
        not isinstance(capability, dict)
        or safe_nonnegative_int(capability.get("version")) < min_version
    ):
        fail(
            409,
            "agent.storage_not_supported",
            "update and reconnect the agent before managing its local skills, config, secrets, or LLM profiles",
        )
    response = await plane.request(
        agent_id, "AGENT_DATA", operation=operation, **fields
    )
    if not response.get("ok"):
        message = str(response.get("error", "agent rejected the storage operation"))
        fail(
            404 if message.lower().endswith("not found") else 400,
            "agent.storage_not_found"
            if message.lower().endswith("not found")
            else "agent.storage_rejected",
            message,
        )
    result = response.get("result")
    if not isinstance(result, dict):
        fail(
            502, "agent.storage_invalid_response", "agent returned an invalid response"
        )
    return result


def agent_storage_item(result: dict[str, Any]) -> dict[str, Any]:
    item = result.get("item")
    if not isinstance(item, dict):
        fail(502, "agent.storage_invalid_response", "agent returned an invalid item")
    return item


@app.get("/api/v1/agents/{agent_id}/skills")
async def list_agent_skills(agent_id: str, p: Principal = Depends(principal)):
    return await agent_storage_request(agent_id, p, "skill.list")


@app.get("/api/v1/agents/{agent_id}/skills/{skill_id}")
async def get_agent_skill(
    agent_id: str, skill_id: str, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(agent_id, p, "skill.get", skill_id=skill_id)
    )


@app.post("/api/v1/agents/{agent_id}/skills", status_code=201)
async def create_agent_skill(
    agent_id: str, body: AgentSkillWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(agent_id, p, "skill.create", **body.model_dump())
    )


@app.put("/api/v1/agents/{agent_id}/skills/{skill_id}")
async def update_agent_skill(
    agent_id: str,
    skill_id: str,
    body: AgentSkillWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "skill.update",
            skill_id=skill_id,
            **body.model_dump(),
        )
    )


@app.post("/api/v1/agents/{agent_id}/skills/{skill_id}/publish")
async def publish_agent_skill(
    agent_id: str, skill_id: str, p: Principal = Depends(principal)
):
    """Copy an agent's own skill up to the account, or push its edits back.

    Which of the two it is follows from the id the skill carries: a copy that came from
    an account row updates that row, and anything else becomes a new one. A new row is
    shared with the agent that wrote it and nothing else — a skill written for one
    workflow should not land in every agent's directory the moment it is promoted.
    """
    item = agent_storage_item(
        await agent_storage_request(agent_id, p, "skill.get", skill_id=skill_id)
    )
    name = str(item.get("name") or "").strip()
    content = str(item.get("content") or "")
    if not name or not content:
        fail(502, "agent.storage_invalid_response", "agent returned an invalid skill")
    source = item.get("source") if isinstance(item.get("source"), dict) else {}
    declared = skill_repository.skill_identity(content) or str(source.get("id") or "")
    existing = (
        await store.find_one("skills", {"user_id": p.user_id, "id": declared})
        if declared
        else None
    )
    await unique_account_name(
        "skills",
        name,
        p.user_id,
        "skill",
        "skill",
        exclude_id=existing["id"] if existing else None,
    )
    row_id = existing["id"] if existing else await claimed_skill_id(content)
    version = skill_version(existing) + 1 if existing else 1
    fields = {
        "name": name,
        "content": skill_repository.with_skill_identity(content, row_id),
        "version": version,
        "updated": now(),
    }
    if existing:
        await store.update("skills", row_id, fields)
    else:
        await store.insert(
            "skills",
            {
                "id": row_id,
                "user_id": p.user_id,
                "visibility": "selected",
                "agent_ids": [agent_id],
                "created": now(),
                **fields,
            },
        )
    # Bind the agent's copy to the row so the next sync updates it rather than importing
    # a second copy beside it. An agent too old to know the operation keeps its own id,
    # which the account row has just taken as its own — so that sync still matches.
    linked = True
    try:
        await agent_storage_request(
            agent_id,
            p,
            "skill.adopt",
            skill_id=skill_id,
            source_id=row_id,
            # What was just published is what the account holds, so the copy is recorded
            # as agreeing with it. An agent too old to read this ignores it and syncs the
            # way it always did.
            version=version,
        )
    except HTTPException:
        linked = row_id == skill_repository.skill_identity(content)
    row = await store.find_one("skills", {"id": row_id})
    return {
        **account_skill_payload(row, include_content=True),
        "outcome": "updated" if existing else "created",
        "linked": linked,
    }


@app.delete("/api/v1/agents/{agent_id}/skills/{skill_id}")
async def delete_agent_skill(
    agent_id: str, skill_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(agent_id, p, "skill.delete", skill_id=skill_id)
    if not result.get("deleted"):
        fail(404, "agent.skill_not_found", "skill not found")
    return {"deleted": True}


@app.get("/api/v1/agents/{agent_id}/config-maps")
async def list_agent_config_maps(agent_id: str, p: Principal = Depends(principal)):
    return await agent_storage_request(agent_id, p, "config.list")


@app.get("/api/v1/agents/{agent_id}/config-maps/{config_id}")
async def get_agent_config_map(
    agent_id: str, config_id: str, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(agent_id, p, "config.get", config_id=config_id)
    )


@app.post("/api/v1/agents/{agent_id}/config-maps", status_code=201)
async def create_agent_config_map(
    agent_id: str, body: AgentConfigWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(agent_id, p, "config.create", **body.model_dump())
    )


@app.put("/api/v1/agents/{agent_id}/config-maps/{config_id}")
async def update_agent_config_map(
    agent_id: str,
    config_id: str,
    body: AgentConfigWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "config.update",
            config_id=config_id,
            **body.model_dump(),
        )
    )


@app.delete("/api/v1/agents/{agent_id}/config-maps/{config_id}")
async def delete_agent_config_map(
    agent_id: str, config_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(
        agent_id, p, "config.delete", config_id=config_id
    )
    if not result.get("deleted"):
        fail(404, "agent.config_not_found", "agent configuration not found")
    return {"deleted": True}


CONNECTOR_VERSION = 7


@app.get("/api/v1/agents/{agent_id}/connectors")
async def list_agent_connectors(agent_id: str, p: Principal = Depends(principal)):
    """Agent-owned like skills and config maps: a relay, not a copy.

    The credential is on the agent and so is the health check that proves it works, so
    the last result is read live rather than persisted here — the control plane has
    nothing durable to say about a connector it has never used.
    """
    return await agent_storage_request(
        agent_id, p, "connector.list", min_version=CONNECTOR_VERSION
    )


@app.get("/api/v1/agents/{agent_id}/connectors/{connector_id}")
async def get_agent_connector(
    agent_id: str, connector_id: str, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "connector.get",
            min_version=CONNECTOR_VERSION,
            connector_id=connector_id,
        )
    )


@app.post("/api/v1/agents/{agent_id}/connectors", status_code=201)
async def create_agent_connector(
    agent_id: str, body: AgentConnectorWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "connector.create",
            min_version=CONNECTOR_VERSION,
            **body.model_dump(),
        )
    )


@app.put("/api/v1/agents/{agent_id}/connectors/{connector_id}")
async def update_agent_connector(
    agent_id: str,
    connector_id: str,
    body: AgentConnectorWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "connector.update",
            min_version=CONNECTOR_VERSION,
            connector_id=connector_id,
            **body.model_dump(),
        )
    )


@app.delete("/api/v1/agents/{agent_id}/connectors/{connector_id}")
async def delete_agent_connector(
    agent_id: str, connector_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(
        agent_id,
        p,
        "connector.delete",
        min_version=CONNECTOR_VERSION,
        connector_id=connector_id,
    )
    if not result.get("deleted"):
        fail(404, "agent.connector_not_found", "connector not found")
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/connectors/{connector_id}/verify")
async def verify_agent_connector(
    agent_id: str, connector_id: str, p: Principal = Depends(principal)
):
    """Run this connector's health check now and answer with what it said.

    The backend never talks to the remote service: it asks the agent holding the
    credential to check its own, and the agent redacts the result before it leaves.
    """
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "connector.verify",
            min_version=CONNECTOR_VERSION,
            connector_id=connector_id,
        )
    )


@app.get("/api/v1/agents/{agent_id}/crontab")
async def list_crontab(agent_id: str, p: Principal = Depends(principal)):
    return await agent_storage_request(agent_id, p, "cron.list", min_version=4)


@app.get("/api/v1/agents/{agent_id}/follow-ups")
async def list_follow_ups(agent_id: str, p: Principal = Depends(principal)):
    """The conversations this agent has promised to come back to.

    Agent-owned like the crontab: the wakes live on the agent, which is the only thing
    that knows what it undertook to watch. Relayed so a console can say that a
    conversation is being watched, and when it will next be looked at — a promise nobody
    can see is one nobody can rely on.
    """
    return await agent_storage_request(agent_id, p, "follow-up.list", min_version=6)


@app.delete("/api/v1/agents/{agent_id}/follow-ups/{conversation_id}")
async def cancel_follow_up(
    agent_id: str, conversation_id: str, p: Principal = Depends(principal)
):
    return await agent_storage_request(
        agent_id,
        p,
        "follow-up.cancel",
        min_version=6,
        conversation_id=conversation_id,
    )


@app.post("/api/v1/agents/{agent_id}/crontab", status_code=201)
async def create_crontab_task(
    agent_id: str, body: CronTaskWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id, p, "cron.create", min_version=4, **body.model_dump()
        )
    )


@app.put("/api/v1/agents/{agent_id}/crontab/{task_id}")
async def update_crontab_task(
    agent_id: str,
    task_id: str,
    body: CronTaskWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "cron.update",
            min_version=4,
            task_id=task_id,
            **body.model_dump(),
        )
    )


@app.delete("/api/v1/agents/{agent_id}/crontab/{task_id}")
async def delete_crontab_task(
    agent_id: str, task_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(
        agent_id, p, "cron.delete", min_version=4, task_id=task_id
    )
    if not result.get("deleted"):
        fail(404, "agent.cron_not_found", "scheduled task not found")
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/crontab/{task_id}/run", status_code=202)
async def run_crontab_task(
    agent_id: str, task_id: str, p: Principal = Depends(principal)
):
    """Start a task now.

    Returns as soon as the agent has taken the run, which may mean queued behind another:
    a scheduled task can take minutes, and the outcome is read back from its history
    rather than waited on here.
    """
    result = await agent_storage_request(
        agent_id, p, "cron.run", min_version=4, task_id=task_id
    )
    return {
        "started": bool(result.get("started", True)),
        "queued": bool(result.get("queued", False)),
    }


@app.get("/api/v1/agents/{agent_id}/crontab/{task_id}/progress")
async def crontab_task_progress(
    agent_id: str, task_id: str, p: Principal = Depends(principal)
):
    """What a running task is doing right now.

    A scheduled run is silent by design — it emits no prompt events, so it reaches no
    room, thread, or direct message — and records itself only in history, which lands
    when it is already over. This is how a run can be watched without giving it a voice
    in a conversation.
    """
    return await agent_storage_request(
        agent_id, p, "cron.progress", min_version=4, task_id=task_id
    )


@app.get("/api/v1/agents/{agent_id}/llm-profiles")
async def list_llm_profiles(agent_id: str, p: Principal = Depends(principal)):
    return await agent_storage_request(agent_id, p, "llm.list", min_version=3)


@app.post("/api/v1/agents/{agent_id}/llm-auth", status_code=202)
async def start_llm_authentication(
    agent_id: str, body: LLMAuthStart, p: Principal = Depends(principal)
):
    agent = await owned_agent(agent_id, p)
    if not advertised_auth_method(agent, body.provider, body.auth_method):
        fail(
            409,
            "llm.auth_not_supported",
            "the agent did not advertise this provider authentication method; update and reconnect the agent",
        )
    existing_flows = await store.find_many(
        "llm_auth_flows", {"agent_id": agent_id}, limit=20
    )
    if any(llm_auth_flow_active(flow) for flow in existing_flows):
        fail(
            409,
            "llm.auth_in_progress",
            "another LLM authentication flow is already running for this agent",
        )
    # Named, not carried: the agent reads the value out of its own environment.
    secret_value = None
    if body.auth_method == "api_key":
        if not body.secret_value:
            fail(
                400,
                "llm.secret_required",
                "name the config map secret value holding the API key",
            )
        if not SAFE_ENV_KEY.fullmatch(body.secret_value):
            fail(400, "llm.invalid_secret_value", "unsafe secret value name")
        secret_value = body.secret_value
    elif body.secret_value:
        fail(400, "llm.secret_not_allowed", "OAuth login does not use a secret value")

    flow_id = ident()
    timestamp = now()
    flow = {
        "id": flow_id,
        "user_id": p.user_id,
        "agent_id": agent_id,
        "provider": body.provider,
        "auth_method": body.auth_method,
        "status": "starting",
        "event": None,
        "prompt": None,
        "configured": False,
        "source": None,
        "error": None,
        "created": timestamp,
        "updated": timestamp,
        "expires_at": datetime.fromtimestamp(timestamp + 20 * 60, UTC),
    }
    await store.insert("llm_auth_flows", flow)
    sent = await plane.send(
        agent_id,
        "LLM_AUTH_START",
        flow_id=flow_id,
        provider=body.provider,
        auth_method=body.auth_method,
        secret_value=secret_value,
    )
    if not sent:
        await store.update(
            "llm_auth_flows",
            flow_id,
            {"status": "failed", "error": "agent is not connected", "updated": now()},
        )
        fail(409, "agent.offline", "agent is not connected")
    return llm_auth_flow_payload(flow)


@app.get("/api/v1/agents/{agent_id}/llm-auth/{flow_id}")
async def get_llm_authentication(
    agent_id: str, flow_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    flow = await store.find_one("llm_auth_flows", {"id": flow_id, "agent_id": agent_id})
    if not flow or flow["user_id"] != p.user_id:
        fail(404, "llm.auth_flow_not_found", "authentication flow not found")
    return llm_auth_flow_payload(flow)


@app.post("/api/v1/agents/{agent_id}/llm-auth/{flow_id}/input", status_code=202)
async def answer_llm_authentication(
    agent_id: str,
    flow_id: str,
    body: LLMAuthInput,
    p: Principal = Depends(principal),
):
    await owned_agent(agent_id, p)
    flow = await store.find_one("llm_auth_flows", {"id": flow_id, "agent_id": agent_id})
    if not flow or flow["user_id"] != p.user_id:
        fail(404, "llm.auth_flow_not_found", "authentication flow not found")
    prompt = flow.get("prompt") or {}
    if flow["status"] != "waiting_input" or prompt.get("prompt_id") != body.prompt_id:
        fail(
            409, "llm.auth_prompt_expired", "authentication prompt is no longer waiting"
        )
    if not await plane.send(
        agent_id,
        "LLM_AUTH_INPUT",
        flow_id=flow_id,
        prompt_id=body.prompt_id,
        value=body.value,
    ):
        fail(409, "agent.offline", "agent is not connected")
    await store.update(
        "llm_auth_flows",
        flow_id,
        {"status": "running", "prompt": None, "updated": now()},
    )
    return {"accepted": True}


@app.delete("/api/v1/agents/{agent_id}/llm-auth/{flow_id}", status_code=202)
async def cancel_llm_authentication(
    agent_id: str, flow_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    flow = await store.find_one("llm_auth_flows", {"id": flow_id, "agent_id": agent_id})
    if not flow or flow["user_id"] != p.user_id:
        fail(404, "llm.auth_flow_not_found", "authentication flow not found")
    await plane.send(agent_id, "LLM_AUTH_CANCEL", flow_id=flow_id)
    await store.update(
        "llm_auth_flows",
        flow_id,
        {"status": "cancelled", "error": "Login cancelled", "updated": now()},
    )
    return {"accepted": True}


@app.post("/api/v1/agents/{agent_id}/llm-profiles", status_code=201)
async def create_llm_profile(
    agent_id: str, body: LLMProfileWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id, p, "llm.create", min_version=3, **body.model_dump()
        )
    )


@app.put("/api/v1/agents/{agent_id}/llm-profiles/{profile_id}")
async def update_llm_profile(
    agent_id: str,
    profile_id: str,
    body: LLMProfileWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "llm.update",
            min_version=3,
            profile_id=profile_id,
            **body.model_dump(),
        )
    )


@app.delete("/api/v1/agents/{agent_id}/llm-profiles/{profile_id}")
async def delete_llm_profile(
    agent_id: str, profile_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(
        agent_id, p, "llm.delete", min_version=3, profile_id=profile_id
    )
    if not result.get("deleted"):
        fail(404, "llm.profile_not_found", "LLM profile not found")
    return {"deleted": True}


@app.put("/api/v1/agents/{agent_id}/llm-profile/{profile_id}", status_code=200)
async def select_llm_profile(
    agent_id: str, profile_id: str, p: Principal = Depends(principal)
):
    """Choose the agent's default profile. The agent records the choice, not us."""
    return agent_storage_item(
        await agent_storage_request(
            agent_id, p, "llm.select", min_version=3, profile_id=profile_id
        )
    )


def knowledge_payload(
    row: dict[str, Any], assets: list[str] | None = None
) -> dict[str, Any]:
    return {
        "knowledge_id": row["id"],
        "parent_id": row.get("parent_id"),
        "name": row["name"],
        "description": row.get("description", ""),
        "tags": row.get("tags", []),
        "content": row.get("content", ""),
        "assets": assets if assets is not None else [],
        "visibility": row.get("visibility", "all"),
        "agent_ids": row.get("agent_ids", []),
        "updated_at": row["updated"],
    }


async def owned_knowledge(knowledge_id: str, p: Principal) -> dict[str, Any]:
    row = await store.find_one("knowledge", {"id": knowledge_id})
    if not row:
        fail(404, "knowledge.not_found", "knowledge article not found")
    owner(row["user_id"], p)
    return row


async def knowledge_descendants(article_id: str, user_id: str) -> list[str]:
    """Every article beneath one, so a delete or a sync can take the whole branch."""
    found, frontier = [], [article_id]
    while frontier:
        parent = frontier.pop()
        for row in await store.find_many(
            "knowledge", {"user_id": user_id, "parent_id": parent}
        ):
            found.append(row["id"])
            frontier.append(row["id"])
        if len(found) > 5_000:
            break
    return found


async def knowledge_asset_names(article_id: str) -> list[str]:
    return sorted(
        row["name"]
        for row in await store.find_many(
            "knowledge_assets", {"knowledge_id": article_id}, fields=["name"]
        )
    )


@app.get("/api/v1/knowledge")
async def list_knowledge(p: Principal = Depends(principal)):
    """The whole tree, flat. It is small, and the browser needs all of it to nest.

    Neither an article's body nor an image's bytes are read: the listing shows names, and
    an asset is a base64 blob that would otherwise be loaded in full to be counted.
    """
    rows = await store.find_many(
        "knowledge",
        {"user_id": p.user_id},
        sort=[("name", 1)],
        fields=[
            "id",
            "parent_id",
            "name",
            "description",
            "tags",
            "visibility",
            "agent_ids",
            "updated",
        ],
    )
    assets = {}
    for row in await store.find_many(
        "knowledge_assets", {"user_id": p.user_id}, fields=["knowledge_id", "name"]
    ):
        assets.setdefault(row["knowledge_id"], []).append(row["name"])
    return {
        "items": [
            knowledge_payload(row, sorted(assets.get(row["id"], []))) | {"content": ""}
            for row in rows
        ]
    }


@app.get("/api/v1/knowledge/{knowledge_id}")
async def read_knowledge(knowledge_id: str, p: Principal = Depends(principal)):
    row = await owned_knowledge(knowledge_id, p)
    return knowledge_payload(row, await knowledge_asset_names(knowledge_id))


@app.post("/api/v1/knowledge", status_code=201)
async def create_knowledge(body: KnowledgeWrite, p: Principal = Depends(principal)):
    await validate_account_scope(body, p.user_id)
    if body.parent_id:
        await owned_knowledge(body.parent_id, p)
    timestamp = now()
    row = {
        "id": ident(),
        "user_id": p.user_id,
        "parent_id": body.parent_id,
        "name": body.name,
        "description": body.description,
        "tags": list(dict.fromkeys(body.tags)),
        "content": body.content,
        **account_scope_fields(body),
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("knowledge", row)
    return knowledge_payload(row, [])


@app.put("/api/v1/knowledge/{knowledge_id}")
async def update_knowledge(
    knowledge_id: str, body: KnowledgeWrite, p: Principal = Depends(principal)
):
    row = await owned_knowledge(knowledge_id, p)
    await validate_account_scope(body, p.user_id)
    if body.parent_id:
        if (
            body.parent_id == knowledge_id
            or body.parent_id in await knowledge_descendants(knowledge_id, p.user_id)
        ):
            fail(400, "knowledge.cycle", "an article cannot be filed under itself")
        await owned_knowledge(body.parent_id, p)
    fields = {
        "parent_id": body.parent_id,
        "name": body.name,
        "description": body.description,
        "tags": list(dict.fromkeys(body.tags)),
        "content": body.content,
        **account_scope_fields(body),
        "updated": now(),
    }
    await store.update("knowledge", knowledge_id, fields)
    return knowledge_payload(
        {**row, **fields}, await knowledge_asset_names(knowledge_id)
    )


@app.delete("/api/v1/knowledge/{knowledge_id}")
async def delete_knowledge(knowledge_id: str, p: Principal = Depends(principal)):
    """Deleting an article takes the branch beneath it, and every image with it."""
    await owned_knowledge(knowledge_id, p)
    doomed = [knowledge_id, *await knowledge_descendants(knowledge_id, p.user_id)]
    for article_id in doomed:
        await store.delete_many("knowledge_assets", {"knowledge_id": article_id})
        await store.delete("knowledge", article_id)
    return {"deleted": len(doomed)}


@app.put("/api/v1/knowledge/{knowledge_id}/assets/{name}")
async def put_knowledge_asset(
    knowledge_id: str,
    name: str,
    body: KnowledgeAssetWrite,
    p: Principal = Depends(principal),
):
    await owned_knowledge(knowledge_id, p)
    if name != body.name:
        fail(400, "knowledge.asset_mismatch", "the asset name does not match the path")
    try:
        raw = base64.b64decode(body.data, validate=True)
    except ValueError:
        fail(400, "knowledge.invalid_asset", "asset data must be base64")
    existing = await store.find_one(
        "knowledge_assets", {"knowledge_id": knowledge_id, "name": name}
    )
    fields = {
        "user_id": p.user_id,
        "knowledge_id": knowledge_id,
        "name": name,
        "content_type": body.content_type,
        "data": body.data,
        "size": len(raw),
        "updated": now(),
    }
    await store.update(
        "knowledge_assets", existing["id"] if existing else ident(), fields, upsert=True
    )
    return {"name": name, "size": len(raw)}


@app.delete("/api/v1/knowledge/{knowledge_id}/assets/{name}")
async def delete_knowledge_asset(
    knowledge_id: str, name: str, p: Principal = Depends(principal)
):
    await owned_knowledge(knowledge_id, p)
    removed = await store.delete_many(
        "knowledge_assets", {"knowledge_id": knowledge_id, "name": name}
    )
    if not removed:
        fail(404, "knowledge.asset_not_found", "asset not found")
    return {"deleted": True}


@app.get("/api/v1/skills")
async def list_account_skills(p: Principal = Depends(principal)):
    rows = await store.find_many("skills", {"user_id": p.user_id}, sort=[("name", 1)])
    return {"items": [account_skill_payload(row) for row in rows]}


@app.get("/api/v1/skill-categories")
async def list_skill_categories(p: Principal = Depends(principal)):
    """Every category the account's skills declare, and what it is shared with.

    A category is not a record somebody creates — it exists because skills say they are
    in it, and stops existing when the last one stops saying so. What is stored is only
    the visibility set for a name, so this reads the names off the skills and joins the
    stored rows onto them. `following` is how many skills in the category actually defer
    to it, which is the number that says whether changing it will do anything.
    """
    rows = await store.find_many("skills", {"user_id": p.user_id})
    stored = await category_visibility(p.user_id)
    found: dict[str, dict[str, Any]] = {}
    for row in rows:
        name = skill_repository.skill_category(row.get("content", ""))
        if not name:
            continue
        item = found.setdefault(
            name,
            {
                "name": name,
                "skills": 0,
                "following": 0,
                "visibility": stored.get(name, {}).get("visibility", "all"),
                "agent_ids": stored.get(name, {}).get("agent_ids", []),
            },
        )
        item["skills"] += 1
        if row.get("visibility") == "category":
            item["following"] += 1
    return {"items": sorted(found.values(), key=lambda item: item["name"].lower())}


@app.put("/api/v1/skill-categories/{name}")
async def set_skill_category_visibility(
    name: str, body: CategoryWrite, p: Principal = Depends(principal)
):
    """Share a whole category, for the skills that follow it.

    On its own this changes nothing about a skill that states its own visibility — that
    is the point of a default. `adopt_all` says to switch those skills to following as
    well, which is what somebody usually means when they narrow a category; it is
    asked for explicitly because it throws away a choice made per skill.

    The answer says how many skills the change actually reaches, so narrowing a
    category that nothing follows reads as the no-op it is instead of looking like it
    worked.
    """
    category = (name or "").strip()[:120]
    if not category:
        fail(400, "category.invalid_name", "a category name is required")
    await validate_account_scope(body, p.user_id)
    existing = await store.find_one(
        "skill_categories", {"user_id": p.user_id, "name": category}
    )
    fields = {**account_scope_fields(body), "updated": now()}
    if existing:
        await store.update("skill_categories", existing["id"], fields)
    else:
        await store.insert(
            "skill_categories",
            {
                "id": ident(),
                "user_id": p.user_id,
                "name": category,
                "created": now(),
                **fields,
            },
        )
    mine = [
        row
        for row in await store.find_many("skills", {"user_id": p.user_id})
        if skill_repository.skill_category(row.get("content", "")) == category
    ]
    adopted = 0
    if body.adopt_all:
        for row in mine:
            if row.get("visibility") == "category":
                continue
            await store.update(
                "skills",
                row["id"],
                {"visibility": "category", "agent_ids": [], "updated": now()},
            )
            adopted += 1
    following = sum(
        1 for row in mine if body.adopt_all or row.get("visibility") == "category"
    )
    return {
        "name": category,
        "following": following,
        "adopted": adopted,
        **account_scope_fields(body),
    }


@app.get("/api/v1/skills/{skill_id}")
async def get_account_skill(skill_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("skills", {"id": skill_id})
    if not row:
        fail(404, "skill.not_found", "skill not found")
    owner(row["user_id"], p)
    return account_skill_payload(row, include_content=True)


@app.post("/api/v1/skills", status_code=201)
async def create_account_skill(body: SkillWrite, p: Principal = Depends(principal)):
    validate_skill_scope(body)
    await validate_account_scope(body, p.user_id)
    await unique_account_name("skills", body.name, p.user_id, "skill", "skill")
    timestamp = now()
    skill_id = await claimed_skill_id(body.content)
    row = {
        "id": skill_id,
        "user_id": p.user_id,
        "name": body.name,
        "content": skill_repository.with_skill_identity(body.content, skill_id),
        **account_scope_fields(body),
        "version": 1,
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("skills", row)
    return account_skill_payload(row, include_content=True)


@app.put("/api/v1/skills/{skill_id}")
async def update_account_skill(
    skill_id: str, body: SkillWrite, p: Principal = Depends(principal)
):
    row = await store.find_one("skills", {"id": skill_id})
    if not row:
        fail(404, "skill.not_found", "skill not found")
    owner(row["user_id"], p)
    validate_skill_scope(body)
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "skills", body.name, p.user_id, "skill", "skill", exclude_id=skill_id
    )
    fields = {
        "name": body.name,
        # The row's own id is written back over whatever the submitted content declares,
        # so editing a skill can neither drop its identity nor rebind it to another one.
        "content": skill_repository.with_skill_identity(body.content, skill_id),
        **account_scope_fields(body),
        "version": skill_version(row) + 1,
        "updated": now(),
    }
    await store.update("skills", skill_id, fields)
    return account_skill_payload({**row, **fields}, include_content=True)


@app.delete("/api/v1/skills/{skill_id}")
async def delete_account_skill(skill_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("skills", {"id": skill_id})
    if not row:
        fail(404, "skill.not_found", "skill not found")
    owner(row["user_id"], p)
    await store.delete("skills", skill_id)
    return {"deleted": True}


@app.get("/api/v1/config-maps")
async def list_maps(p: Principal = Depends(principal)):
    return {
        "items": [
            config_map_payload(r)
            for r in await store.find_many("config_maps", {"user_id": p.user_id})
        ]
    }


def stored_secret_values(row: dict[str, Any] | None) -> dict[str, str]:
    """Name -> ciphertext, as held on the account."""
    values = (row or {}).get("secret_values")
    return values if isinstance(values, dict) else {}


def config_map_fields(body: Mapping, existing: dict[str, Any] | None) -> dict[str, Any]:
    """Encrypt each supplied secret value; a null carries the stored one forward."""
    stored = stored_secret_values(existing)
    encrypted: dict[str, str] = {}
    for key, value in body.secret_values.items():
        if not SAFE_ENV_KEY.fullmatch(key):
            fail(
                400,
                "config_map.invalid_secret_value",
                f"unsafe secret value name: {key}",
            )
        if key.startswith(("ZIDANE_", "AI_AGENT_")):
            fail(
                400,
                "config_map.reserved_secret_value",
                f"reserved secret value name: {key}",
            )
        if value is None:
            # Keep whatever is stored; a name with nothing stored stays declared but unset.
            encrypted[key] = stored.get(key)
            continue
        if not value or len(value.encode()) > 1_000_000:
            fail(
                400,
                "config_map.invalid_secret_value",
                f"the value for {key} must contain 1 to 1000000 bytes",
            )
        encrypted[key] = store.crypto.encrypt(value.encode()).decode()
    return {
        "name": body.name,
        "title": (body.title or body.name).strip(),
        "description": (body.description or "").strip(),
        "normal_values": body.normal_values,
        "secret_values": encrypted,
        **account_scope_fields(body),
    }


def decrypt_secret_values(row: dict[str, Any]) -> dict[str, str]:
    """Plaintext, only ever for the authenticated agent channel."""
    return {
        key: store.crypto.decrypt(ciphertext.encode()).decode()
        for key, ciphertext in stored_secret_values(row).items()
        if ciphertext
    }


def config_map_payload(row: dict[str, Any]) -> dict[str, Any]:
    """Secret values are reported by name; a value is never returned to the browser."""
    return {
        "config_map_id": row["id"],
        "name": row["name"],
        "title": row.get("title") or row["name"],
        "description": row.get("description", ""),
        "normal_values": row.get("normal_values") or {},
        "secret_values": [
            {"key": key, "configured": bool(ciphertext)}
            for key, ciphertext in sorted(stored_secret_values(row).items())
        ],
        "visibility": row.get("visibility", "all"),
        "agent_ids": row.get("agent_ids", []),
        "updated_at": row["updated"],
    }


CATALOG_DIRECTORY = Path(__file__).resolve().parent / "connectors" / "catalog"
CATALOG_SAFE_SLUG = re.compile(r"^[a-z][a-z0-9-]{0,63}$")


def read_catalog() -> dict[str, dict[str, Any]]:
    """The connector templates that ship with this release.

    Content, not code: two files per template, authored in the repository and reviewed
    like anything else. They are read from disk rather than fetched, so the catalog's
    version is this build's version and a template can never arrive from somewhere
    nobody reviewed.
    """
    found: dict[str, dict[str, Any]] = {}
    if not CATALOG_DIRECTORY.is_dir():
        return found
    for entry in sorted(CATALOG_DIRECTORY.iterdir()):
        if not entry.is_dir() or not CATALOG_SAFE_SLUG.fullmatch(entry.name):
            continue
        try:
            config = json.loads((entry / "config.json").read_text())
            content = (entry / "SKILL.md").read_text()
        except (OSError, ValueError):
            log.warning("unreadable connector template %r", entry.name)
            continue
        found[entry.name] = {**config, "template": entry.name, "content": content}
    return found


def catalog_payload(template: dict[str, Any]) -> dict[str, Any]:
    """What the console needs to draw a setup form, and nothing it should not show."""
    return {
        "template": template["template"],
        "version": template.get("version", ""),
        "title": template.get("title") or template["template"],
        "description": template.get("description", ""),
        # Where the picker files it, and whether it leads. Declared by the template so a
        # new one lands in the right place without the console being taught about it.
        "category": template.get("category", ""),
        "recommended": bool(template.get("recommended")),
        "inputs": template.get("inputs", []),
        "verify_kind": "http"
        if (template.get("verify") or {}).get("http")
        else "shell"
        if (template.get("verify") or {}).get("shell")
        else None,
        "asks_expiry": bool((template.get("expires") or {}).get("ask")),
        "requires": template.get("requires", {}),
    }


@app.get("/api/v1/connector-catalog")
async def list_connector_catalog(_: Principal = Depends(principal)):
    """The templates available to start a connector from."""
    return {"items": [catalog_payload(t) for t in read_catalog().values()]}


@app.get("/api/v1/connector-catalog/{template}")
async def get_connector_template(template: str, _: Principal = Depends(principal)):
    found = read_catalog().get(template)
    if not found:
        fail(404, "connector_template.not_found", "connector template not found")
    # The SKILL.md is shown so somebody can read what they are about to trust.
    return {**catalog_payload(found), "content": found["content"]}


NAME_TOKEN = "{NAME}"
INTERPOLATED = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def names_interpolated(value: Any) -> set[str]:
    """Every `${NAME}` anywhere inside a probe fragment."""
    return set(INTERPOLATED.findall(json.dumps(value)))


def without_unset_auth(verify: Any, unset: set[str]) -> Any:
    """Drop the parts of a probe that name a value nobody supplied.

    A template may declare an optional credential — an internal service often needs
    none — but a `${NAME}` in a probe has to resolve or the agent reports the whole
    check `unconfigured`. So an authenticated probe for a service with no token would
    report nothing at all, which is worse than not checking the token: it also stops
    checking that the service answers.

    Pruning happens once, here, where a template becomes a connector: what is stored is
    an ordinary probe that matches the credentials the connector actually has. It is
    deliberately narrow — the `auth` block and individual headers, the two places a
    credential appears in an HTTP probe — so a template cannot lose its URL or its
    expected status this way. Anything else naming an unset value is left alone and
    reports `unconfigured`, which names the value that is missing.
    """
    if not unset or not isinstance(verify, dict):
        return verify
    probe = verify.get("http")
    if not isinstance(probe, dict):
        return verify
    pruned = dict(probe)
    if names_interpolated(pruned.get("auth")) & unset:
        pruned.pop("auth", None)
    headers = pruned.get("headers")
    if isinstance(headers, dict):
        pruned["headers"] = {
            header: value
            for header, value in headers.items()
            if not names_interpolated(value) & unset
        }
    return {**verify, "http": pruned}


def template_slug(name: str) -> str:
    """The connector's name, as a fragment of an environment-variable name."""
    return re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_").upper()


def substitute_name(value: Any, slug: str) -> Any:
    """Replace `{NAME}` throughout a template, so it can be added more than once.

    One value name has exactly one owner, which is what stops two connectors quietly
    fighting over `process.env`. That rule is right, and it would otherwise mean a
    template could only ever be used once: a second `git-ssh` would declare the same
    `GIT_SSH_KEY` and be refused.

    So a template may put `{NAME}` in its value names, its health check, and its
    instructions, and adding it substitutes the connector's own name — `labs` gives
    `GIT_LABS_HOST`, `bitbucket` gives `GIT_BITBUCKET_HOST`. The SKILL.md is substituted
    too, so what the agent reads names the variables it actually has rather than a
    placeholder it has to resolve. It is a copy, so this costs nothing afterwards.
    """
    if isinstance(value, str):
        return value.replace(NAME_TOKEN, slug)
    if isinstance(value, list):
        return [substitute_name(item, slug) for item in value]
    if isinstance(value, dict):
        return {key: substitute_name(item, slug) for key, item in value.items()}
    return value


def connector_payload(
    row: dict[str, Any], *, include_content: bool = False
) -> dict[str, Any]:
    """Secret values by name only — a value is never returned to the browser."""
    payload = {
        "connector_id": row["id"],
        "name": row["name"],
        "title": row.get("title") or row["name"],
        "description": row.get("description", ""),
        "normal_values": row.get("normal_values") or {},
        "secret_values": [
            {"key": key, "configured": bool(ciphertext)}
            for key, ciphertext in sorted(stored_secret_values(row).items())
        ],
        "verify": row.get("verify"),
        "expires": row.get("expires"),
        "source": row.get("source"),
        "visibility": row.get("visibility", "all"),
        "agent_ids": row.get("agent_ids", []),
        "created_at": row["created"],
        "updated_at": row["updated"],
    }
    if include_content:
        payload["content"] = row["content"]
    return payload


def encrypted_values(
    supplied: dict[str, str | None], existing: dict[str, Any] | None
) -> dict[str, Any]:
    """Encrypt each supplied secret value; a null carries the stored one forward."""
    stored = stored_secret_values(existing)
    encrypted: dict[str, Any] = {}
    for key, value in supplied.items():
        if not SAFE_ENV_KEY.fullmatch(key):
            fail(400, "connector.invalid_secret_value", f"unsafe value name: {key}")
        if key.startswith(("ZIDANE_", "AI_AGENT_")):
            fail(400, "connector.reserved_secret_value", f"reserved value name: {key}")
        if value is None:
            encrypted[key] = stored.get(key)
            continue
        if not value or len(value.encode()) > 1_000_000:
            fail(
                400,
                "connector.invalid_secret_value",
                f"the value for {key} must contain 1 to 1000000 bytes",
            )
        encrypted[key] = store.crypto.encrypt(value.encode()).decode()
    return encrypted


@app.get("/api/v1/connectors")
async def list_account_connectors(p: Principal = Depends(principal)):
    return {
        "items": [
            connector_payload(row)
            for row in await store.find_many(
                "connectors", {"user_id": p.user_id}, sort=[("name", 1)]
            )
        ]
    }


@app.get("/api/v1/connectors/{connector_id}")
async def get_account_connector(connector_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("connectors", {"id": connector_id})
    if not row:
        fail(404, "connector.not_found", "connector not found")
    owner(row["user_id"], p)
    return connector_payload(row, include_content=True)


@app.post("/api/v1/connectors", status_code=201)
async def create_account_connector(
    body: ConnectorWrite, p: Principal = Depends(principal)
):
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "connectors", body.name, p.user_id, "connector", "connector"
    )
    connector_id = ident()
    timestamp = now()
    row = {
        "id": connector_id,
        "user_id": p.user_id,
        "name": body.name,
        # The row's own id travels in the file, as a skill's does, so an agent's copy
        # re-links to this row rather than appearing twice.
        "content": skill_repository.with_skill_identity(body.content, connector_id),
        "title": (body.title or body.name).strip(),
        "description": (body.description or "").strip(),
        "normal_values": body.normal_values,
        "secret_values": encrypted_values(body.secret_values, None),
        "verify": body.verify,
        "expires": body.expires,
        "source": {"scope": "account"},
        **account_scope_fields(body),
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("connectors", row)
    return connector_payload(row, include_content=True)


@app.post("/api/v1/connectors/from-template", status_code=201)
async def create_connector_from_template(
    body: ConnectorFromTemplate, p: Principal = Depends(principal)
):
    """Copy a catalog template into the account, filled in.

    A copy, never a link. What comes out is an ordinary connector row the account owns
    outright — editable, publishable, deletable, and indistinguishable afterwards from
    one written by hand. The template it came from is recorded so a console can offer a
    diff when a newer one ships; it never applies on its own, because an upstream edit
    must not be able to break a working integration from outside the account.
    """
    template = read_catalog().get(body.template)
    if not template:
        fail(404, "connector_template.not_found", "connector template not found")
    await validate_account_scope(body, p.user_id)
    name = body.name or body.template
    await unique_account_name("connectors", name, p.user_id, "connector", "connector")
    slug = template_slug(name)
    normal: dict[str, str] = {}
    secrets: dict[str, str | None] = {}
    for declared in template.get("inputs", []):
        # Read by the template's own key, because that is what the form sent; store by
        # the substituted one, which is what the agent will actually look up.
        declared_key = str(declared.get("key", ""))
        key = substitute_name(declared_key, slug)
        if not SAFE_ENV_KEY.fullmatch(key):
            fail(
                400,
                "connector.invalid_value",
                f"{name} does not make a usable variable name ({key})",
            )
        supplied = body.values.get(declared_key, "").strip()
        if not supplied:
            supplied = str(declared.get("default", ""))
        if not supplied and declared.get("required"):
            fail(400, "connector.missing_value", f"{key} is required")
        pattern = declared.get("pattern")
        if supplied and pattern and not re.fullmatch(str(pattern), supplied):
            fail(
                400,
                "connector.invalid_value",
                f"{declared.get('label') or key} is not in the expected form",
            )
        if declared.get("secret"):
            if supplied:
                secrets[key] = supplied
        elif supplied:
            normal[key] = supplied
    # Which declared values ended up with nothing behind them, so the probe can stop
    # naming them. A required one cannot be here: it was refused above.
    unset = (
        {
            substitute_name(str(declared.get("key", "")), slug)
            for declared in template.get("inputs", [])
        }
        - set(normal)
        - set(secrets)
    )
    expires = dict(template.get("expires") or {})
    expires.pop("ask", None)
    expires.pop("help", None)
    if body.expires_at:
        expires["at"] = body.expires_at
    connector_id = ident()
    timestamp = now()
    row = {
        "id": connector_id,
        "user_id": p.user_id,
        "name": name,
        "content": skill_repository.with_skill_identity(
            substitute_name(template["content"], slug), connector_id
        ),
        "title": template.get("title") or name,
        "description": template.get("description", ""),
        "normal_values": normal,
        "secret_values": encrypted_values(secrets, None),
        "verify": without_unset_auth(
            substitute_name(template.get("verify"), slug), unset
        ),
        "expires": expires or None,
        # Provenance for a nudge, never for an update.
        "source": {
            "scope": "catalog",
            "template": body.template,
            "version": str(template.get("version", "")),
        },
        **account_scope_fields(body),
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("connectors", row)
    return connector_payload(row, include_content=True)


@app.put("/api/v1/connectors/{connector_id}")
async def update_account_connector(
    connector_id: str, body: ConnectorWrite, p: Principal = Depends(principal)
):
    row = await store.find_one("connectors", {"id": connector_id})
    if not row:
        fail(404, "connector.not_found", "connector not found")
    owner(row["user_id"], p)
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "connectors", body.name, p.user_id, "connector", "connector", connector_id
    )
    fields = {
        "name": body.name,
        "content": skill_repository.with_skill_identity(body.content, connector_id),
        "title": (body.title or body.name).strip(),
        "description": (body.description or "").strip(),
        "normal_values": body.normal_values,
        "secret_values": encrypted_values(body.secret_values, row),
        "verify": body.verify,
        "expires": body.expires,
        **account_scope_fields(body),
        "updated": now(),
    }
    await store.update("connectors", connector_id, fields)
    return connector_payload({**row, **fields}, include_content=True)


@app.delete("/api/v1/connectors/{connector_id}")
async def delete_account_connector(
    connector_id: str, p: Principal = Depends(principal)
):
    row = await store.find_one("connectors", {"id": connector_id})
    if not row:
        fail(404, "connector.not_found", "connector not found")
    owner(row["user_id"], p)
    await store.delete("connectors", connector_id)
    return {"deleted": True}


@app.put("/api/v1/config-maps/{map_id}")
async def put_map(map_id: str, body: Mapping, p: Principal = Depends(principal)):
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "config_maps", body.name, p.user_id, "config_map", "config map", map_id
    )
    row = await store.find_one("config_maps", {"id": map_id})
    if row:
        owner(row["user_id"], p)
    fields = config_map_fields(body, row)
    if row:
        await store.update("config_maps", map_id, {**fields, "updated": now()})
    else:
        await store.insert(
            "config_maps",
            {
                "id": map_id,
                "user_id": p.user_id,
                **fields,
                "created": now(),
                "updated": now(),
            },
        )
    return config_map_payload({**fields, "id": map_id, "updated": now()})


@app.post("/api/v1/config-maps", status_code=201)
async def create_map(body: Mapping, p: Principal = Depends(principal)):
    return await put_map(ident(), body, p)


@app.delete("/api/v1/config-maps/{map_id}")
async def delete_map(map_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("config_maps", {"id": map_id})
    if not row:
        fail(404, "config_map.not_found", "config map not found")
    owner(row["user_id"], p)
    await store.delete("config_maps", map_id)
    return {"deleted": True}


@app.get("/api/v1/agents/{agent_id}/memories")
async def list_agent_memories(
    agent_id: str,
    query: str = "",
    limit: int = 100,
    p: Principal = Depends(principal),
):
    await owned_agent(agent_id, p)
    result = await plane.request(
        agent_id,
        "MEMORY_QUERY",
        query=query[:1_000],
        limit=max(1, min(limit, 500)),
        include_restricted=True,
    )
    if not result.get("ok"):
        fail(
            400, "memory.query_failed", str(result.get("error", "memory query failed"))
        )
    return {"items": result.get("items", [])}


@app.post("/api/v1/agents/{agent_id}/memories", status_code=201)
async def create_agent_memory(
    agent_id: str, body: MemoryWrite, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    result = await plane.request(agent_id, "MEMORY_STORE", **body.model_dump())
    if not result.get("ok"):
        fail(400, "memory.rejected", str(result.get("error", "memory was rejected")))
    return result["memory"]


@app.delete("/api/v1/agents/{agent_id}/memories/{memory_id}")
async def delete_agent_memory(
    agent_id: str, memory_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    result = await plane.request(agent_id, "MEMORY_DELETE", memory_id=memory_id)
    if not result.get("ok"):
        fail(404, "memory.not_found", "memory not found")
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/sync", status_code=202)
async def sync_agent(
    agent_id: str, body: SyncRequest, p: Principal = Depends(principal)
):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    values, secret_values = {}, {}
    for map_id in body.config_map_ids:
        row = await shared_account_row(
            "config_maps", map_id, p.user_id, agent_id, "config_map", "config map"
        )
        values.update(row.get("normal_values") or {})
        secret_values.update(decrypt_secret_values(row))
    revision = ident()
    if not await plane.send(
        agent_id,
        "APPLY_STATE",
        revision=revision,
        config=values,
        secrets=secret_values,
    ):
        fail(409, "agent.offline", "agent is not connected")
    await store.update("agents", agent_id, {"desired": revision})
    return {"revision": revision, "status": "pending"}


async def account_resources_for(user_id: str, agent_id: str) -> dict[str, list[dict]]:
    """Everything the account shares with this agent, ready to hand over.

    Split out from the route because the agent asks for this itself, on its own timer —
    see the `ACCOUNT_SYNC_REQUEST` frame. Both paths must send exactly the same thing,
    or a scheduled sync and a clicked one would disagree.

    Secret values are decrypted here and nowhere else, for the authenticated agent
    channel alone. The caller is responsible for clearing them afterwards.
    """
    skills, configs, knowledge, connectors = [], [], [], []
    # Read once: a skill that defers resolves against these, and only a skill can.
    categories = await category_visibility(user_id)
    for row in await store.find_many("skills", {"user_id": user_id}):
        if visible_to_agent(row, agent_id, categories):
            skills.append(
                {
                    "source_id": row["id"],
                    "name": row["name"],
                    # The agent keeps this beside its copy and hands it back when it has
                    # an edit of its own, which is what turns the answer to a sync into
                    # a compare-and-set rather than a race.
                    "version": skill_version(row),
                    "content": skill_repository.with_skill_identity(
                        row["content"], row["id"]
                    ),
                }
            )
    for row in await store.find_many("config_maps", {"user_id": user_id}):
        if visible_to_agent(row, agent_id):
            configs.append(
                {
                    "source_id": row["id"],
                    "name": row["name"],
                    "title": row.get("title") or row["name"],
                    "description": row.get("description", ""),
                    "normal_values": row.get("normal_values") or {},
                    "secret_values": sorted(stored_secret_values(row)),
                    "secret_entries": decrypt_secret_values(row),
                }
            )
    for row in await store.find_many("connectors", {"user_id": user_id}):
        if visible_to_agent(row, agent_id):
            connectors.append(
                {
                    "source_id": row["id"],
                    "name": row["name"],
                    "content": skill_repository.with_skill_identity(
                        row["content"], row["id"]
                    ),
                    "title": row.get("title") or row["name"],
                    "description": row.get("description", ""),
                    "normal_values": row.get("normal_values") or {},
                    "secret_values": sorted(stored_secret_values(row)),
                    "secret_entries": decrypt_secret_values(row),
                    "verify": row.get("verify"),
                    "expires": row.get("expires"),
                }
            )
    assets: dict[str, list[dict[str, str]]] = {}
    for asset in await store.find_many("knowledge_assets", {"user_id": user_id}):
        assets.setdefault(asset["knowledge_id"], []).append(
            {"name": asset["name"], "data": asset["data"]}
        )
    for row in await store.find_many("knowledge", {"user_id": user_id}):
        if visible_to_agent(row, agent_id):
            knowledge.append(
                {
                    "id": row["id"],
                    "parent_id": row.get("parent_id"),
                    "name": row["name"],
                    "description": row.get("description", ""),
                    "tags": row.get("tags", []),
                    "content": row.get("content", ""),
                    "assets": assets.get(row["id"], []),
                }
            )
    return {
        "skills": skills,
        "configs": configs,
        "knowledge": knowledge,
        "connectors": connectors,
    }


# Strong references to in-flight syncs: a bare `create_task` may be garbage collected
# mid-flight, which loses the sync and the log line that would have explained it.
_syncs: set[asyncio.Task[Any]] = set()


SKILL_PUSH_LIMIT = 200


class SyncTooLarge(Exception):
    """The resources shared with an agent do not fit in one frame."""


async def adopt_pushed_skills(
    user_id: str, agent_id: str, result: Any
) -> list[dict[str, Any]]:
    """Take back the edits an agent made to skills it imported.

    A sync used to be one-way, so an edit made on an agent — by a person in its console,
    or by the agent itself through `draft_skill` — lived until the next refresh rewrote
    it. The agent now answers a refresh with the copies it has changed, and this is
    where they land.

    It is a compare-and-set, not a favour: the agent names the version its copy came
    down at, and the write applies only while the row is still there. Anything else is
    refused, and the agent marks its copy `conflict` when the newer row reaches it —
    neither side is thrown away by a machine.

    **Content only.** A row's name is account state: unique across the account, and what
    `$name` resolves to for every agent that has it. Letting one agent rename it, or
    collide it with another, is not what "my edit should not be lost" asks for.
    """
    skills = result.get("skills") if isinstance(result, dict) else None
    pushes = skills.get("push") if isinstance(skills, dict) else None
    if not isinstance(pushes, list) or not pushes:
        return []
    categories = await category_visibility(user_id)
    outcomes: list[dict[str, Any]] = []
    for raw in pushes[:SKILL_PUSH_LIMIT]:
        if not isinstance(raw, dict):
            continue
        source_id = str(raw.get("source_id") or "")
        content = raw.get("content")
        base = safe_nonnegative_int(raw.get("base_version"))
        if (
            not source_id
            or not isinstance(content, str)
            or not content
            or len(content.encode()) > 1_000_000
        ):
            continue
        row = await store.find_one("skills", {"id": source_id, "user_id": user_id})
        # A row the agent may no longer see is not one it may still write to: the same
        # visibility that takes the copy off its disk governs what it can push back.
        if not row or not visible_to_agent(row, agent_id, categories):
            outcomes.append({"source_id": source_id, "outcome": "unknown"})
            continue
        current = skill_version(row)
        if current != base:
            outcomes.append(
                {"source_id": source_id, "outcome": "stale", "version": current}
            )
            continue
        stamped = skill_repository.with_skill_identity(content, source_id)
        if stamped == row.get("content"):
            continue
        version = current + 1
        await store.update(
            "skills",
            source_id,
            {"content": stamped, "version": version, "updated": now()},
        )
        log.info(
            "agent %s published its edit of skill %s as version %s",
            agent_id,
            source_id,
            version,
        )
        outcomes.append(
            {"source_id": source_id, "outcome": "updated", "version": version}
        )
    return outcomes


async def account_sync_rounds(
    user_id: str,
    agent_id: str,
    deliver: Callable[[dict[str, list[dict]]], Awaitable[Any]],
) -> Any:
    """One sync: hand over what the account shares, then take back what the agent changed.

    A second round runs only when the first came back with edits that applied. Adopting
    them moves the rows, and until the agent sees the new versions it is still holding
    what looks to it like an unpublished local change — one more refresh settles that,
    and because the agent's own text is then what comes down, there is nothing left to
    push and the exchange ends. The bound is structural, not a retry count: `deliver` is
    called twice at most.
    """
    result: Any = {}
    adopted: list[dict[str, Any]] = []
    for final_round in (False, True):
        payload = await account_resources_for(user_id, agent_id)
        if len(json.dumps(payload).encode()) > 1_500_000:
            raise SyncTooLarge
        try:
            result = await deliver(payload)
        finally:
            forget_secret_entries(payload)
        if final_round:
            break
        adopted = await adopt_pushed_skills(user_id, agent_id, result)
        if not any(item["outcome"] == "updated" for item in adopted):
            break
    if adopted and isinstance(result, dict):
        result = {**result, "adopted": adopted}
    return result


def push_account_resources(agent_id: str) -> None:
    """Send this agent what the account shares with it, without blocking the caller."""

    async def run() -> None:
        agent = await store.find_one("agents", {"id": agent_id})
        if not agent:
            return

        async def deliver(payload: dict[str, list[dict]]) -> Any:
            # Unwrapped here so both callers hand `account_sync_rounds` the same thing:
            # the REST relay returns the agent's result, this one returns the frame.
            response = await plane.request(
                agent_id, "AGENT_DATA", operation="account.refresh", **payload
            )
            if not isinstance(response, dict) or not response.get("ok"):
                return {}
            return response.get("result")

        try:
            await account_sync_rounds(agent["user_id"], agent_id, deliver)
        except SyncTooLarge:
            log.warning("account resources too large to sync to agent %s", agent_id)
        except Exception as error:  # noqa: BLE001
            log.warning("account sync to %s failed: %s", agent_id, error)

    task = asyncio.create_task(run())
    _syncs.add(task)
    task.add_done_callback(_syncs.discard)


def forget_secret_entries(payload: dict[str, list[dict]]) -> None:
    """Drop the plaintext once it has crossed the channel it was decrypted for."""
    for item in (*payload["configs"], *payload["connectors"]):
        item["secret_entries"] = {}


@app.post("/api/v1/agents/{agent_id}/account-sync")
async def resync_account_resources(agent_id: str, p: Principal = Depends(principal)):
    """Refresh this agent's imported copies against the account resources it can see.

    Copies whose source is no longer shared with the agent are removed from it, so
    revoking visibility actually takes the value off the agent's disk. Resources the
    agent has never imported are left alone; importing stays an explicit choice.
    """
    await owned_agent(agent_id, p)
    try:
        return await account_sync_rounds(
            p.user_id,
            agent_id,
            lambda payload: agent_storage_request(
                agent_id, p, "account.refresh", **payload
            ),
        )
    except SyncTooLarge:
        fail(
            413,
            "agent.import_too_large",
            "the account resources shared with this agent are too large to sync",
        )


async def visible_rooms(user_id: str) -> list[dict[str, Any]]:
    """The caller's personal rooms, then the organization rooms they are a member of."""
    personal = await store.find_many("rooms", {"user_id": user_id, "org_id": None})
    shared = await store.find_many(
        "rooms", {"member_ids": user_id}, sort=[("created", 1)]
    )
    return personal + shared


def room_payload(room: dict[str, Any]) -> dict[str, Any]:
    return {
        "room_id": room["id"],
        "name": room["name"],
        "is_default": room.get("is_default", False),
        "org_id": room.get("org_id"),
        "owner_id": room["user_id"],
        "member_count": len(room.get("member_ids", [])) if room.get("org_id") else 1,
        "agent_ids": [entry["agent_id"] for entry in room.get("agents", [])],
        "created": room["created"],
    }


@app.get("/api/v1/rooms")
async def list_rooms(p: Principal = Depends(principal)):
    await store.default_room(p.user_id, ident(), now())
    # The same self-repair for the organization's room: an organization founded before
    # there was one, or a membership that predates it, still lands in it here.
    membership = await membership_of(p.user_id)
    if membership and membership["status"] == "active":
        await join_org_room(membership["org_id"], p.user_id)
    return {"items": [room_payload(r) for r in await visible_rooms(p.user_id)]}


# The inbox is a list of what to read next, not an archive: a conversation that has not
# moved in the last two hundred is not what somebody is looking for.
ACTIVITY_THREAD_LIMIT = 200
# A line of the newest message, enough for a row to say what it is about.
ACTIVITY_PREVIEW_CHARS = 160
# What a reader triages by, read straight off the newest message nobody has read.
ACTIVITY_FIELDS = ["author_type", "author_id", "text", "kind", "outcome", "created"]
# Marks for conversations that no longer exist are swept once there are enough of them
# to be worth a query; below this they cost nothing and are never reported.
READ_MARK_CAP = 2_000
# A conversation id reaches us from the agent for a scheduled run, and a mark is a
# field path in one document, where a dot would mean something else entirely.
READ_MARK_KEY = re.compile(r"^(?:room|agent|thread):[A-Za-z0-9_-]{1,200}$")


def read_key(kind: str, conversation_id: str) -> str:
    """How a conversation is named in the read map.

    A room and an agent could share an id, and a conversation hangs off both, so the
    kind is part of the key rather than something a reader has to infer.
    """
    return f"{kind}:{conversation_id}"


def mentions_person(text: str, name: str) -> bool:
    """Whether this message writes to this person by name.

    `@all` is not one: in a room it dispatches to every agent, which is the opposite of
    a message addressed to somebody. A name with a space in it is matched whole, so
    "@Ada Lovelace" is a mention of her and "@Ada" alone is not.
    """
    if not name:
        return False
    return bool(
        re.search(rf"@{re.escape(name)}(?![\w-])", text or "", flags=re.IGNORECASE)
    )


async def working_threads(thread_ids: list[str]) -> set[str]:
    """Conversations an agent is answering right now.

    Read from the deliveries, like `working_on`, and bounded by the same window: a
    delivery left behind by a disconnect is not work in progress.
    """
    if not thread_ids:
        return set()
    cutoff = now() - WORKING_TTL_SECONDS
    return {
        delivery["thread_id"]
        for collection in ("chat_deliveries", "prompt_deliveries")
        for delivery in await store.find_many(
            collection,
            {"thread_id": {"$in": thread_ids}, "status": "sent"},
            limit=500,
        )
        if delivery["created"] > cutoff and delivery.get("thread_id")
    }


async def conversation_read_marks(
    user_id: str, totals: dict[str, int], alive: dict[str, Any]
) -> dict[str, int]:
    """This person's read marks for the conversations being reported.

    The first read of all seeds the map from the totals as they stand: read tracking
    starts the day somebody signs in to it, and an account with a year of history behind
    it should not open to a year of unread. After that a conversation with no mark is
    entirely unread, which is what makes a new agent announce itself.
    """
    if await store.seed_read_marks(user_id, totals):
        return dict(totals)
    marks = await store.read_marks(user_id)
    if len(marks) > READ_MARK_CAP:
        await prune_read_marks(user_id, marks, alive)
    return {key: int(marks.get(key, 0)) for key in totals}


async def prune_read_marks(
    user_id: str, marks: dict[str, int], alive: dict[str, Any]
) -> None:
    """Forget marks for rooms, agents and conversations that are gone.

    Only once the map is big enough to be worth the query that answers what still
    exists — which is every conversation, not just the ones the rail is reporting.
    """
    live = {read_key("room", item) for item in alive["room_ids"]}
    live |= {read_key("agent", item) for item in alive["agent_ids"]}
    live |= {
        read_key("thread", row["id"])
        for row in await store.find_many("threads", alive["threads"], fields=["id"])
    }
    await store.forget_read_marks(user_id, [key for key in marks if key not in live])


async def activity_speakers(rows: list[dict[str, Any]]) -> dict[str, str]:
    """What to call whoever spoke last in each of these conversations.

    An agent in a shared room is somebody else's, so the name cannot come from the
    caller's own roster; a person's comes from the same place the transcript reads it.
    """
    people = await user_names(
        {
            row["author_id"]
            for row in rows
            if row.get("author_type") == "user" and row.get("author_id")
        }
    )
    agents = await store.find_many(
        "agents",
        {
            "id": {
                "$in": sorted(
                    {
                        row["author_id"]
                        for row in rows
                        if row.get("author_type") != "user" and row.get("author_id")
                    }
                )
            }
        },
        fields=["id", "name"],
    )
    return people | {row["id"]: row["name"] for row in agents}


def activity_facts(
    newest: dict[str, Any] | None, named: dict[str, str], my_name: str
) -> dict[str, Any]:
    """The newest thing nobody has read, and whether it is addressed to this person.

    Facts only: whether a failed run outranks a mention is the console's to decide, and
    it is the one that knows what it has room to show.
    """
    if not newest:
        return {"newest": None, "mention": False}
    text = newest.get("text") or ""
    return {
        "newest": {
            "author_type": newest.get("author_type"),
            "author_name": named.get(newest.get("author_id") or "", "Somebody"),
            "text": text[:ACTIVITY_PREVIEW_CHARS],
            # Present only on a message the control plane generated — a failed run, a
            # connector that went down, a reply the provider refused — never on one
            # somebody wrote.
            "kind": newest.get("kind"),
            "outcome": newest.get("outcome"),
            "created": newest.get("created"),
        },
        # Written to this person by name, which is not the same as having been said near
        # them.
        "mention": mentions_person(text, my_name),
    }


@app.get("/api/v1/chat/activity")
async def chat_activity(p: Principal = Depends(principal)):
    """What has been said in every conversation, what is unread, and what wants reading.

    The browser cannot work out what is unread on a conversation it is not looking at
    without polling every one of them, so this answers for the whole rail at once. It
    reports a *running total* of messages the account did not write rather than a count
    since some timestamp: the difference from the read mark is what is new. Two integers
    cannot disagree about a clock the way two timestamps can. In a shared room what
    somebody else wrote is as new as what an agent did.

    A room's and an agent's total is its **main stream** alone; every conversation
    opened on it carries its own. That is what keeps a badge honest — looking at a
    room's list of topics reads the list, not the replies inside twenty conversations
    nobody has opened — and it is what gives the inbox something to list. Conversations
    are listed only while they are unread, newest first, each with the facts a reader
    triages by: who spoke, what it was, whether it names them, whether an agent is still
    working on it. A main stream carries the same facts, because that is where an event
    with no conversation lands — a failed scheduled run, a connector that went down.
    """
    rooms = await visible_rooms(p.user_id)
    agents = await store.find_many("agents", {"user_id": p.user_id})
    room_ids = [room["id"] for room in rooms]
    agent_ids = [agent["id"] for agent in agents]
    incoming = {"author_id": {"$ne": p.user_id}}
    # The main stream alone: what was said inside a conversation is that conversation's
    # to count, or opening a room would read every reply in it.
    stream = {"thread_id": None}
    room_query = {"room_id": {"$in": room_ids}, **stream, **incoming}
    agent_query = {"agent_id": {"$in": agent_ids}, **stream, **incoming}
    room_counts = await store.group_count("messages", room_query, "room_id")
    agent_counts = await store.group_count("messages", agent_query, "agent_id")
    room_newest = await store.group_newest(
        "messages", room_query, "room_id", "created", ACTIVITY_FIELDS
    )
    agent_newest = await store.group_newest(
        "messages", agent_query, "agent_id", "created", ACTIVITY_FIELDS
    )
    # Every conversation the caller can see, whichever side it hangs off: a room thread
    # is reached through membership, a direct one through owning the agent.
    thread_scope = {
        "$or": [{"room_id": {"$in": room_ids}}, {"agent_id": {"$in": agent_ids}}]
    }
    threads = await store.find_many(
        "threads",
        thread_scope,
        sort=[("last_activity", -1)],
        limit=ACTIVITY_THREAD_LIMIT,
    )
    # A conversation whose id cannot be a mark could never be read, so it is left out
    # rather than listed as something nobody can clear.
    threads = [
        row for row in threads if READ_MARK_KEY.match(read_key("thread", row["id"]))
    ]
    thread_ids = [row["id"] for row in threads]
    thread_counts = await store.group_count(
        "messages", {"thread_id": {"$in": thread_ids}, **incoming}, "thread_id"
    )
    totals = (
        {read_key("room", item): room_counts.get(item, 0) for item in room_ids}
        | {read_key("agent", item): agent_counts.get(item, 0) for item in agent_ids}
        | {read_key("thread", item): thread_counts.get(item, 0) for item in thread_ids}
    )
    marks = await conversation_read_marks(
        p.user_id,
        totals,
        {"room_ids": room_ids, "agent_ids": agent_ids, "threads": thread_scope},
    )
    unread = [
        row
        for row in threads
        if thread_counts.get(row["id"], 0) > marks.get(read_key("thread", row["id"]), 0)
    ]
    listed = [row["id"] for row in unread]
    thread_newest = await store.group_newest(
        "messages",
        {"thread_id": {"$in": listed}, **incoming},
        "thread_id",
        "created",
        ACTIVITY_FIELDS,
    )
    working = await working_threads(listed)
    named = await activity_speakers(
        [*room_newest.values(), *agent_newest.values(), *thread_newest.values()]
    )
    my_name = display_name(await store.find_one("users", {"id": p.user_id}))
    return {
        "rooms": [
            {
                "room_id": room_id,
                "messages": room_counts.get(room_id, 0),
                "last_message_at": (room_newest.get(room_id) or {}).get("created"),
                **activity_facts(room_newest.get(room_id), named, my_name),
            }
            for room_id in room_ids
        ],
        "agents": [
            {
                "agent_id": agent_id,
                "messages": agent_counts.get(agent_id, 0),
                "last_message_at": (agent_newest.get(agent_id) or {}).get("created"),
                **activity_facts(agent_newest.get(agent_id), named, my_name),
            }
            for agent_id in agent_ids
        ],
        "threads": [
            {
                "thread_id": row["id"],
                "room_id": row.get("room_id"),
                "agent_id": row.get("agent_id"),
                "title": row.get("title") or "Untitled conversation",
                "status": row.get("status", "live"),
                "messages": thread_counts.get(row["id"], 0),
                "last_message_at": (thread_newest.get(row["id"]) or {}).get("created")
                or row.get("last_activity", row["created"]),
                # Still being answered — the one state that is happening rather than
                # being the case.
                "working": row["id"] in working,
                **activity_facts(thread_newest.get(row["id"]), named, my_name),
            }
            for row in unread
        ],
        # What this account has read, so a second browser agrees with the first.
        "read": marks,
    }


@app.put("/api/v1/chat/read")
async def mark_conversations_read(body: ReadMarks, p: Principal = Depends(principal)):
    """Record how much of each conversation this person has read.

    Account state rather than browser state, so reading a conversation on a laptop does
    not leave it unread on the machine in the next room. Written with `$max`: marks only
    ever go up, which is what makes it safe for two tabs — or two machines — to report
    at once without one of them un-reading what the other read.
    """
    marks = {
        key: max(0, int(value))
        for key, value in list(body.marks.items())[:READ_MARK_CAP]
        if READ_MARK_KEY.match(key)
    }
    await store.mark_read(p.user_id, marks)
    return {"marks": len(marks)}


@app.post("/api/v1/rooms", status_code=201)
async def create_room(body: RoomCreate, p: Principal = Depends(principal)):
    """A personal room, or — with `shared` — a room in the caller's organization.

    A shared room starts with its creator as its only member and no agents: people are
    invited, and each brings their own agents in.
    """
    room = {
        "id": ident(),
        "user_id": p.user_id,
        "name": body.name.strip() or "Room",
        "is_default": False,
        "created": now(),
    }
    if body.shared:
        membership = await active_membership(p)
        room |= {
            "org_id": membership["org_id"],
            "created_by": p.user_id,
            "member_ids": [p.user_id],
            "agents": [],
        }
    await store.insert("rooms", room)
    return room_payload(room)


@app.get("/api/v1/rooms/{room_id}")
async def get_room(room_id: str, p: Principal = Depends(principal)):
    """Who is in a room and which agents answer in it, with enough to draw each."""
    room = await visible_room(room_id, p)
    agents = await room_agents(room)
    member_ids = room.get("member_ids") or [room["user_id"]]
    names = await user_names(set(member_ids) | {agent["user_id"] for agent in agents})
    added = {entry["agent_id"]: entry for entry in room.get("agents", [])}
    online = await online_agent_ids([agent["id"] for agent in agents])
    # What each person is in the organization, so the room can say who runs it.
    roles = {
        row["user_id"]: row["role"]
        for row in await store.find_many(
            "org_memberships",
            {"org_id": room.get("org_id"), "status": "active"},
            fields=["id", "user_id", "role"],
        )
        if room.get("org_id")
    }
    return {
        **room_payload(room),
        "can_manage": await may_manage_room(room, p),
        "members": [
            {
                "user_id": user_id,
                "display_name": names[user_id],
                "is_owner": user_id == room["user_id"],
                "role": roles.get(user_id, "member"),
            }
            for user_id in member_ids
        ],
        "agents": [
            {
                "agent_id": agent["id"],
                "name": agent["name"],
                "description": agent.get("description", ""),
                "icon": icon_payload(agent.get("icon")),
                "online": agent["id"] in online,
                "owner": {
                    "user_id": agent["user_id"],
                    "display_name": names[agent["user_id"]],
                },
                "added_by": added.get(agent["id"], {}).get(
                    "added_by", agent["user_id"]
                ),
            }
            for agent in sorted(agents, key=lambda agent: agent["name"].lower())
        ],
    }


def shared_room(room: dict[str, Any]) -> None:
    if not room.get("org_id"):
        fail(409, "room.personal", "a personal room has no members or added agents")


def not_the_default_room(room: dict[str, Any]) -> None:
    """Its membership is the organization's, so it is not edited a person at a time."""
    if room.get("is_default"):
        fail(
            409,
            "room.default",
            "everyone in the organization is in this room",
        )


@app.post("/api/v1/rooms/{room_id}/members", status_code=201)
async def add_room_member(
    room_id: str, body: RoomMemberAdd, p: Principal = Depends(principal)
):
    """Invite somebody from the same organization. Any member may."""
    room = await visible_room(room_id, p)
    shared_room(room)
    not_the_default_room(room)
    member = await membership_of(body.user_id)
    if not member or member["org_id"] != room["org_id"] or member["status"] != "active":
        fail(404, "org.member_not_found", "member not found")
    await store.update_where(
        "rooms", {"id": room_id}, {"$addToSet": {"member_ids": body.user_id}}
    )
    return await get_room(room_id, p)


@app.delete("/api/v1/rooms/{room_id}/members/{user_id}")
async def remove_room_member(
    room_id: str, user_id: str, p: Principal = Depends(principal)
):
    """Leave a room, or — as its owner or an org admin — take somebody out of it.

    The owner cannot leave: a room always has somebody who can manage it, so the owner
    deletes it instead.
    """
    room = await visible_room(room_id, p)
    shared_room(room)
    not_the_default_room(room)
    if user_id != p.user_id and not await may_manage_room(room, p):
        fail(403, "room.forbidden", "only the room's owner or an admin can do this")
    if user_id not in room.get("member_ids", []):
        fail(404, "room.member_not_found", "member not found")
    if user_id == room["user_id"]:
        fail(409, "room.owner", "the room's owner cannot leave it; delete it instead")
    await leave_room(room, user_id)
    return {"deleted": True}


async def leave_room(room: dict[str, Any], user_id: str) -> None:
    """Take a person out of a room, and their agents with them."""
    theirs = {
        agent["id"] for agent in await room_agents(room) if agent["user_id"] == user_id
    }
    for agent_id in theirs:
        await remove_agent_from_room(room, agent_id)
    await store.update_where(
        "rooms", {"id": room["id"]}, {"$pull": {"member_ids": user_id}}
    )


@app.post("/api/v1/rooms/{room_id}/agents", status_code=201)
async def add_room_agent(
    room_id: str, body: RoomAgentAdd, p: Principal = Depends(principal)
):
    """Bring one of your own agents into a room. Nobody can add somebody else's.

    Everybody in the room can then mention it, and it answers with its owner's
    credentials, memory, and tools — the owner watches what it is asked from its
    Activity page. Names must be unique in the room, or a mention could not say which.
    """
    room = await visible_room(room_id, p)
    shared_room(room)
    agent = await owned_agent(body.agent_id, p)
    present = await room_agents(room)
    if any(item["id"] == agent["id"] for item in present):
        return await get_room(room_id, p)
    if any(item["name"].lower() == agent["name"].lower() for item in present):
        fail(
            409,
            "room.agent_name_in_use",
            "an agent with this name is already in the room",
        )
    await store.update_where(
        "rooms",
        {"id": room_id, "agents.agent_id": {"$ne": agent["id"]}},
        {
            "$push": {
                "agents": {
                    "agent_id": agent["id"],
                    "added_by": p.user_id,
                    "added": now(),
                }
            }
        },
    )
    return await get_room(room_id, p)


@app.delete("/api/v1/rooms/{room_id}/agents/{agent_id}")
async def remove_room_agent(
    room_id: str, agent_id: str, p: Principal = Depends(principal)
):
    """Take an agent out of a room: its owner may at any time, as may the room's managers."""
    room = await visible_room(room_id, p)
    shared_room(room)
    agent = next(
        (item for item in await room_agents(room) if item["id"] == agent_id), None
    )
    if not agent:
        fail(404, "room.agent_not_found", "agent is not in this room")
    if agent["user_id"] != p.user_id and not await may_manage_room(room, p):
        fail(403, "room.forbidden", "only the agent's owner or the room's owner can")
    await remove_agent_from_room(room, agent_id)
    return {"deleted": True}


async def remove_agent_from_room(room: dict[str, Any], agent_id: str) -> None:
    await store.update_where(
        "rooms", {"id": room["id"]}, {"$pull": {"agents": {"agent_id": agent_id}}}
    )
    await release_room_sessions(room["id"], agent_ids={agent_id})


async def release_room_sessions(
    room_id: str,
    *,
    agent_ids: set[str] | None = None,
    thread_id: str | None = None,
) -> None:
    """Ask agents to drop the sessions they hold for a room's conversations.

    A room thread has no single agent — every agent mentioned in it keeps a session under
    the thread's id — so who holds what is read from the deliveries. An agent that is
    offline keeps its session until its own retention sweeps it.
    """
    query: dict[str, Any] = {"room_id": room_id}
    if agent_ids is not None:
        query["agent_id"] = {"$in": sorted(agent_ids)}
    if thread_id is not None:
        query["thread_id"] = thread_id
    held = {
        (row["agent_id"], row.get("thread_id") or room_id)
        for row in await store.find_many(
            "chat_deliveries", query, fields=["agent_id", "thread_id"]
        )
    }
    for agent_id, conversation_id in sorted(held):
        await plane.send(agent_id, "DELETE_THREAD", conversation_id=conversation_id)


@app.delete("/api/v1/rooms/{room_id}")
async def delete_room(room_id: str, p: Principal = Depends(principal)):
    """Forget a room and everything said in it.

    The default room is not deletable: `list_rooms` recreates one the moment none is
    there, so deleting it would only look like it had worked. Every agent that answered
    here is told to let go of the sessions it kept for the room. An organization room
    can only be deleted by its owner or an org admin.
    """
    room = await visible_room(room_id, p)
    if room.get("is_default"):
        fail(409, "room.default", "the default room cannot be deleted")
    if not await may_manage_room(room, p):
        fail(403, "room.forbidden", "only the room's owner or an admin can delete it")
    await erase_room(room)
    return {"deleted": True}


async def erase_room(room: dict[str, Any]) -> None:
    room_id = room["id"]
    await release_room_sessions(room_id)
    await store.delete_many("messages", {"room_id": room_id})
    await store.delete_many("threads", {"room_id": room_id})
    if not room.get("org_id"):
        # In an organization room the deliveries are what other people's agents were
        # asked, and they are their owners' record of it; a personal room has no one else.
        await store.delete_many("chat_deliveries", {"room_id": room_id})
    await store.delete("rooms", room_id)


@app.get("/api/v1/rooms/{room_id}/messages")
async def room_messages(room_id: str, p: Principal = Depends(principal)):
    room = await visible_room(room_id, p)
    return {
        "items": await message_payloads({"room_id": room_id}, None),
        "working": await working_agents(room),
    }


@app.get("/api/v1/rooms/{room_id}/events")
async def room_events(
    room_id: str,
    conversation_id: str,
    limit: int = 500,
    p: Principal = Depends(principal),
):
    """A room conversation's live events, from every agent in the room.

    What a member watches a reply arrive through when the agent answering is not theirs,
    and whose own feed they therefore cannot read. Narrowed to the room's own stream or
    one of its threads, and to agents still in the room.
    """
    room = await visible_room(room_id, p)
    if conversation_id != room_id:
        thread = await store.find_one("threads", {"id": conversation_id})
        if not thread or thread.get("room_id") != room_id:
            fail(404, "thread.not_found", "thread not found")
    agent_ids = [agent["id"] for agent in await room_agents(room)]
    rows = await store.find_many(
        "agent_events",
        {
            "agent_id": {"$in": agent_ids},
            "event.conversation_id": conversation_id,
        },
        sort=[("created", -1)],
        limit=max(1, min(limit, 2_000)),
    )
    return {
        "items": [
            {"created": row["created"], "agent_id": row["agent_id"], **row["event"]}
            for row in reversed(rows)
        ]
    }


async def working_agents(room: dict[str, Any]) -> list[str]:
    """Agents this room is currently waiting on.

    A delivery sits at `sent` until `PROMPT_DONE` arrives, so it is also what is left
    behind if the agent disconnects mid-prompt. Both bounds below exist for that: the
    agent has to still be connected, and the delivery has to be recent enough to
    plausibly still be running.
    """
    deliveries = await store.find_many(
        "chat_deliveries", {"room_id": room["id"], "status": "sent"}, limit=100
    )
    if not deliveries:
        return []
    cutoff = now() - WORKING_TTL_SECONDS
    online = {
        agent["id"]
        for agent in await room_agents(room)
        if agent.get("status") == "ONLINE"
    }
    return sorted(
        {
            delivery["agent_id"]
            for delivery in deliveries
            if delivery["created"] > cutoff and delivery["agent_id"] in online
        }
    )


def mentioned_agents(
    text: str, agents: list[dict[str, Any]], *, exclude: set[str] | None = None
) -> list[dict[str, Any]]:
    exclude = exclude or set()
    lowered = text.lower()
    if re.search(r"(?<![\w-])@all(?![\w-])", lowered):
        return [agent for agent in agents if agent["id"] not in exclude]
    targets = []
    for agent in agents:
        names = (agent["name"], agent["id"])
        if any(
            re.search(
                rf"(?<![\w-])@{re.escape(candidate.lower())}(?![\w-])",
                lowered,
            )
            for candidate in names
        ):
            if agent["id"] not in exclude:
                targets.append(agent)
    return targets


async def speaker(
    requested_by: str | None, source_agent_id: str | None
) -> dict[str, Any] | None:
    """Who is talking, as the agent is told: a person in the room, or another agent."""
    if source_agent_id:
        agent = await store.find_one("agents", {"id": source_agent_id})
        return {
            "type": "agent",
            "agent_id": source_agent_id,
            "name": agent["name"] if agent else "",
        }
    if requested_by:
        user = await store.find_one("users", {"id": requested_by})
        return {
            "type": "user",
            "user_id": requested_by,
            "display_name": display_name(user),
        }
    return None


WORKING_REACTION = "\N{EYES}"
MAX_REACTIONS = 12


def valid_emoji(value: str) -> str | None:
    """An emoji, and nothing that could pass for a sentence or a field name.

    A reaction is a map key in MongoDB and a chip in the console, so what is accepted is
    narrow on purpose: no dots or dollars, which Mongo reads as structure, and no
    letters, digits or whitespace, which would turn a mark into a label nobody agreed to.
    """
    emoji = str(value or "").strip()
    if not 1 <= len(emoji) <= 8:
        return None
    if any(
        character.isalnum()
        or character.isspace()
        or character in ".$"
        or ord(character) < 0x20
        for character in emoji
    ):
        return None
    return emoji


async def react(
    message_id: str | None,
    agent_id: str,
    *,
    working: bool,
    emoji: str = WORKING_REACTION,
) -> None:
    """Mark a message, and unmark it.

    A room dispatches to something that takes minutes to answer, and until it answers
    there was nothing on the message to say it had been picked up — so a person asks
    again, or assumes it was missed. The agent puts a mark on what it read, the way
    somebody in a chat room does, and takes it off when it replies. The eyes go on with
    the delivery, without the agent being asked; any other mark is the agent's own doing,
    and a message takes only so many before it is noise rather than an answer.
    """
    if not message_id:
        return
    if working:
        row = await store.find_one("messages", {"id": message_id})
        marks = (row or {}).get("reactions") or {}
        if emoji not in marks and len(marks) >= MAX_REACTIONS:
            return
    await store.update_where(
        "messages",
        {"id": message_id},
        {("$addToSet" if working else "$pull"): {f"reactions.{emoji}": agent_id}},
    )


async def delivery_message_id(delivery_id: str) -> str | None:
    """Which message a delivery was answering, whichever kind of delivery it is."""
    for collection in ("chat_deliveries", "prompt_deliveries"):
        row = await store.find_one(collection, {"id": delivery_id})
        if row and row.get("agent_id"):
            return row.get("message_id")
    return None


async def dispatch_group_message(
    room: dict[str, Any],
    text: str,
    trace_id: str,
    targets: list[dict[str, Any]],
    *,
    hop: int,
    visited: list[str],
    source_agent_id: str | None,
    thread_id: str | None = None,
    requested_by: str | None = None,
    message_id: str | None = None,
) -> list[str]:
    """Send a room message to the agents it mentions.

    `requested_by` is the person whose message started the chain, carried through every
    relay, so an agent's owner can see who set their agent to work. In an organization
    room the agent is also told who is speaking, and whether that is its owner.
    `message_id` is what was said, so an agent that takes it up can mark it as read.
    """
    if hop > 4:
        return []
    # Only a shared room has anybody in it but the agents' owner to tell apart.
    author = (
        await speaker(requested_by, source_agent_id) if room.get("org_id") else None
    )
    sent = []
    for agent in targets:
        if await store.count("chat_deliveries", {"trace_id": trace_id}) >= 20:
            break
        delivery_id = ident()
        chain = list(dict.fromkeys([*visited, agent["id"]]))
        await store.insert(
            "chat_deliveries",
            {
                "id": delivery_id,
                "room_id": room["id"],
                "thread_id": thread_id,
                "message_id": message_id,
                "user_id": room["user_id"],
                "requested_by": requested_by,
                "text": text[:2_000],
                "trace_id": trace_id,
                "agent_id": agent["id"],
                "source_agent_id": source_agent_id,
                "hop": hop,
                "visited": chain,
                "status": "pending",
                "created": now(),
            },
        )
        delivered = await plane.send(
            agent["id"],
            "PROMPT",
            delivery_id=delivery_id,
            # A thread is its own session; the room's own stream uses the room id.
            conversation_id=thread_id or room["id"],
            text=text,
            mentions=[target["name"] for target in targets],
            trace_id=trace_id,
            author=author
            and (
                {**author, "is_owner": author["user_id"] == agent["user_id"]}
                if author["type"] == "user"
                else author
            ),
            group_chat={
                "room_id": room["id"],
                "hop": hop,
                "source_agent_id": source_agent_id,
                "instruction": "Reply normally. Mention @agent-name or @all only when another agent should continue the discussion.",
            },
            profile_id="",
        )
        await store.update(
            "chat_deliveries",
            delivery_id,
            {"status": "sent" if delivered else "offline"},
        )
        if delivered:
            sent.append(agent["id"])
            await react(message_id, agent["id"], working=True)
    return sent


@app.post("/api/v1/rooms/{room_id}/messages", status_code=202)
async def post_room_message(
    room_id: str, body: RoomMessage, p: Principal = Depends(principal)
):
    room = await visible_room(room_id, p)
    trace, message_id = ident(), ident()
    await store.insert(
        "messages",
        {
            "id": message_id,
            "room_id": room_id,
            "agent_id": None,
            "thread_id": None,
            "author_type": "user",
            "author_id": p.user_id,
            "text": body.text,
            "trace_id": trace,
            "created": now(),
        },
    )
    targets = mentioned_agents(body.text, await room_agents(room))
    sent = await dispatch_group_message(
        room,
        body.text,
        trace,
        targets,
        hop=0,
        visited=[],
        source_agent_id=None,
        requested_by=p.user_id,
        message_id=message_id,
    )
    return {"trace_id": trace, "deliveries": sent}


@app.post("/api/v1/agents/{agent_id}/export", status_code=202)
async def export_agent(agent_id: str, p: Principal = Depends(principal)):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    archive_id, upload_token = ident(), token_value()
    archive_path = store.archive_dir / f"{archive_id}.tar.gz"
    await store.insert(
        "archives",
        {
            "id": archive_id,
            "user_id": p.user_id,
            "agent_id": agent_id,
            "kind": "export",
            "path": str(archive_path),
            "token_digest": token_digest(upload_token),
            "status": "pending",
            "checksum": "",
            "created": now(),
        },
    )
    if not await plane.send(
        agent_id,
        "EXPORT",
        export_id=archive_id,
        filename=f"{agent_id}-{archive_id}.tar.gz",
        upload_url=f"{public_url()}/api/v1/agent-archives/{archive_id}/upload?token={upload_token}",
    ):
        await store.update("archives", archive_id, {"status": "offline"})
        fail(409, "agent.offline", "agent is not connected")
    return {"export_id": archive_id, "status": "pending"}


@app.put("/api/v1/agent-archives/{archive_id}/upload", status_code=204)
async def upload_agent_archive(archive_id: str, token: str, request: Request):
    archive = await store.find_one("archives", {"id": archive_id})
    if not archive or archive["kind"] != "export":
        fail(404, "archive.not_found", "archive not found")
    if not hmac.compare_digest(archive["token_digest"], token_digest(token)):
        fail(401, "archive.invalid_token", "invalid archive upload token")
    content_length = int(request.headers.get("content-length", "0") or "0")
    if content_length > 100 * 1024 * 1024:
        fail(413, "archive.too_large", "archive exceeds 100 MiB")
    body = await request.body()
    if not body or len(body) > 100 * 1024 * 1024:
        fail(413, "archive.too_large", "archive exceeds 100 MiB")
    destination = Path(archive["path"])
    destination.write_bytes(body)
    os.chmod(destination, 0o600)
    await store.update(
        "archives",
        archive_id,
        {"status": "ready", "checksum": hashlib.sha256(body).hexdigest()},
    )


@app.get("/api/v1/agents/{agent_id}/exports/{archive_id}")
async def download_agent_export(
    agent_id: str, archive_id: str, p: Principal = Depends(principal)
):
    archive = await store.find_one("archives", {"id": archive_id})
    if not archive or archive["kind"] != "export" or archive["agent_id"] != agent_id:
        fail(404, "archive.not_found", "archive not found")
    owner(archive["user_id"], p)
    if archive["status"] != "ready" or not Path(archive["path"]).is_file():
        fail(409, "archive.pending", "export is not ready")
    return FileResponse(archive["path"], filename=f"{agent_id}-{archive_id}.tar.gz")


@app.post("/api/v1/agents/{agent_id}/imports", status_code=202)
async def import_agent(
    agent_id: str, body: ImportRequest, p: Principal = Depends(principal)
):
    if body.mode not in {"validate", "merge", "replace"}:
        fail(400, "import.invalid_mode", "mode must be validate, merge, or replace")
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    try:
        raw = base64.b64decode(body.archive_base64, validate=True)
    except ValueError:
        fail(400, "import.invalid_archive", "archive must be base64")
    if not raw or len(raw) > 100 * 1024 * 1024:
        fail(413, "archive.too_large", "archive exceeds 100 MiB")
    import_id, download_token = ident(), token_value()
    path = store.archive_dir / f"{import_id}.tar.gz"
    path.write_bytes(raw)
    os.chmod(path, 0o600)
    await store.insert(
        "archives",
        {
            "id": import_id,
            "user_id": p.user_id,
            "agent_id": agent_id,
            "kind": "import",
            "path": str(path),
            "token_digest": token_digest(download_token),
            "status": "pending",
            "checksum": hashlib.sha256(raw).hexdigest(),
            "created": now(),
        },
    )
    sent = await plane.send(
        agent_id,
        "IMPORT",
        import_id=import_id,
        mode=body.mode,
        download_url=f"{public_url()}/api/v1/agent-archives/{import_id}/download?token={download_token}",
    )
    if not sent:
        fail(409, "agent.offline", "agent is not connected")
    return {"import_id": import_id, "status": "pending"}


@app.get("/api/v1/agent-archives/{archive_id}/download")
async def download_agent_import(archive_id: str, token: str):
    archive = await store.find_one("archives", {"id": archive_id})
    if not archive or archive["kind"] != "import":
        fail(404, "archive.not_found", "archive not found")
    if not hmac.compare_digest(archive["token_digest"], token_digest(token)):
        fail(401, "archive.invalid_token", "invalid archive download token")
    return FileResponse(archive["path"], filename=f"{archive_id}.tar.gz")


def repository_failure(error: skill_repository.RepositoryError):
    fail(error.status, error.code, error.message)


def repository_payload(row: dict[str, Any]) -> dict[str, Any]:
    """The token is never returned, only whether one is stored."""
    return {
        "url": row["url"],
        "provider": row["provider"],
        "visibility": row.get("visibility", "private"),
        "default_branch": row.get("default_branch") or "",
        "token_configured": bool(row.get("token")),
        "last_export": row.get("last_export"),
        "last_import": row.get("last_import"),
        "updated_at": row["updated"],
    }


async def configured_repository(
    user_id: str,
) -> tuple[dict[str, Any], skill_repository.SkillRepository]:
    row = await store.find_one("skill_repositories", {"user_id": user_id})
    if not row:
        fail(404, "repository.not_configured", "configure a skill repository first")
    token = (
        store.crypto.decrypt(row["token"].encode()).decode() if row.get("token") else ""
    )
    if not token and row.get("visibility") != "public":
        fail(409, "repository.no_token", "the repository has no access token")
    try:
        client = skill_repository.SkillRepository(row["url"], token, row["provider"])
    except skill_repository.RepositoryError as error:
        repository_failure(error)
    return row, client


@app.get("/api/v1/skill-repository")
async def read_skill_repository(p: Principal = Depends(principal)):
    row = await store.find_one("skill_repositories", {"user_id": p.user_id})
    return (
        repository_payload(row)
        if row
        else {
            "url": "",
            "provider": "",
            "visibility": "private",
            "default_branch": "",
            "token_configured": False,
            "last_export": None,
            "last_import": None,
            "updated_at": 0,
        }
    )


@app.put("/api/v1/skill-repository")
async def write_skill_repository(
    body: SkillRepositoryWrite, p: Principal = Depends(principal)
):
    try:
        remote = skill_repository.parse_remote(body.url, body.provider)
    except skill_repository.RepositoryError as error:
        repository_failure(error)
    existing = await store.find_one("skill_repositories", {"user_id": p.user_id})
    stored_token = existing.get("token") if existing else None
    if body.token is None and not stored_token and body.visibility != "public":
        fail(
            400,
            "repository.token_required",
            "a private repository needs an access token",
        )
    if body.token is not None:
        token = (
            store.crypto.encrypt(body.token.encode()).decode() if body.token else None
        )
    else:
        token = stored_token
    fields = {
        "user_id": p.user_id,
        "url": body.url.strip(),
        "provider": remote["provider"],
        "visibility": body.visibility,
        "default_branch": (body.default_branch or "").strip(),
        "token": token,
        "updated": now(),
    }
    row_id = existing["id"] if existing else ident()
    await store.update("skill_repositories", row_id, fields, upsert=True)
    return repository_payload({**fields, "id": row_id})


@app.post("/api/v1/skill-repository/from-template", status_code=201)
async def create_skill_repository_from_template(
    body: SkillRepositoryFromTemplate, p: Principal = Depends(principal)
):
    """Make a private repository from the resource template, and connect to it.

    The first five minutes are the hard part of Git integration: somebody has to know
    that the branch wants `skills/`, `config-maps/` and `knowledge/` laid out a
    particular way, and the way to find that out was to export into an empty repository
    and read what came back. The template is that knowledge as files, and this copies it
    into a repository of their own.

    Connecting is part of the same action rather than a second step. A repository made
    for this account and then not wired to it is a strictly worse position than before
    the button existed: it looks done and syncs nothing.
    """
    try:
        created = await skill_repository.create_from_template(
            body.token,
            body.name.strip(),
            owner=body.owner.strip(),
            private=body.private,
        )
    except skill_repository.RepositoryError as error:
        repository_failure(error)
    existing = await store.find_one("skill_repositories", {"user_id": p.user_id})
    fields = {
        "user_id": p.user_id,
        "url": created["url"],
        "provider": created["provider"],
        "visibility": "private" if created["private"] else "public",
        "default_branch": created["default_branch"],
        "token": store.crypto.encrypt(body.token.encode()).decode(),
        "updated": now(),
    }
    row_id = existing["id"] if existing else ident()
    await store.update("skill_repositories", row_id, fields, upsert=True)
    return {
        **repository_payload({**fields, "id": row_id}),
        "full_name": created["full_name"],
    }


@app.delete("/api/v1/skill-repository")
async def delete_skill_repository(p: Principal = Depends(principal)):
    row = await store.find_one("skill_repositories", {"user_id": p.user_id})
    if not row:
        fail(404, "repository.not_configured", "no skill repository is configured")
    await store.delete("skill_repositories", row["id"])
    return {"deleted": True}


@app.get("/api/v1/skill-repository/branches")
async def list_skill_repository_branches(p: Principal = Depends(principal)):
    _, client = await configured_repository(p.user_id)
    try:
        return await client.branches()
    except skill_repository.RepositoryError as error:
        repository_failure(error)


@app.post("/api/v1/account/export", status_code=200)
async def export_account_to_repository(
    body: SkillPushRequest, p: Principal = Depends(principal)
):
    """Commit the account's skills, config maps and knowledge onto a branch.

    Connectors are left out on purpose, and this is the place somebody would add them.
    The catalog is already how a connector reaches a new account, and what a branch
    could carry would be inert: a secret exports by name only, so an imported connector
    would sit permanently `unconfigured` with a health check that never has an answer.
    The folder would also enumerate every service the account reaches — sites, account
    emails, credential shapes — on a branch that is shared more widely than the
    credentials it implies. A connector travels by the catalog, by `account.refresh`,
    or inside a portable agent archive. See `docs/connectors.md`.
    """
    row, client = await configured_repository(p.user_id)
    skills = [
        {"id": skill["id"], "name": skill["name"], "content": skill["content"]}
        for skill in await store.find_many(
            "skills", {"user_id": p.user_id}, sort=[("name", 1)]
        )
    ]
    config_maps = [
        {
            "name": row_map["name"],
            "title": row_map.get("title") or row_map["name"],
            "description": row_map.get("description", ""),
            "normal_values": row_map.get("normal_values") or {},
            # Names only. The values stay here, encrypted.
            "secret_values": sorted(stored_secret_values(row_map)),
        }
        for row_map in await store.find_many(
            "config_maps", {"user_id": p.user_id}, sort=[("name", 1)]
        )
    ]
    articles = await store.find_many("knowledge", {"user_id": p.user_id})
    if not skills and not config_maps and not articles:
        fail(409, "repository.nothing_to_export", "this account has nothing to export")
    assets: dict[str, list[dict[str, str]]] = {}
    for asset in await store.find_many("knowledge_assets", {"user_id": p.user_id}):
        assets.setdefault(asset["knowledge_id"], []).append(asset)
    try:
        branch = skill_repository.valid_branch(body.branch)
        base = skill_repository.valid_branch(
            body.base
            or row.get("default_branch")
            or (await client.branches())["default_branch"]
        )
        files = skill_repository.build_files(skills, config_maps)
        binaries: dict[str, str] = {}
        paths = skill_repository.knowledge_paths(articles)
        for article in articles:
            directory = paths[article["id"]]
            name = skill_repository.slug(article["name"])
            files[f"{directory}/{name}.md"] = skill_repository.knowledge_markdown(
                article
            )
            for asset in assets.get(article["id"], []):
                binaries[f"{directory}/{asset['name']}"] = asset["data"]
        result = await client.push(branch, base, files, body.message, binaries)
    except skill_repository.RepositoryError as error:
        repository_failure(error)
    await store.update(
        "skill_repositories",
        row["id"],
        {"last_export": {"at": now(), "branch": branch}},
    )
    return {
        "skills": len(skills),
        "config_maps": len(config_maps),
        "knowledge": len(articles),
        **result,
    }


@app.post("/api/v1/account/import", status_code=200)
async def import_account_from_repository(
    body: SkillPullRequest, p: Principal = Depends(principal)
):
    """Pull a branch's skills and config maps in: the branch wins, nothing is deleted."""
    row, client = await configured_repository(p.user_id)
    try:
        branch = skill_repository.valid_branch(body.branch)
        incoming = await client.pull(branch)
    except skill_repository.RepositoryError as error:
        repository_failure(error)

    counts = {
        "skills": {"created": 0, "updated": 0},
        "config_maps": {"created": 0, "updated": 0},
        "knowledge": {"created": 0, "updated": 0},
    }
    items: list[dict[str, Any]] = []
    for record in incoming["skills"]:
        # The id the file declares is what says which skill this is. The name is only a
        # label, and matching on it is what used to turn a rename on the branch into a
        # second copy here; a file that has never carried an id still matches by name.
        if record["id"]:
            existing = await store.find_one(
                "skills", {"user_id": p.user_id, "id": record["id"]}
            )
        else:
            existing = await store.find_one(
                "skills", {"user_id": p.user_id, "name": record["name"]}
            )
        namesake = await store.find_one(
            "skills", {"user_id": p.user_id, "name": record["name"]}
        )
        if namesake and (not existing or namesake["id"] != existing["id"]):
            # Names are unique per account, so a rename that collides is reported rather
            # than applied: a branch cannot silently merge two skills into one.
            items.append(
                {
                    "kind": "skills",
                    "name": record["name"],
                    "outcome": "conflict",
                    "detail": "another skill already has this name",
                }
            )
            continue
        skill_id = (
            existing["id"] if existing else await claimed_skill_id(record["content"])
        )
        fields = {
            "name": record["name"],
            "content": skill_repository.with_skill_identity(
                record["content"], skill_id
            ),
            "version": skill_version(existing) + 1 if existing else 1,
            "updated": now(),
        }
        if existing:
            await store.update("skills", skill_id, fields)
        else:
            await store.insert(
                "skills",
                {
                    "id": skill_id,
                    "user_id": p.user_id,
                    "visibility": "all",
                    "agent_ids": [],
                    "created": now(),
                    **fields,
                },
            )
        counts["skills"]["updated" if existing else "created"] += 1
        items.append(
            {
                "kind": "skills",
                "name": record["name"],
                "outcome": "updated" if existing else "created",
            }
        )
    for record in incoming["config_maps"]:
        existing = await store.find_one(
            "config_maps", {"user_id": p.user_id, "name": record["name"]}
        )
        stored = stored_secret_values(existing)
        # A repository never carries a value, so every declared name keeps whatever
        # the account already holds for it, and stays unset when it holds nothing.
        fields = {
            "name": record["name"],
            "title": record["title"] or record["name"],
            "description": record["description"],
            "normal_values": record["normal_values"],
            "secret_values": {key: stored.get(key) for key in record["secret_values"]},
            "updated": now(),
        }
        if existing:
            await store.update("config_maps", existing["id"], fields)
        else:
            await store.insert(
                "config_maps",
                {
                    "id": ident(),
                    "user_id": p.user_id,
                    "visibility": "all",
                    "agent_ids": [],
                    "created": now(),
                    **fields,
                },
            )
        counts["config_maps"]["updated" if existing else "created"] += 1
        items.append(
            {
                "kind": "config_maps",
                "name": record["name"],
                "outcome": "updated" if existing else "created",
                "unset_secrets": [
                    key for key in record["secret_values"] if not stored.get(key)
                ],
            }
        )
    await store.update(
        "skill_repositories",
        row["id"],
        {"last_import": {"at": now(), "branch": branch}},
    )
    for record in incoming.get("knowledge", []):
        existing = await store.find_one(
            "knowledge", {"user_id": p.user_id, "id": record["id"]}
        )
        fields = {
            "user_id": p.user_id,
            "parent_id": record.get("parent_id"),
            "name": record["name"],
            "description": record["description"],
            "tags": record["tags"],
            "content": record["content"],
            "updated": now(),
        }
        if existing:
            await store.update("knowledge", record["id"], fields)
        else:
            # The repository's own id is kept, so a re-import updates in place rather
            # than growing a second copy of the same article.
            await store.update(
                "knowledge",
                record["id"],
                {
                    **fields,
                    "visibility": "all",
                    "agent_ids": [],
                    "created": now(),
                },
                upsert=True,
            )
        counts["knowledge"]["updated" if existing else "created"] += 1
        await store.delete_many("knowledge_assets", {"knowledge_id": record["id"]})
        for asset in record.get("assets", []):
            await store.insert(
                "knowledge_assets",
                {
                    "id": ident(),
                    "user_id": p.user_id,
                    "knowledge_id": record["id"],
                    "name": asset["name"],
                    "content_type": "application/octet-stream",
                    "data": asset["data"],
                    "size": len(asset["data"]),
                    "updated": now(),
                },
            )
        items.append(
            {
                "kind": "knowledge",
                "name": record["name"],
                "outcome": "updated" if existing else "created",
            }
        )
    return {"branch": branch, "counts": counts, "items": items}


@app.get("/healthz")
async def healthz():
    return {"ok": True, "version": "1.0.0"}


@app.get("/readyz")
async def readyz():
    try:
        await store.client.admin.command({"ping": 1})
        await store.redis.ping()
    except Exception as error:
        fail(
            503, "service.not_ready", f"persistence unavailable: {type(error).__name__}"
        )
    return {"ok": True, "mongodb": "ready", "redis": "ready"}


@app.websocket("/ws/agent")
async def agent_socket(ws: WebSocket):
    await ws.accept()
    agent_id = ""
    try:
        while True:
            message = await ws.receive_json()
            if (
                not isinstance(message, dict)
                or len(json.dumps(message, separators=(",", ":"))) > 2 * 1024 * 1024
            ):
                await ws.close(code=1009, reason="message exceeds protocol limit")
                return
            if message.get("protocol_version", 1) != 1:
                await ws.send_json(
                    {
                        "type": "ERROR",
                        "code": "protocol.unsupported_version",
                        "message": "only protocol version 1 is supported",
                    }
                )
                await ws.close(code=1002)
                return
            kind = message.get("type")
            if kind not in KNOWN_AGENT_FRAMES:
                # Not fatal — an agent newer than this server may send something it does
                # not know yet — but never silent: this is where a frame added on one
                # side and not the other goes to be lost.
                log.warning(
                    "unhandled agent frame %r from agent %s", kind, agent_id or "?"
                )
            if kind == "REGISTER":
                session_value = message.get("session_token", "")
                auth = None
                existing = None
                if session_value:
                    session = await store.consume(
                        "agent_sessions", {"digest": token_digest(session_value)}
                    )
                    if session and session["expires"] > now():
                        source_key = await store.find_one(
                            "agent_keys", {"id": session["source_key_id"]}
                        )
                        existing = await store.find_one(
                            "agents", {"id": session["agent_id"]}
                        )
                        if (
                            source_key
                            and source_key["revoked"] is None
                            and existing
                            and existing["user_id"] == session["user_id"]
                        ):
                            auth = source_key
                    if not auth:
                        await ws.send_json(
                            {
                                "type": "ERROR",
                                "code": "auth.invalid_session",
                                "message": "invalid or expired agent session",
                            }
                        )
                        await ws.close(code=1008)
                        return
                else:
                    key = message.get("api_key", "")
                    auth = await store.find_one(
                        "agent_keys", {"digest": token_digest(key), "revoked": None}
                    )
                if not auth:
                    await ws.send_json(
                        {
                            "type": "ERROR",
                            "code": "auth.invalid_api_key",
                            "message": "invalid agent api key",
                        }
                    )
                    await ws.close(code=1008)
                    return
                if not existing:
                    existing = await store.find_one(
                        "agents",
                        {
                            "user_id": auth["user_id"],
                            "name": message.get("name", "zidane-agent"),
                        },
                    )
                if not existing and await agent_was_removed(
                    auth, message.get("name", "zidane-agent")
                ):
                    await ws.send_json(
                        {
                            "type": "ERROR",
                            "code": "agent.removed",
                            "message": "this agent was removed from its account; "
                            "register it with a new key to add it back",
                        }
                    )
                    await ws.close(code=1008)
                    return
                agent_id = existing["id"] if existing else ident()
                registered_at = now()
                managed_info = existing.get("managed_info", {}) if existing else {}
                registered_name = managed_info.get(
                    "name", message.get("name", "zidane-agent")
                )
                registered_description = managed_info.get(
                    "description", message.get("description", "")
                )
                registered_capacity = int(
                    managed_info.get("capacity", message.get("capacity", 1))
                )
                registered_capabilities = dict(message.get("capabilities", {}))
                if managed_info:
                    registered_capabilities["parallel_sessions"] = registered_capacity
                await store.update(
                    "agents",
                    agent_id,
                    {
                        "user_id": auth["user_id"],
                        "name": registered_name,
                        "version": message.get("version", ""),
                        # Told on every REGISTER and never kept until now. An upgrade is
                        # a command somebody runs on a host, so which host it is is half
                        # of what "this agent is out of date" has to say.
                        "hostname": str(message.get("hostname", ""))[:200],
                        "platform": str(message.get("platform", ""))[:40],
                        "arch": str(message.get("arch", ""))[:40],
                        "description": registered_description,
                        "capacity": registered_capacity,
                        "status": "ONLINE",
                        "capabilities": registered_capabilities,
                        "last_seen": registered_at,
                        "desired": existing.get("desired", "") if existing else "",
                        "applied": existing.get("applied", "") if existing else "",
                    },
                    upsert=True,
                )
                await plane.register(agent_id, ws, registered_at)
                if not session_value:
                    await store.delete_many("agent_sessions", {"agent_id": agent_id})
                session, session_expires = await issue_agent_session(
                    agent_id, auth["user_id"], auth["id"]
                )
                await ws.send_json(
                    {
                        "type": "REGISTERED",
                        "protocol_version": 1,
                        "agent_id": agent_id,
                        "session_token": session,
                        "session_expires_at": session_expires,
                    }
                )
                current = await store.find_one("agents", {"id": agent_id})
                if (
                    current
                    and current.get("managed_info")
                    and current.get("agent_info_revision")
                    != current.get("applied_agent_info_revision")
                ):
                    await plane.send(
                        agent_id,
                        "APPLY_AGENT_INFO",
                        revision=current["agent_info_revision"],
                        **current["managed_info"],
                    )
                continue
            if not agent_id:
                await ws.close(code=1008)
                return
            seen_at = now()
            if not await plane.touch(agent_id, seen_at):
                await ws.close(code=1012, reason="connection superseded")
                return
            await store.update(
                "agents", agent_id, {"last_seen": seen_at, "status": "ONLINE"}
            )
            if kind in {"MEMORY_RESULT", "AGENT_DATA_RESULT"}:
                await plane.resolve_or_forward(agent_id, message)
                continue
            if kind == "ACCOUNT_SYNC_REQUEST":
                # Spawned, never awaited. This runs *inside* the receive loop for this
                # socket, and `account.refresh` is an RPC answered by the same socket —
                # awaiting it here means the loop cannot read the reply it is waiting
                # for, and the sync deadlocks until the 15s timeout while every later
                # frame queues behind it.
                push_account_resources(agent_id)
                continue
            if kind == "PONG":
                plane.last_pong[agent_id] = seen_at
                telemetry = {
                    key: message[key]
                    for key in (
                        "capacity_used",
                        "capacity",
                        "uptime_seconds",
                        "rss_bytes",
                        "heap_used_bytes",
                        "heap_total_bytes",
                        "external_bytes",
                        "cpu_user_micros",
                        "cpu_system_micros",
                        "cpu_percent",
                        "memory_total_bytes",
                        "disk_used_bytes",
                        "disk_total_bytes",
                        "load_average",
                        # Which model the agent is actually running under, as it
                        # reports it — the profile is agent-owned, so this is the
                        # only place the control plane can learn it.
                        "llm",
                    )
                    if key in message
                }
                telemetry["observed_at"] = seen_at
                await store.update(
                    "agents",
                    agent_id,
                    {"telemetry": telemetry, "last_heartbeat": seen_at},
                )
                await store.insert(
                    "agent_metrics",
                    {
                        "id": ident(),
                        "agent_id": agent_id,
                        "values": telemetry,
                        "created": seen_at,
                        "expires_at": retention_expiry(),
                    },
                )
                continue
            if kind == "LOG":
                level = str(message.get("level", "info")).lower()
                if level not in {"debug", "info", "warning", "error", "critical"}:
                    level = "info"
                fields = message.get("fields", {})
                if not isinstance(fields, dict):
                    fields = {}
                await store.insert(
                    "agent_logs",
                    {
                        "id": ident(),
                        "agent_id": agent_id,
                        "level": level,
                        "message": str(message.get("message", ""))[:10_000],
                        "fields": fields,
                        "created": seen_at,
                        "expires_at": retention_expiry(),
                    },
                )
                continue
            if kind in {"LLM_AUTH_EVENT", "LLM_AUTH_PROMPT", "LLM_AUTH_DONE"}:
                flow = await store.find_one(
                    "llm_auth_flows", {"id": str(message.get("flow_id", ""))}
                )
                if not flow or flow.get("agent_id") != agent_id:
                    continue
                if kind == "LLM_AUTH_EVENT":
                    event = safe_llm_auth_event(message.get("event"))
                    status = (
                        "waiting_user"
                        if event["type"] in {"device_code", "auth_url"}
                        else "running"
                    )
                    await store.update(
                        "llm_auth_flows",
                        flow["id"],
                        {"status": status, "event": event, "updated": now()},
                    )
                elif kind == "LLM_AUTH_PROMPT":
                    await store.update(
                        "llm_auth_flows",
                        flow["id"],
                        {
                            "status": "waiting_input",
                            "prompt": safe_llm_auth_prompt(message),
                            "updated": now(),
                        },
                    )
                else:
                    configured = bool(message.get("configured"))
                    cancelled = bool(message.get("cancelled"))
                    status = (
                        "succeeded"
                        if configured
                        else "cancelled"
                        if cancelled
                        else "failed"
                    )
                    auth_method = str(message.get("auth_method", flow["auth_method"]))[
                        :40
                    ]
                    source = str(message.get("source", ""))[:500]
                    await store.update(
                        "llm_auth_flows",
                        flow["id"],
                        {
                            "status": status,
                            "configured": configured,
                            "source": source or None,
                            "error": None
                            if configured
                            else str(message.get("error", "Login failed"))[:2_000],
                            "prompt": None,
                            "updated": now(),
                        },
                    )
                    if configured:
                        await mark_agent_provider_authenticated(
                            agent_id, flow["provider"], auth_method, source
                        )
                        # A credential refused is the one refusal a person can end
                        # without the agent being asked anything, and signing in again
                        # is exactly what its badge told them to do. Leaving the badge
                        # up until the next prompt would make the fix look ignored.
                        current = await store.find_one("agents", {"id": agent_id})
                        if (current or {}).get("llm_block", {}).get("reason") == "auth":
                            await store.update("agents", agent_id, {"llm_block": None})
                continue
            if kind in {
                "PROMPT_EVENT",
                "PROMPT_DONE",
                "BUSY",
                "REACT",
                "EXPORT_READY",
                "IMPORT_DONE",
                "STATE_APPLIED",
                "STATE_REJECTED",
                "RESOURCE_APPLIED",
                "RESOURCE_REJECTED",
                "THREAD_COMPACTED",
                "THREAD_COMPACT_FAILED",
                "THREAD_DELETED",
                "TASK_REPORT",
                "CONNECTOR_STATUS",
                "AGENT_INFO_APPLIED",
                "AGENT_INFO_REJECTED",
            }:
                await store.insert(
                    "agent_events",
                    {
                        "id": ident(),
                        "agent_id": agent_id,
                        "event": message,
                        "created": now(),
                        "expires_at": retention_expiry(),
                    },
                )
                if kind == "BUSY":
                    # Not a failure: the agent is full, or that thread is mid-run.
                    await store.update(
                        "prompt_deliveries",
                        message.get("delivery_id", ""),
                        {"status": "queued"},
                    )
                    refused = await store.find_one(
                        "chat_deliveries", {"id": message.get("delivery_id", "")}
                    )
                    if refused:
                        # It has not taken this up, so its mark comes off again.
                        await store.update(
                            "chat_deliveries", refused["id"], {"status": "busy"}
                        )
                        await react(refused.get("message_id"), agent_id, working=False)
                if kind == "PROMPT_DONE":
                    await store.delete(
                        "prompt_deliveries", message.get("delivery_id", "")
                    )
                    # A direct-chat reply is recorded on its thread; a room reply is
                    # handled by the chat_deliveries branch below.
                    # A direct reply lands on the agent's stream, or on the thread it
                    # was asked in. A room reply is handled by chat_deliveries below.
                    conversation = str(message.get("conversation_id", ""))
                    thread = await store.find_one("threads", {"id": conversation})
                    final = str(message.get("final_text", ""))[:100_000]
                    direct = conversation == agent_id or (
                        thread and thread.get("agent_id") == agent_id
                    )
                    # A failure goes where the reply would have gone, so the answer to
                    # "why has it not said anything?" is in the conversation that asked
                    # rather than only in the agent's log.
                    failure = prompt_failure_message(message)
                    # What the attempt says about the agent, beyond this conversation.
                    # A completed prompt is the only proof the provider is serving it
                    # again, so it is what clears a standing refusal — including one
                    # with no stated wait, which nothing else would ever end.
                    if (block := model_block(message)) is not None:
                        await store.update("agents", agent_id, {"llm_block": block})
                    recorded = {"text": final} if final else failure
                    if direct and recorded:
                        timestamp = now()
                        await store.insert(
                            "messages",
                            {
                                "id": ident(),
                                "agent_id": agent_id,
                                "room_id": None,
                                "thread_id": thread["id"] if thread else None,
                                "author_type": "agent",
                                "author_id": agent_id,
                                "created": timestamp,
                                **recorded,
                            },
                        )
                        if thread:
                            discord_activity = (
                                {"discord.reply_activity": timestamp}
                                if (thread.get("discord") or {}).get(
                                    "parent_channel_id"
                                )
                                else {}
                            )
                            await store.update(
                                "threads",
                                thread["id"],
                                {
                                    "last_activity": timestamp,
                                    "reply_count": int(thread.get("reply_count", 0))
                                    + 1,
                                    **discord_activity,
                                },
                            )
                    await drain_prompt_queue(agent_id)
                    current_agent = await store.find_one("agents", {"id": agent_id})
                    if current_agent:
                        await sweep_threads(current_agent)
                        # A completed prompt is the only proof the provider is serving
                        # this agent again, and the only thing that ends a refusal with
                        # no stated wait. Written off the row this already read, so a
                        # healthy agent pays nothing for the state it is not in.
                        if str(
                            message.get("status", "")
                        ) == "completed" and current_agent.get("llm_block"):
                            await store.update("agents", agent_id, {"llm_block": None})
                    delivery = await store.find_one(
                        "chat_deliveries",
                        {"id": message.get("delivery_id", "")},
                    )
                    if delivery and delivery["agent_id"] == agent_id:
                        await store.update(
                            "chat_deliveries",
                            delivery["id"],
                            {"status": message.get("status", "completed")},
                        )
                        final_text = str(message.get("final_text", ""))[:100_000]
                        room = await store.find_one(
                            "rooms", {"id": delivery["room_id"]}
                        )
                        if delivery.get("thread_id"):
                            thread_row = await store.find_one(
                                "threads", {"id": delivery["thread_id"]}
                            )
                            if thread_row:
                                await store.update(
                                    "threads",
                                    thread_row["id"],
                                    {
                                        "last_activity": now(),
                                        "reply_count": int(
                                            thread_row.get("reply_count", 0)
                                        )
                                        + 1,
                                    },
                                )
                        # Whatever it was working on is answered now.
                        await react(delivery.get("message_id"), agent_id, working=False)
                        reply_id = ident()
                        # In a room the silence is louder: everybody watching saw it
                        # take the message and then say nothing. The event says why, and
                        # nothing is dispatched from it — a failure is not a hand-off.
                        if room and failure:
                            await store.insert(
                                "messages",
                                {
                                    "id": reply_id,
                                    "room_id": room["id"],
                                    "agent_id": None,
                                    "thread_id": delivery.get("thread_id"),
                                    "author_type": "agent",
                                    "author_id": agent_id,
                                    "trace_id": delivery["trace_id"],
                                    "reply_to": delivery.get("source_agent_id"),
                                    "hop": delivery["hop"],
                                    "created": now(),
                                    **failure,
                                },
                            )
                        if room and final_text and message.get("status") == "completed":
                            await store.insert(
                                "messages",
                                {
                                    "id": reply_id,
                                    "room_id": room["id"],
                                    "agent_id": None,
                                    # A reply lands in the thread it was asked in.
                                    "thread_id": delivery.get("thread_id"),
                                    "author_type": "agent",
                                    "author_id": agent_id,
                                    "text": final_text,
                                    "trace_id": delivery["trace_id"],
                                    "reply_to": delivery.get("source_agent_id"),
                                    "hop": delivery["hop"],
                                    "created": now(),
                                },
                            )
                            agents = await room_agents(room)
                            excluded = set(delivery.get("visited", [])) | {agent_id}
                            targets = mentioned_agents(
                                final_text, agents, exclude=excluded
                            )
                            await dispatch_group_message(
                                room,
                                final_text,
                                delivery["trace_id"],
                                targets,
                                hop=int(delivery["hop"]) + 1,
                                visited=delivery.get("visited", []),
                                source_agent_id=agent_id,
                                # A hand-off continues the conversation it was made in.
                                thread_id=delivery.get("thread_id"),
                                requested_by=delivery.get("requested_by"),
                                message_id=reply_id,
                            )
                if kind == "REACT":
                    # The agent marking what it is doing, in its own words: it names the
                    # delivery it was given, never a message id, so it can only ever
                    # mark what it was actually asked.
                    emoji = valid_emoji(message.get("emoji", ""))
                    marked = await delivery_message_id(
                        str(message.get("delivery_id", ""))
                    )
                    if emoji and marked:
                        await react(
                            marked,
                            agent_id,
                            working=not message.get("remove"),
                            emoji=emoji,
                        )
                if kind in {"STATE_APPLIED", "RESOURCE_APPLIED"}:
                    await store.update(
                        "agents", agent_id, {"applied": message.get("revision", "")}
                    )
                if kind == "TASK_REPORT":
                    # Acknowledged once the thread exists, so the agent keeps the report
                    # until then: a frame that reached a dying socket is sent again.
                    if await record_task_report(agent_id, message):
                        await plane.send(
                            agent_id,
                            "TASK_REPORT_ACK",
                            conversation_id=message.get("conversation_id", ""),
                        )
                if kind == "CONNECTOR_STATUS":
                    await record_connector_status(agent_id, message)
                if kind == "THREAD_COMPACTED":
                    thread_row = await store.find_one(
                        "threads", {"id": message.get("conversation_id", "")}
                    )
                    if thread_row and thread_row["agent_id"] == agent_id:
                        await store.update(
                            "threads",
                            thread_row["id"],
                            {
                                "status": "compacted",
                                "summary": str(message.get("summary", ""))[:20_000],
                                "summary_memory_id": message.get("memory_id", ""),
                            },
                        )
                if kind == "AGENT_INFO_APPLIED":
                    await store.update(
                        "agents",
                        agent_id,
                        {"applied_agent_info_revision": message.get("revision", "")},
                    )
                if kind == "IMPORT_DONE":
                    await store.update(
                        "archives",
                        message.get("import_id", ""),
                        {"status": message.get("status", "error")},
                    )
    except WebSocketDisconnect:
        pass
    finally:
        if agent_id and await plane.unregister(agent_id, ws):
            plane.disconnect(agent_id)
            await store.update(
                "agents", agent_id, {"status": "OFFLINE", "last_seen": now()}
            )
            # Whatever it was holding, it is not holding now: a mark left by a dropped
            # connection would otherwise sit on the message until somebody deleted it.
            for collection in ("chat_deliveries", "prompt_deliveries"):
                for delivery in await store.find_many(
                    collection, {"agent_id": agent_id, "status": "sent"}, limit=100
                ):
                    await react(delivery.get("message_id"), agent_id, working=False)
            active_auth_flows = await store.find_many(
                "llm_auth_flows", {"agent_id": agent_id}, limit=20
            )
            for flow in active_auth_flows:
                if llm_auth_flow_active(flow):
                    await store.update(
                        "llm_auth_flows",
                        flow["id"],
                        {
                            "status": "failed",
                            "error": "agent disconnected during authentication",
                            "updated": now(),
                        },
                    )
