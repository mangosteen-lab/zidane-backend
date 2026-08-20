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
import os
import re
import secrets
import socket
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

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
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field

from app import account_archive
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
        raw = await self.store.redis.get(self.presence_key(agent_id))
        if not connection_id or not raw:
            return False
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
                if not await self.touch(agent_id, sent_at):
                    await ws.close(code=1012, reason="connection superseded")
                    continue
                if sent_at - self.last_pong.get(agent_id, sent_at) > timeout:
                    await ws.close(code=1013, reason="heartbeat timeout")
                    continue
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
    try:
        yield
    finally:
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


class AgentKeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class AgentUpdate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2_000)
    capacity: int = Field(ge=1, le=1_000)


class Prompt(BaseModel):
    text: str = Field(min_length=1, max_length=100_000)
    conversation_id: str | None = None
    profile_id: str | None = None


class AccountScope(BaseModel):
    """Which agents may pull an account resource down into their own storage."""

    visibility: Literal["all", "selected", "none"] = "all"
    agent_ids: list[str] = Field(default_factory=list, max_length=500)


class Mapping(AccountScope):
    name: str
    values: dict[str, str] = Field(default_factory=dict)


class SkillWrite(AccountScope):
    name: str = Field(min_length=1, max_length=120)
    content: str = Field(min_length=1, max_length=1_000_000)


class SecretWrite(AccountScope):
    name: str
    # A null value keeps the ciphertext already stored under that key; an omitted
    # key is still dropped, so a write can rename or re-scope without re-entering
    # credentials the browser is never allowed to read back.
    values: dict[str, str | None] = Field(min_length=1)


class AgentSkillWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    content: str = Field(min_length=1, max_length=1_000_000)


class AgentConfigWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    values: dict[str, str] = Field(default_factory=dict)


class AgentSecretWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    values: dict[str, str | None] = Field(min_length=1)


class AgentImportSelection(BaseModel):
    ids: list[str] = Field(min_length=1, max_length=100)


class LLMProfileWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    provider: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,79}$")
    model: str = Field(min_length=1, max_length=240)
    secret_id: str | None = None
    secret_key: str | None = Field(default=None, max_length=120)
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
    secret_id: str | None = None
    secret_key: str | None = Field(default=None, max_length=120)


class LLMAuthInput(BaseModel):
    prompt_id: str = Field(min_length=1, max_length=120)
    value: str = Field(max_length=20_000)


class KnowledgeSourceWrite(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    kind: Literal["github", "notion", "confluence", "http"]
    url: str = Field(min_length=1, max_length=2_000)
    secret_id: str | None = None
    secret_key: str | None = Field(default=None, max_length=120)
    refresh_minutes: int = Field(default=60, ge=5, le=10_080)
    config: dict[str, Any] = Field(default_factory=dict)


class MemoryWrite(BaseModel):
    text: str = Field(min_length=1, max_length=10_000)
    tags: list[str] = Field(default_factory=list, max_length=20)
    sensitivity: Literal["normal", "private", "restricted"] = "normal"
    ttl_days: int | None = Field(default=None, ge=1, le=3_650)


class RoomCreate(BaseModel):
    name: str = ""


class RoomMessage(BaseModel):
    text: str = Field(min_length=1, max_length=100_000)


class SyncRequest(BaseModel):
    config_map_ids: list[str] = Field(default_factory=list)
    secret_ids: list[str] = Field(default_factory=list)


class ResourceWrite(BaseModel):
    content: str | dict[str, Any] | list[Any] = Field(max_length=1_000_000)


class ImportRequest(BaseModel):
    archive_base64: str = Field(min_length=1, max_length=140_000_000)
    mode: str = "validate"


class AccountExportRequest(BaseModel):
    # Only needed when the export carries secrets, but harmless to always supply.
    passphrase: str = Field(default="", max_length=1_000)
    kinds: list[Literal["skills", "config_maps", "secrets"]] = Field(
        default_factory=lambda: list(account_archive.KINDS), max_length=3
    )


class AccountImportRequest(BaseModel):
    archive_base64: str = Field(min_length=1, max_length=140_000_000)
    passphrase: str = Field(default="", max_length=1_000)
    # `inspect` reports the plan and changes nothing; `apply` commits it. An import
    # only ever adds or overwrites — an account resource missing from the archive is
    # left exactly where it is.
    mode: Literal["inspect", "apply"] = "inspect"
    # Keyed "{kind}:{name}", e.g. "secrets:MODEL_TOKEN". A conflict with no entry here
    # is skipped, so a caller that ignores the plan can never clobber anything.
    resolutions: dict[str, Literal["skip", "overwrite"]] = Field(
        default_factory=dict, max_length=5_000
    )


SAFE_SECRET_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,119}")
MAX_SECRET_BYTES = 1_000_000


def secret_entries(row: dict[str, Any]) -> dict[str, str]:
    """Ciphertext per key. A secret written before key/value maps reads as `value`."""
    entries = row.get("entries")
    if isinstance(entries, dict) and entries:
        return entries
    return {"value": row["ciphertext"]} if row.get("ciphertext") else {}


def secret_payload(row: dict[str, Any]) -> dict[str, Any]:
    entries = secret_entries(row)
    return {
        "secret_id": row["id"],
        "name": row["name"],
        "keys": sorted(entries),
        "entry_count": len(entries),
        "visibility": row.get("visibility", "all"),
        "agent_ids": row.get("agent_ids", []),
        "updated_at": row["updated"],
    }


def merge_entries(
    values: dict[str, str | None], stored: dict[str, str] | None = None
) -> dict[str, str]:
    """Ciphertext per key. A null value reuses the ciphertext already stored."""
    stored = stored or {}
    if not values:
        fail(400, "secret.empty", "a secret needs at least one key")
    if len(values) > 500:
        fail(400, "secret.too_many_keys", "a secret cannot hold more than 500 keys")
    entries = {}
    for key, value in values.items():
        if not SAFE_SECRET_KEY.fullmatch(key):
            fail(400, "secret.invalid_key", f"unsafe secret key: {key}")
        if value is None:
            if key not in stored:
                fail(
                    400,
                    "secret.unknown_key",
                    f"there is no stored value to keep for {key}",
                )
            entries[key] = stored[key]
            continue
        if not value or len(value.encode()) > MAX_SECRET_BYTES:
            fail(
                400,
                "secret.invalid_value",
                f"the value for {key} must contain 1 to {MAX_SECRET_BYTES} bytes",
            )
        entries[key] = store.crypto.encrypt(value.encode()).decode()
    return entries


def decrypt_entries(row: dict[str, Any]) -> dict[str, str]:
    return {
        key: store.crypto.decrypt(ciphertext.encode()).decode()
        for key, ciphertext in secret_entries(row).items()
    }


def secret_credential(row: dict[str, Any], key: str | None, code: str) -> str:
    """Decrypt one entry; a single-key secret does not have to name its key."""
    entries = secret_entries(row)
    if not key:
        if len(entries) != 1:
            fail(
                400,
                f"{code}.secret_key_required",
                f"secret {row['name']} holds several keys; choose the one to use",
            )
        key = next(iter(entries))
    if key not in entries:
        fail(
            409,
            f"{code}.secret_key_missing",
            f"secret {row['name']} has no key named {key}",
        )
    return store.crypto.decrypt(entries[key].encode()).decode()


def account_skill_payload(
    row: dict[str, Any], *, include_content: bool = False
) -> dict[str, Any]:
    payload = {
        "skill_id": row["id"],
        "name": row["name"],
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


def visible_to_agent(row: dict[str, Any], agent_id: str) -> bool:
    """Account resources are visible to every agent unless the owner narrows them."""
    visibility = row.get("visibility", "all")
    if visibility == "all":
        return True
    if visibility == "selected":
        return agent_id in (row.get("agent_ids") or [])
    return False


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
        "created": user["created"],
    }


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


async def agent_payload(row: dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    data["agent_id"] = data.pop("id")
    data["agent_version"] = data.pop("version")
    data["capabilities"] = data.get("capabilities") or {}
    data["online"] = data["agent_id"] in plane.connections or bool(
        await store.redis.exists(plane.presence_key(data["agent_id"]))
    )
    return data


def llm_profile_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "profile_id": row["id"],
        "agent_id": row["agent_id"],
        "name": row["name"],
        "provider": row["provider"],
        "model": row["model"],
        "credential_configured": bool(row.get("secret_id")),
        "credential_key": row.get("secret_key"),
        "base_url": row.get("base_url"),
        "api": row.get("api"),
        "thinking_level": row["thinking_level"],
        "tools": row.get("tools", []),
        "created": row["created"],
        "updated": row["updated"],
    }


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


async def validate_llm_profile(
    body: LLMProfileWrite, user_id: str, agent_id: str
) -> None:
    if body.secret_id:
        secret = await shared_account_row(
            "secrets", body.secret_id, user_id, agent_id, "secret", "secret"
        )
        secret_credential(secret, body.secret_key, "llm")
    elif body.secret_key:
        fail(400, "llm.secret_key_without_secret", "choose a secret before a key")
    if bool(body.base_url) != bool(body.api):
        fail(400, "llm.invalid_endpoint", "base_url and api must be set together")
    if body.base_url:
        parsed = urlparse(body.base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            fail(400, "llm.invalid_endpoint", "base_url must be an HTTP(S) URL")
        if parsed.username or parsed.password:
            fail(400, "llm.invalid_endpoint", "base_url cannot contain credentials")
    if any(not name or len(name) > 80 for name in body.tools):
        fail(400, "llm.invalid_tools", "tool names must contain 1 to 80 characters")


async def llm_command(profile: dict[str, Any], *, set_default: bool) -> dict[str, Any]:
    credential = None
    if profile.get("secret_id"):
        secret = await store.find_one("secrets", {"id": profile["secret_id"]})
        if not secret:
            fail(409, "llm.secret_missing", "profile credential no longer exists")
        if not visible_to_agent(secret, profile["agent_id"]):
            fail(
                403,
                "llm.secret_not_visible",
                "the profile credential is no longer shared with this agent",
            )
        credential = secret_credential(secret, profile.get("secret_key"), "llm")
    return {
        "profile_id": profile["id"],
        "name": profile["name"],
        "provider": profile["provider"],
        "model": profile["model"],
        "credential": credential,
        "base_url": profile.get("base_url"),
        "api": profile.get("api"),
        "thinking_level": profile["thinking_level"],
        "tools": profile.get("tools", []),
        "set_default": set_default,
    }


async def runtime_profile(
    agent: dict[str, Any], requested_profile_id: str | None = None
) -> dict[str, Any]:
    profile_id = requested_profile_id or agent.get("llm_profile_id")
    if not profile_id:
        return {}
    profile = await store.find_one("llm_profiles", {"id": profile_id})
    if (
        not profile
        or profile["user_id"] != agent["user_id"]
        or profile.get("agent_id") != agent["id"]
    ):
        fail(409, "llm.profile_missing", "agent LLM profile no longer exists")
    if requested_profile_id and requested_profile_id != agent.get("llm_profile_id"):
        revision = ident()
        if not await plane.send(
            agent["id"],
            "APPLY_LLM_PROFILE",
            revision=revision,
            **(await llm_command(profile, set_default=False)),
        ):
            fail(409, "agent.offline", "agent is not connected")
    return {
        "profile_id": profile["id"],
        "provider": profile["provider"],
        "model": profile["model"],
        "secret_name": f"llm-profile-{profile['id']}"
        if profile.get("secret_id")
        else None,
        "thinking_level": profile["thinking_level"],
        "tools": profile.get("tools", []),
    }


def knowledge_source_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "source_id": row["id"],
        "name": row["name"],
        "kind": row["kind"],
        "url": row["url"],
        "credential_configured": bool(row.get("secret_id")),
        "credential_key": row.get("secret_key"),
        "refresh_minutes": row["refresh_minutes"],
        "config": row.get("config", {}),
        "agent_id": row.get("agent_id"),
        "status": row.get("status", "pending"),
        "document_count": row.get("document_count", 0),
        "last_sync": row.get("last_sync"),
        "last_error": row.get("last_error"),
        "created": row["created"],
        "updated": row["updated"],
    }


async def validate_knowledge_source(
    body: KnowledgeSourceWrite, user_id: str, agent_id: str
) -> None:
    parsed = urlparse(body.url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        fail(400, "knowledge.invalid_url", "knowledge source must use HTTP(S)")
    if parsed.username or parsed.password:
        fail(
            400,
            "knowledge.invalid_url",
            "knowledge source URL cannot contain credentials",
        )
    if body.kind == "github" and parsed.hostname not in {
        "github.com",
        "www.github.com",
        "api.github.com",
    }:
        fail(400, "knowledge.invalid_github_url", "GitHub sources must use github.com")
    if body.secret_id:
        secret = await shared_account_row(
            "secrets", body.secret_id, user_id, agent_id, "secret", "secret"
        )
        secret_credential(secret, body.secret_key, "knowledge")
    elif body.secret_key:
        fail(400, "knowledge.secret_key_without_secret", "choose a secret before a key")
    if any(
        any(
            word in str(key).lower()
            for word in ("secret", "token", "password", "api_key")
        )
        for key in body.config
    ):
        fail(
            400,
            "knowledge.secret_in_config",
            "use secret_id instead of putting credentials in config",
        )


async def knowledge_command(source: dict[str, Any]) -> dict[str, Any]:
    credential = None
    if source.get("secret_id"):
        secret = await store.find_one("secrets", {"id": source["secret_id"]})
        if not secret:
            fail(409, "knowledge.secret_missing", "source credential no longer exists")
        if not visible_to_agent(secret, source["agent_id"]):
            fail(
                403,
                "knowledge.secret_not_visible",
                "the source credential is no longer shared with this agent",
            )
        credential = secret_credential(secret, source.get("secret_key"), "knowledge")
    return {
        "source_id": source["id"],
        "name": source["name"],
        "kind": source["kind"],
        "url": source["url"],
        "credential": credential,
        "refresh_minutes": source["refresh_minutes"],
        "config": source.get("config", {}),
    }


@app.get("/api/v1/agents")
async def list_agents(p: Principal = Depends(principal)):
    rows = await store.find_many("agents", {"user_id": p.user_id}, sort=[("name", 1)])
    return {"items": await asyncio.gather(*(agent_payload(row) for row in rows))}


@app.get("/api/v1/agents/{agent_id}")
async def get_agent(agent_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    return await agent_payload(row)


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


@app.delete("/api/v1/agents/{agent_id}")
async def delete_agent(agent_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    await store.delete_many("llm_profiles", {"agent_id": agent_id})
    await store.delete_many("llm_auth_flows", {"agent_id": agent_id})
    await store.delete_many("knowledge_sources", {"agent_id": agent_id})
    await store.delete_many("agent_sessions", {"agent_id": agent_id})
    await store.delete("agents", agent_id)
    plane.connections.pop(agent_id, None)
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/prompts", status_code=202)
async def prompt(agent_id: str, body: Prompt, p: Principal = Depends(principal)):
    row = await store.find_one("agents", {"id": agent_id})
    if not row:
        fail(404, "agent.not_found", "agent not found")
    owner(row["user_id"], p)
    delivery_id = ident()
    # Direct chat is one continuing conversation per agent: the agent derives its Pi
    # workspace and session from this id, so a per-prompt id would restart the session
    # on every message. Group chat passes the room id for the same reason.
    conversation_id = body.conversation_id or row.get("chat_conversation_id") or ""
    if not conversation_id:
        conversation_id = ident()
        await store.update(
            "agents", agent_id, {"chat_conversation_id": conversation_id}
        )
    profile = await runtime_profile(row, body.profile_id)
    if not await plane.send(
        agent_id,
        "PROMPT",
        delivery_id=delivery_id,
        conversation_id=conversation_id,
        text=body.text,
        profile=profile,
    ):
        fail(409, "agent.offline", "agent is not connected")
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
            "created": now(),
            "expires_at": retention_expiry(),
        },
    )
    return {
        "accepted": True,
        "delivery_id": delivery_id,
        "conversation_id": conversation_id,
    }


@app.post("/api/v1/agents/{agent_id}/chat/reset")
async def reset_agent_chat(agent_id: str, p: Principal = Depends(principal)):
    """Start a fresh direct-chat conversation, and with it a fresh Pi session."""
    await owned_agent(agent_id, p)
    conversation_id = ident()
    await store.update("agents", agent_id, {"chat_conversation_id": conversation_id})
    return {"conversation_id": conversation_id}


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
    limit: int = 500,
    p: Principal = Depends(principal),
):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    events = []
    for row in await store.find_many(
        "agent_events", {"agent_id": agent_id}, sort=[("created", 1)]
    ):
        event = row["event"]
        if delivery_id and event.get("delivery_id") != delivery_id:
            continue
        events.append({"created": row["created"], **event})
    return {"items": events[-max(1, min(limit, 2_000)) :]}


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
    **fields: Any,
) -> dict[str, Any]:
    agent = await owned_agent(agent_id, p)
    capability = (agent.get("capabilities") or {}).get("agent_storage")
    if (
        not isinstance(capability, dict)
        or safe_nonnegative_int(capability.get("version")) < 2
    ):
        fail(
            409,
            "agent.storage_not_supported",
            "update and reconnect the agent before managing its local skills, config, or secrets",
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


@app.delete("/api/v1/agents/{agent_id}/skills/{skill_id}")
async def delete_agent_skill(
    agent_id: str, skill_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(agent_id, p, "skill.delete", skill_id=skill_id)
    if not result.get("deleted"):
        fail(404, "agent.skill_not_found", "skill not found")
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/skills/import")
async def import_agent_skills(
    agent_id: str,
    body: AgentImportSelection,
    p: Principal = Depends(principal),
):
    items = []
    for skill_id in dict.fromkeys(body.ids):
        row = await shared_account_row(
            "skills", skill_id, p.user_id, agent_id, "skill", "skill"
        )
        items.append(
            {
                "source_id": row["id"],
                "name": row["name"],
                "content": row["content"],
            }
        )
    if len(json.dumps(items).encode()) > 1_500_000:
        fail(413, "agent.import_too_large", "selected skills are too large")
    return await agent_storage_request(agent_id, p, "skill.import", items=items)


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


@app.post("/api/v1/agents/{agent_id}/config-maps/import")
async def import_agent_config_maps(
    agent_id: str,
    body: AgentImportSelection,
    p: Principal = Depends(principal),
):
    items = []
    for map_id in dict.fromkeys(body.ids):
        row = await shared_account_row(
            "config_maps", map_id, p.user_id, agent_id, "config_map", "config map"
        )
        items.append(
            {"source_id": row["id"], "name": row["name"], "values": row["values"]}
        )
    if len(json.dumps(items).encode()) > 1_500_000:
        fail(413, "agent.import_too_large", "selected configuration maps are too large")
    return await agent_storage_request(agent_id, p, "config.import", items=items)


@app.get("/api/v1/agents/{agent_id}/secrets")
async def list_agent_secrets(agent_id: str, p: Principal = Depends(principal)):
    return await agent_storage_request(agent_id, p, "secret.list")


@app.post("/api/v1/agents/{agent_id}/secrets", status_code=201)
async def create_agent_secret(
    agent_id: str, body: AgentSecretWrite, p: Principal = Depends(principal)
):
    return agent_storage_item(
        await agent_storage_request(agent_id, p, "secret.create", **body.model_dump())
    )


@app.put("/api/v1/agents/{agent_id}/secrets/{secret_id}")
async def update_agent_secret(
    agent_id: str,
    secret_id: str,
    body: AgentSecretWrite,
    p: Principal = Depends(principal),
):
    return agent_storage_item(
        await agent_storage_request(
            agent_id,
            p,
            "secret.update",
            secret_id=secret_id,
            **body.model_dump(),
        )
    )


@app.delete("/api/v1/agents/{agent_id}/secrets/{secret_id}")
async def delete_agent_secret(
    agent_id: str, secret_id: str, p: Principal = Depends(principal)
):
    result = await agent_storage_request(
        agent_id, p, "secret.delete", secret_id=secret_id
    )
    if not result.get("deleted"):
        fail(404, "agent.secret_not_found", "agent secret not found")
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/secrets/import")
async def import_agent_secrets(
    agent_id: str,
    body: AgentImportSelection,
    p: Principal = Depends(principal),
):
    items = []
    try:
        for secret_id in dict.fromkeys(body.ids):
            row = await shared_account_row(
                "secrets", secret_id, p.user_id, agent_id, "secret", "secret"
            )
            items.append(
                {
                    "source_id": row["id"],
                    "name": row["name"],
                    "values": decrypt_entries(row),
                }
            )
        if len(json.dumps(items).encode()) > 1_500_000:
            fail(413, "agent.import_too_large", "selected secrets are too large")
        return await agent_storage_request(agent_id, p, "secret.import", items=items)
    finally:
        for item in items:
            item["values"] = {}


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


@app.get("/api/v1/agents/{agent_id}/llm-profiles")
async def list_llm_profiles(agent_id: str, p: Principal = Depends(principal)):
    await owned_agent(agent_id, p)
    rows = await store.find_many(
        "llm_profiles", {"agent_id": agent_id}, sort=[("name", 1)]
    )
    return {"items": [llm_profile_payload(row) for row in rows]}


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
    credential = None
    if body.auth_method == "api_key":
        if not body.secret_id:
            fail(
                400,
                "llm.secret_required",
                "select a Zidane secret containing the API key",
            )
        secret = await shared_account_row(
            "secrets", body.secret_id, p.user_id, agent_id, "secret", "secret"
        )
        credential = secret_credential(secret, body.secret_key, "llm")
    elif body.secret_id:
        fail(400, "llm.secret_not_allowed", "OAuth login does not use a Zidane secret")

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
        credential=credential,
    )
    credential = None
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
    await owned_agent(agent_id, p)
    await validate_llm_profile(body, p.user_id, agent_id)
    profile_id = ident()
    timestamp = now()
    profile = {
        "id": profile_id,
        "user_id": p.user_id,
        "agent_id": agent_id,
        **body.model_dump(),
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("llm_profiles", profile)
    return llm_profile_payload(profile)


@app.put("/api/v1/agents/{agent_id}/llm-profiles/{profile_id}")
async def update_llm_profile(
    agent_id: str,
    profile_id: str,
    body: LLMProfileWrite,
    p: Principal = Depends(principal),
):
    await owned_agent(agent_id, p)
    profile = await store.find_one(
        "llm_profiles", {"id": profile_id, "agent_id": agent_id}
    )
    if not profile:
        fail(404, "llm.profile_not_found", "LLM profile not found")
    await validate_llm_profile(body, p.user_id, agent_id)
    fields = {**body.model_dump(), "updated": now()}
    await store.update("llm_profiles", profile_id, fields)
    return llm_profile_payload({**profile, **fields})


@app.delete("/api/v1/agents/{agent_id}/llm-profiles/{profile_id}")
async def delete_llm_profile(
    agent_id: str, profile_id: str, p: Principal = Depends(principal)
):
    agent = await owned_agent(agent_id, p)
    profile = await store.find_one(
        "llm_profiles", {"id": profile_id, "agent_id": agent_id}
    )
    if not profile:
        fail(404, "llm.profile_not_found", "LLM profile not found")
    if agent.get("llm_profile_id") == profile_id:
        fail(409, "llm.profile_in_use", "LLM profile is assigned to an agent")
    await store.delete("llm_profiles", profile_id)
    return {"deleted": True}


@app.put("/api/v1/agents/{agent_id}/llm-profile/{profile_id}", status_code=202)
async def assign_llm_profile(
    agent_id: str, profile_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    profile = await store.find_one(
        "llm_profiles", {"id": profile_id, "agent_id": agent_id}
    )
    if not profile:
        fail(404, "llm.profile_not_found", "LLM profile not found")
    revision = ident()
    await store.update(
        "agents",
        agent_id,
        {"llm_profile_id": profile_id, "desired": revision},
    )
    sent = await plane.send(
        agent_id,
        "APPLY_LLM_PROFILE",
        revision=revision,
        **(await llm_command(profile, set_default=True)),
    )
    return {"revision": revision, "status": "pending" if sent else "queued"}


@app.get("/api/v1/agents/{agent_id}/knowledge-sources")
async def list_knowledge_sources(agent_id: str, p: Principal = Depends(principal)):
    await owned_agent(agent_id, p)
    rows = await store.find_many(
        "knowledge_sources", {"agent_id": agent_id}, sort=[("name", 1)]
    )
    return {"items": [knowledge_source_payload(row) for row in rows]}


@app.post("/api/v1/agents/{agent_id}/knowledge-sources", status_code=201)
async def create_knowledge_source(
    agent_id: str,
    body: KnowledgeSourceWrite,
    p: Principal = Depends(principal),
):
    await owned_agent(agent_id, p)
    await validate_knowledge_source(body, p.user_id, agent_id)
    timestamp = now()
    source = {
        "id": ident(),
        "user_id": p.user_id,
        **body.model_dump(),
        "agent_id": agent_id,
        "status": "pending",
        "document_count": 0,
        "last_sync": None,
        "last_error": None,
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("knowledge_sources", source)
    return knowledge_source_payload(source)


@app.put("/api/v1/agents/{agent_id}/knowledge-sources/{source_id}")
async def update_knowledge_source(
    agent_id: str,
    source_id: str,
    body: KnowledgeSourceWrite,
    p: Principal = Depends(principal),
):
    await owned_agent(agent_id, p)
    source = await store.find_one(
        "knowledge_sources", {"id": source_id, "agent_id": agent_id}
    )
    if not source:
        fail(404, "knowledge.source_not_found", "knowledge source not found")
    await validate_knowledge_source(body, p.user_id, agent_id)
    fields = {**body.model_dump(), "updated": now(), "status": "stale"}
    await store.update("knowledge_sources", source_id, fields)
    return knowledge_source_payload({**source, **fields})


@app.delete("/api/v1/agents/{agent_id}/knowledge-sources/{source_id}")
async def delete_knowledge_source(
    agent_id: str, source_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    source = await store.find_one(
        "knowledge_sources", {"id": source_id, "agent_id": agent_id}
    )
    if not source:
        fail(404, "knowledge.source_not_found", "knowledge source not found")
    await plane.send(agent_id, "REMOVE_KNOWLEDGE_SOURCE", source_id=source_id)
    await store.delete("knowledge_sources", source_id)
    return {"deleted": True}


@app.post(
    "/api/v1/agents/{agent_id}/knowledge-sources/{source_id}/sync",
    status_code=202,
)
async def sync_knowledge_source(
    agent_id: str, source_id: str, p: Principal = Depends(principal)
):
    await owned_agent(agent_id, p)
    source = await store.find_one(
        "knowledge_sources", {"id": source_id, "agent_id": agent_id}
    )
    if not source:
        fail(404, "knowledge.source_not_found", "knowledge source not found")
    await store.update(
        "knowledge_sources",
        source_id,
        {"status": "pending", "updated": now()},
    )
    sent = await plane.send(
        agent_id, "APPLY_KNOWLEDGE_SOURCE", **(await knowledge_command(source))
    )
    return {"source_id": source_id, "status": "syncing" if sent else "queued"}


@app.get("/api/v1/skills")
async def list_account_skills(p: Principal = Depends(principal)):
    rows = await store.find_many("skills", {"user_id": p.user_id}, sort=[("name", 1)])
    return {"items": [account_skill_payload(row) for row in rows]}


@app.get("/api/v1/skills/{skill_id}")
async def get_account_skill(skill_id: str, p: Principal = Depends(principal)):
    row = await store.find_one("skills", {"id": skill_id})
    if not row:
        fail(404, "skill.not_found", "skill not found")
    owner(row["user_id"], p)
    return account_skill_payload(row, include_content=True)


@app.post("/api/v1/skills", status_code=201)
async def create_account_skill(body: SkillWrite, p: Principal = Depends(principal)):
    await validate_account_scope(body, p.user_id)
    await unique_account_name("skills", body.name, p.user_id, "skill", "skill")
    timestamp = now()
    row = {
        "id": ident(),
        "user_id": p.user_id,
        "name": body.name,
        "content": body.content,
        **account_scope_fields(body),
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
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "skills", body.name, p.user_id, "skill", "skill", exclude_id=skill_id
    )
    fields = {
        "name": body.name,
        "content": body.content,
        **account_scope_fields(body),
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
            {
                "config_map_id": r["id"],
                "name": r["name"],
                "values": r["values"],
                "visibility": r.get("visibility", "all"),
                "agent_ids": r.get("agent_ids", []),
                "updated_at": r["updated"],
            }
            for r in await store.find_many("config_maps", {"user_id": p.user_id})
        ]
    }


@app.put("/api/v1/config-maps/{map_id}")
async def put_map(map_id: str, body: Mapping, p: Principal = Depends(principal)):
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "config_maps", body.name, p.user_id, "config_map", "config map", map_id
    )
    scope = account_scope_fields(body)
    row = await store.find_one("config_maps", {"id": map_id})
    if row:
        owner(row["user_id"], p)
        await store.update(
            "config_maps",
            map_id,
            {"name": body.name, "values": body.values, **scope, "updated": now()},
        )
    else:
        await store.insert(
            "config_maps",
            {
                "id": map_id,
                "user_id": p.user_id,
                "name": body.name,
                "values": body.values,
                **scope,
                "created": now(),
                "updated": now(),
            },
        )
    return {
        "config_map_id": map_id,
        "name": body.name,
        "values": body.values,
        **scope,
    }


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


@app.get("/api/v1/secrets")
async def list_secrets(p: Principal = Depends(principal)):
    return {
        "items": [
            secret_payload(r)
            for r in await store.find_many("secrets", {"user_id": p.user_id})
        ]
    }


@app.post("/api/v1/secrets", status_code=201)
async def create_secret(body: SecretWrite, p: Principal = Depends(principal)):
    await validate_account_scope(body, p.user_id)
    await unique_account_name("secrets", body.name, p.user_id, "secret", "secret")
    timestamp = now()
    row = {
        "id": ident(),
        "user_id": p.user_id,
        "name": body.name,
        "entries": merge_entries(body.values),
        **account_scope_fields(body),
        "created": timestamp,
        "updated": timestamp,
    }
    await store.insert("secrets", row)
    return secret_payload(row)


@app.put("/api/v1/secrets/{secret_id}")
async def update_secret(
    secret_id: str, body: SecretWrite, p: Principal = Depends(principal)
):
    secret = await store.find_one("secrets", {"id": secret_id})
    if not secret:
        fail(404, "secret.not_found", "secret not found")
    owner(secret["user_id"], p)
    await validate_account_scope(body, p.user_id)
    await unique_account_name(
        "secrets", body.name, p.user_id, "secret", "secret", exclude_id=secret_id
    )
    # A write replaces every key it names and drops the ones it omits, but a null
    # value carries the stored entry forward. Either way the pre-map single value
    # is folded into `entries` and cleared.
    fields = {
        "name": body.name,
        "entries": merge_entries(body.values, secret_entries(secret)),
        "ciphertext": None,
        **account_scope_fields(body),
        "updated": now(),
    }
    await store.update("secrets", secret_id, fields)
    return secret_payload({**secret, **fields, "id": secret_id})


@app.delete("/api/v1/secrets/{secret_id}")
async def delete_secret(secret_id: str, p: Principal = Depends(principal)):
    secret = await store.find_one("secrets", {"id": secret_id})
    if not secret:
        fail(404, "secret.not_found", "secret not found")
    owner(secret["user_id"], p)
    if await store.find_one(
        "llm_profiles", {"secret_id": secret_id}
    ) or await store.find_one("knowledge_sources", {"secret_id": secret_id}):
        fail(
            409, "secret.in_use", "secret is referenced by an LLM or knowledge profile"
        )
    await store.delete("secrets", secret_id)
    return {"deleted": True}


@app.post("/api/v1/agents/{agent_id}/sync", status_code=202)
async def sync_agent(
    agent_id: str, body: SyncRequest, p: Principal = Depends(principal)
):
    agent = await store.find_one("agents", {"id": agent_id})
    if not agent:
        fail(404, "agent.not_found", "agent not found")
    owner(agent["user_id"], p)
    values, secrets_payload = {}, {}
    for map_id in body.config_map_ids:
        row = await shared_account_row(
            "config_maps", map_id, p.user_id, agent_id, "config_map", "config map"
        )
        values.update(row["values"])
    for secret_id in body.secret_ids:
        row = await shared_account_row(
            "secrets", secret_id, p.user_id, agent_id, "secret", "secret"
        )
        secrets_payload[row["name"]] = decrypt_entries(row)
    revision = ident()
    if not await plane.send(
        agent_id,
        "APPLY_STATE",
        revision=revision,
        config=values,
        secrets=secrets_payload,
    ):
        fail(409, "agent.offline", "agent is not connected")
    await store.update("agents", agent_id, {"desired": revision})
    return {"revision": revision, "status": "pending"}


@app.post("/api/v1/agents/{agent_id}/account-sync")
async def resync_account_resources(agent_id: str, p: Principal = Depends(principal)):
    """Refresh this agent's imported copies against the account resources it can see.

    Copies whose source is no longer shared with the agent are removed from it, so
    revoking visibility actually takes the value off the agent's disk. Resources the
    agent has never imported are left alone; importing stays an explicit choice.
    """
    await owned_agent(agent_id, p)
    skills, configs, secrets_payload = [], [], []
    try:
        for row in await store.find_many("skills", {"user_id": p.user_id}):
            if visible_to_agent(row, agent_id):
                skills.append(
                    {
                        "source_id": row["id"],
                        "name": row["name"],
                        "content": row["content"],
                    }
                )
        for row in await store.find_many("config_maps", {"user_id": p.user_id}):
            if visible_to_agent(row, agent_id):
                configs.append(
                    {
                        "source_id": row["id"],
                        "name": row["name"],
                        "values": row["values"],
                    }
                )
        for row in await store.find_many("secrets", {"user_id": p.user_id}):
            if visible_to_agent(row, agent_id):
                secrets_payload.append(
                    {
                        "source_id": row["id"],
                        "name": row["name"],
                        "values": decrypt_entries(row),
                    }
                )
        payload = {"k": skills, "c": configs, "s": secrets_payload}
        if len(json.dumps(payload).encode()) > 1_500_000:
            fail(
                413,
                "agent.import_too_large",
                "the account resources shared with this agent are too large to sync",
            )
        return await agent_storage_request(
            agent_id,
            p,
            "account.refresh",
            skills=skills,
            configs=configs,
            secrets=secrets_payload,
        )
    finally:
        for item in secrets_payload:
            item["values"] = {}


@app.get("/api/v1/rooms")
async def list_rooms(p: Principal = Depends(principal)):
    await store.default_room(p.user_id, ident(), now())
    return {
        "items": [
            {
                "room_id": r["id"],
                "name": r["name"],
                "is_default": r["is_default"],
                "created": r["created"],
            }
            for r in await store.find_many("rooms", {"user_id": p.user_id})
        ]
    }


@app.post("/api/v1/rooms", status_code=201)
async def create_room(body: RoomCreate, p: Principal = Depends(principal)):
    room_id = ident()
    await store.insert(
        "rooms",
        {
            "id": room_id,
            "user_id": p.user_id,
            "name": body.name or "Room",
            "is_default": False,
            "created": now(),
        },
    )
    return {"room_id": room_id, "name": body.name or "Room"}


@app.get("/api/v1/rooms/{room_id}/messages")
async def room_messages(room_id: str, p: Principal = Depends(principal)):
    room = await store.find_one("rooms", {"id": room_id})
    if not room:
        fail(404, "room.not_found", "room not found")
    owner(room["user_id"], p)
    return {
        "items": [
            {
                "message_id": r["id"],
                "author_type": r["author_type"],
                "author_id": r["author_id"],
                "text": r["text"],
                "trace_id": r["trace_id"],
                "created": r["created"],
            }
            for r in await store.find_many(
                "messages", {"room_id": room_id}, sort=[("created", 1)]
            )
        ]
    }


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


async def dispatch_group_message(
    room: dict[str, Any],
    text: str,
    trace_id: str,
    targets: list[dict[str, Any]],
    *,
    hop: int,
    visited: list[str],
    source_agent_id: str | None,
) -> list[str]:
    if hop > 4:
        return []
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
                "user_id": room["user_id"],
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
            conversation_id=room["id"],
            text=text,
            mentions=[target["name"] for target in targets],
            trace_id=trace_id,
            group_chat={
                "room_id": room["id"],
                "hop": hop,
                "source_agent_id": source_agent_id,
                "instruction": "Reply normally. Mention @agent-name or @all only when another agent should continue the discussion.",
            },
            profile=await runtime_profile(agent),
        )
        await store.update(
            "chat_deliveries",
            delivery_id,
            {"status": "sent" if delivered else "offline"},
        )
        if delivered:
            sent.append(agent["id"])
    return sent


@app.post("/api/v1/rooms/{room_id}/messages", status_code=202)
async def post_room_message(
    room_id: str, body: RoomMessage, p: Principal = Depends(principal)
):
    room = await store.find_one("rooms", {"id": room_id})
    if not room:
        fail(404, "room.not_found", "room not found")
    owner(room["user_id"], p)
    trace = ident()
    await store.insert(
        "messages",
        {
            "id": ident(),
            "room_id": room_id,
            "author_type": "user",
            "author_id": p.user_id,
            "text": body.text,
            "trace_id": trace,
            "created": now(),
        },
    )
    agents = await store.find_many("agents", {"user_id": p.user_id})
    targets = mentioned_agents(body.text, agents)
    sent = await dispatch_group_message(
        room,
        body.text,
        trace,
        targets,
        hop=0,
        visited=[],
        source_agent_id=None,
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


ARCHIVE_COLLECTIONS = {
    "skills": "skills",
    "config_maps": "config_maps",
    "secrets": "secrets",
}


def archive_failure(error: account_archive.ArchiveError):
    fail(error.status, error.code, error.message)


def archive_detail(kind: str, record: dict[str, Any]) -> str:
    if kind == "skills":
        return f"{len(record['content'])} bytes"
    return f"{len(record['values' if kind == 'config_maps' else 'entries'])} keys"


def imported_scope(record: dict[str, Any], agents: dict[str, str]) -> dict[str, Any]:
    """Visibility travels by agent name; an unknown name is dropped, never widened.

    A `selected` list that resolves to nothing becomes `none` rather than `all`, so a
    restore into an account without the original agents cannot over-share a resource.
    """
    if record["visibility"] != "selected":
        return {"visibility": record["visibility"], "agent_ids": []}
    agent_ids = list(
        dict.fromkeys(agents[name] for name in record["agent_names"] if name in agents)
    )
    if not agent_ids:
        return {"visibility": "none", "agent_ids": []}
    return {"visibility": "selected", "agent_ids": agent_ids}


async def apply_imported_resource(
    kind: str,
    record: dict[str, Any],
    existing: dict[str, Any] | None,
    resolution: str,
    agents: dict[str, str],
    user_id: str,
) -> str:
    if existing and resolution != "overwrite":
        return "skipped"
    fields: dict[str, Any] = {
        "name": record["name"],
        **imported_scope(record, agents),
        "updated": now(),
    }
    if kind == "skills":
        if len(record["content"]) > 1_000_000:
            fail(
                400,
                "archive.invalid_resource",
                f"skill {record['name']} exceeds 1 MiB",
            )
        fields["content"] = record["content"]
    elif kind == "config_maps":
        fields["values"] = record["values"]
    else:
        # Re-encrypted under this deployment's master key, and the pre-map single
        # value is cleared the same way an ordinary write clears it.
        fields["entries"] = merge_entries(record["entries"])
        fields["ciphertext"] = None
    collection = ARCHIVE_COLLECTIONS[kind]
    if existing:
        await store.update(collection, existing["id"], fields)
        return "updated"
    await store.insert(
        collection, {"id": ident(), "user_id": user_id, "created": now(), **fields}
    )
    return "created"


@app.post("/api/v1/account-export")
async def export_account(body: AccountExportRequest, p: Principal = Depends(principal)):
    """Package the account's shareable resources as a downloadable .tar.gz."""
    agents = {
        row["id"]: row["name"]
        for row in await store.find_many("agents", {"user_id": p.user_id})
    }
    resources: dict[str, list[dict[str, Any]]] = {}
    for kind in dict.fromkeys(body.kinds):
        exported = []
        for row in await store.find_many(
            ARCHIVE_COLLECTIONS[kind], {"user_id": p.user_id}
        ):
            record = {
                "name": row["name"],
                "visibility": row.get("visibility", "all"),
                "agent_names": [
                    agents[agent_id]
                    for agent_id in row.get("agent_ids") or []
                    if agent_id in agents
                ],
            }
            if kind == "skills":
                record["content"] = row["content"]
            elif kind == "config_maps":
                record["values"] = row.get("values") or {}
            else:
                record["entries"] = decrypt_entries(row)
                if not record["entries"]:
                    continue
            exported.append(record)
        resources[kind] = exported
    try:
        raw = account_archive.build(resources, body.passphrase)
    except account_archive.ArchiveError as error:
        archive_failure(error)
    filename = f"zidane-account-{time.strftime('%Y%m%d-%H%M%S')}.tar.gz"
    return Response(
        raw,
        media_type="application/gzip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Zidane-Checksum": hashlib.sha256(raw).hexdigest(),
        },
    )


@app.post("/api/v1/account-imports")
async def import_account(body: AccountImportRequest, p: Principal = Depends(principal)):
    """Inspect or apply an account archive. A merge never deletes."""
    try:
        raw = base64.b64decode(body.archive_base64, validate=True)
    except ValueError:
        fail(400, "import.invalid_archive", "archive must be base64")
    try:
        archive = account_archive.read(raw, body.passphrase)
    except account_archive.ArchiveError as error:
        archive_failure(error)

    agents = {
        row["name"]: row["id"]
        for row in await store.find_many("agents", {"user_id": p.user_id})
    }
    applying = body.mode == "apply"
    items: list[dict[str, Any]] = []
    counts: dict[str, dict[str, int]] = {}
    for kind in account_archive.KINDS:
        tally = counts.setdefault(
            kind,
            {"created": 0, "updated": 0, "skipped": 0}
            if applying
            else {"new": 0, "conflict": 0},
        )
        for record in archive["resources"].get(kind) or []:
            existing = await store.find_one(
                ARCHIVE_COLLECTIONS[kind],
                {"user_id": p.user_id, "name": record["name"]},
            )
            resolution = (
                body.resolutions.get(f"{kind}:{record['name']}", "skip")
                if existing
                else "overwrite"
            )
            item = {
                "kind": kind,
                "name": record["name"],
                "status": "conflict" if existing else "new",
                "detail": archive_detail(kind, record),
                "resolution": resolution,
                "unknown_agents": [
                    name for name in record["agent_names"] if name not in agents
                ],
            }
            if applying:
                item["outcome"] = await apply_imported_resource(
                    kind, record, existing, resolution, agents, p.user_id
                )
                tally[item["outcome"]] += 1
            else:
                tally[item["status"]] += 1
            items.append(item)
    return {
        "mode": body.mode,
        "format_version": archive["format_version"],
        "exported_at": archive["exported_at"],
        "secrets_encrypted": archive["secrets_encrypted"],
        "counts": counts,
        "items": items,
    }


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
                profile_id = current.get("llm_profile_id") if current else None
                if profile_id:
                    profile = await store.find_one(
                        "llm_profiles", {"id": profile_id, "agent_id": agent_id}
                    )
                    if profile:
                        revision = current.get("desired") or ident()
                        await plane.send(
                            agent_id,
                            "APPLY_LLM_PROFILE",
                            revision=revision,
                            **(await llm_command(profile, set_default=True)),
                        )
                for source in await store.find_many(
                    "knowledge_sources", {"agent_id": agent_id}
                ):
                    await plane.send(
                        agent_id,
                        "APPLY_KNOWLEDGE_SOURCE",
                        **(await knowledge_command(source)),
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
                        "load_average",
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
                continue
            if kind in {
                "PROMPT_EVENT",
                "PROMPT_DONE",
                "BUSY",
                "EXPORT_READY",
                "IMPORT_DONE",
                "STATE_APPLIED",
                "STATE_REJECTED",
                "RESOURCE_APPLIED",
                "RESOURCE_REJECTED",
                "LLM_PROFILE_APPLIED",
                "LLM_PROFILE_REJECTED",
                "AGENT_INFO_APPLIED",
                "AGENT_INFO_REJECTED",
                "KNOWLEDGE_SYNCED",
                "KNOWLEDGE_SYNC_FAILED",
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
                if kind == "PROMPT_DONE":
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
                        if room and final_text and message.get("status") == "completed":
                            await store.insert(
                                "messages",
                                {
                                    "id": ident(),
                                    "room_id": room["id"],
                                    "author_type": "agent",
                                    "author_id": agent_id,
                                    "text": final_text,
                                    "trace_id": delivery["trace_id"],
                                    "reply_to": delivery.get("source_agent_id"),
                                    "hop": delivery["hop"],
                                    "created": now(),
                                },
                            )
                            agents = await store.find_many(
                                "agents", {"user_id": room["user_id"]}
                            )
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
                            )
                if kind in {
                    "STATE_APPLIED",
                    "RESOURCE_APPLIED",
                    "LLM_PROFILE_APPLIED",
                }:
                    fields = {"applied": message.get("revision", "")}
                    if kind == "LLM_PROFILE_APPLIED":
                        fields["applied_llm_profile_id"] = message.get("profile_id", "")
                    await store.update("agents", agent_id, fields)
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
                if kind in {"KNOWLEDGE_SYNCED", "KNOWLEDGE_SYNC_FAILED"}:
                    source = await store.find_one(
                        "knowledge_sources", {"id": message.get("source_id", "")}
                    )
                    if source and source.get("agent_id") == agent_id:
                        await store.update(
                            "knowledge_sources",
                            source["id"],
                            {
                                "status": "ready"
                                if kind == "KNOWLEDGE_SYNCED"
                                else "error",
                                "document_count": int(message.get("document_count", 0)),
                                "last_sync": now(),
                                "last_error": message.get("error")
                                if kind == "KNOWLEDGE_SYNC_FAILED"
                                else None,
                            },
                        )
    except WebSocketDisconnect:
        pass
    finally:
        if agent_id and await plane.unregister(agent_id, ws):
            plane.disconnect(agent_id)
            await store.update(
                "agents", agent_id, {"status": "OFFLINE", "last_seen": now()}
            )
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
