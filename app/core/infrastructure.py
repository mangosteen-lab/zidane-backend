"""MongoDB / Redis connection management.

Both are optional. `connect()` records a failure in `status()` and leaves the client
`None`, so the repositories fall back to their in-memory paths and the process still
starts. That behaviour is deliberate: a Zidane backend that refuses to boot without Mongo
is harder to develop against and gives a worse outage than one that boots degraded and
says so on /readyz.

The one exception is `require_mongo` (`ZIDANE_REQUIRE_MONGO`, set by `make run`): with a
URI configured *and* that flag on, an unreachable Mongo raises instead. Degrading is the
right default for a demo; for a server someone is about to create accounts in, it means
losing them at the next restart with nothing but a warning in the log to say why.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

logger = logging.getLogger("zidane.infrastructure")


@dataclass
class ServiceStatus:
    configured: bool = False
    connected: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"configured": self.configured, "connected": self.connected, "error": self.error}


class Infrastructure:
    def __init__(
        self,
        mongo_uri: str | None = None,
        mongo_db_name: str | None = None,
        redis_url: str | None = None,
        mongo_username: str | None = None,
        mongo_password: str | None = None,
        mongo_auth_source: str | None = None,
        redis_username: str | None = None,
        redis_password: str | None = None,
        require_mongo: bool = False,
    ):
        # When set, an unreachable Mongo is fatal instead of a fallback to memory. The
        # fallback is deliberate for tests and demos, but for a server started with a URI
        # it means state silently evaporating on the next restart.
        self.require_mongo = require_mongo
        self.mongo_uri = build_mongo_uri(
            mongo_uri or None,
            username=mongo_username or None,
            password=mongo_password or None,
            auth_source=mongo_auth_source or None,
        )
        self.mongo_db_name = mongo_db_name
        self.redis_url = build_redis_url(
            redis_url or None,
            username=redis_username or None,
            password=redis_password or None,
        )

        self.mongo_client: Any | None = None
        self.mongo_db: Any | None = None
        self.redis_client: Any | None = None

        self.mongo_status = ServiceStatus(configured=bool(self.mongo_uri and mongo_db_name))
        self.redis_status = ServiceStatus(configured=bool(self.redis_url))

    async def connect(self) -> None:
        if self.mongo_status.configured:
            try:
                from motor.motor_asyncio import AsyncIOMotorClient

                self.mongo_client = AsyncIOMotorClient(
                    self.mongo_uri, serverSelectionTimeoutMS=2000)
                await self.mongo_client.admin.command("ping")
                self.mongo_db = self.mongo_client[self.mongo_db_name]
                self.mongo_status.connected = True
                logger.info("Connected to MongoDB database %s", self.mongo_db_name)
            except Exception as exc:  # noqa: BLE001 - degradation is the point
                self.mongo_status.error = str(exc)
                self.mongo_db = None
                if self.require_mongo:
                    raise RuntimeError(
                        f"MongoDB at {self.mongo_db_name!r} is unreachable ({exc}). "
                        "ZIDANE_REQUIRE_MONGO is set, so refusing to start with in-memory "
                        "storage that would lose every account on restart. Start it with "
                        "`make infra-up`, or unset ZIDANE_REQUIRE_MONGO.") from exc
                logger.warning("MongoDB unavailable (%s); running with in-memory storage", exc)

        if self.redis_status.configured:
            try:
                import redis.asyncio as redis

                self.redis_client = redis.from_url(
                    self.redis_url, socket_connect_timeout=2, socket_timeout=2,
                    decode_responses=True)
                await self.redis_client.ping()
                self.redis_status.connected = True
                logger.info("Connected to Redis")
            except Exception as exc:  # noqa: BLE001
                self.redis_status.error = str(exc)
                self.redis_client = None
                logger.warning("Redis unavailable (%s); running single-replica", exc)

    async def close(self) -> None:
        if self.redis_client is not None:
            await self.redis_client.aclose()
        if self.mongo_client is not None:
            self.mongo_client.close()

    async def ensure_indexes(self) -> None:
        """Create the indexes from docs/design/01-data-model.md §6. Idempotent."""
        db = self.mongo_db
        if db is None:
            return
        # Global, not per-org: sign-in resolves an address with no org in hand, so two
        # accounts sharing one email would make at least one of them unreachable. The
        # API refuses a duplicate, but only this index closes the race between two
        # simultaneous sign-ups.
        await db.users.create_index([("email", 1)], unique=True, name="email_unique")
        # Superseded by the line above; dropped so the weaker constraint cannot be the
        # one an older deployment is relying on.
        try:
            await db.users.drop_index("org_id_1_email_1")
        except Exception:  # noqa: BLE001 - absent on a fresh install, which is fine
            pass
        await db.user_tokens.create_index([("token_hash", 1)], unique=True)
        await db.agents.create_index([("agent_id", 1)], unique=True)
        await db.agents.create_index([("org_id", 1), ("status", 1)])
        await db.scripts.create_index([("hub_id", 1), ("name", 1)], unique=True)
        await db.workflows.create_index([("hub_id", 1), ("name", 1)], unique=True)
        await db.executions.create_index([("org_id", 1), ("status", 1), ("created_at", -1)])
        await db.executions.create_index([("workflow_id", 1), ("created_at", -1)])
        await db.tasks.create_index([("execution_id", 1), ("task_index", 1)], unique=True)
        await db.tasks.create_index([("agent_id", 1), ("status", 1)])
        await db.audit_log.create_index([("org_id", 1), ("at", -1)])
        await db.audit_log.create_index([("org_id", 1), ("action", 1), ("at", -1)])
        await db.audit_log.create_index([("target_id", 1), ("at", -1)])

    def status(self) -> dict[str, Any]:
        return {"mongo": self.mongo_status.to_dict(), "redis": self.redis_status.to_dict()}

    @property
    def ready(self) -> bool:
        """Ready means every *configured* service actually connected."""
        for st in (self.mongo_status, self.redis_status):
            if st.configured and not st.connected:
                return False
        return True


def build_mongo_uri(uri: str | None, username: str | None = None,
                    password: str | None = None, auth_source: str | None = None) -> str | None:
    if not uri:
        return None
    result = _with_credentials(uri, username=username, password=password)
    if auth_source and "authSource=" not in result:
        sep = "&" if "?" in result else "?"
        result = f"{result}{sep}authSource={quote(auth_source, safe='')}"
    return result


def build_redis_url(url: str | None, username: str | None = None,
                    password: str | None = None) -> str | None:
    if not url:
        return None
    return _with_credentials(url, username=username, password=password)


def _with_credentials(uri: str, username: str | None = None, password: str | None = None) -> str:
    if not username and not password:
        return uri
    parts = urlsplit(uri)
    host = parts.netloc.rsplit("@", 1)[-1]
    if username:
        creds = quote(username, safe="")
        if password:
            creds = f"{creds}:{quote(password, safe='')}"
    elif password:
        creds = f":{quote(password, safe='')}"
    else:
        creds = ""
    return urlunsplit((parts.scheme, f"{creds}@{host}", parts.path, parts.query, parts.fragment))
