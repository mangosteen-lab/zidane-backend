"""Integration fixtures — these tests need real MongoDB and Redis.

Bring them up with `make infra-up` (docker compose, host ports 17017 / 17079). Without
them the whole directory is skipped rather than failed: a developer running `make test`
should not need Docker.

Everything here talks to the *real* servers on purpose. The unit suite covers the logic;
this covers the assumptions — Mongo query operators the in-memory matcher only approximates,
and Redis semantics (Lua atomicity, pub/sub delivery, TTL) that fakeredis models but does
not guarantee.
"""
from __future__ import annotations

import os
import uuid

import pytest

MONGO_URI = os.environ.get("ZIDANE_TEST_MONGO_URI", "mongodb://127.0.0.1:17017")
REDIS_URL = os.environ.get("ZIDANE_TEST_REDIS_URL", "redis://127.0.0.1:17079/0")


async def _mongo_available() -> tuple[bool, str]:
    """Returns (ok, why-not).

    A missing driver and an unreachable server are different problems with different
    fixes, and reporting the first as the second sent one debugging session down the
    wrong path already.
    """
    try:
        from motor.motor_asyncio import AsyncIOMotorClient
    except ImportError:
        return False, "the `motor` driver is not installed (pip install motor)"
    try:
        client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500)
        await client.admin.command("ping")
        client.close()
        return True, ""
    except Exception as exc:  # noqa: BLE001
        return False, f"not reachable at {MONGO_URI} ({type(exc).__name__})"


async def _redis_available() -> tuple[bool, str]:
    try:
        import redis.asyncio as redis
    except ImportError:
        return False, "the `redis` driver is not installed (pip install redis)"
    try:
        client = redis.from_url(REDIS_URL, socket_connect_timeout=1.5,
                                decode_responses=True)
        await client.ping()
        await client.aclose()
        return True, ""
    except Exception as exc:  # noqa: BLE001
        return False, f"not reachable at {REDIS_URL} ({type(exc).__name__})"


@pytest.fixture(scope="session")
async def require_mongo():
    ok, why = await _mongo_available()
    if not ok:
        pytest.skip(f"MongoDB unavailable: {why} — run `make infra-up`")
    return MONGO_URI


@pytest.fixture(scope="session")
async def require_redis():
    ok, why = await _redis_available()
    if not ok:
        pytest.skip(f"Redis unavailable: {why} — run `make infra-up`")
    return REDIS_URL


@pytest.fixture
async def mongo_db(require_mongo):
    """A throwaway database per test, dropped afterwards."""
    from motor.motor_asyncio import AsyncIOMotorClient

    client = AsyncIOMotorClient(require_mongo)
    name = f"zidane_test_{uuid.uuid4().hex[:10]}"
    try:
        yield client[name]
    finally:
        await client.drop_database(name)
        client.close()


@pytest.fixture
async def real_redis(require_redis):
    """A flushed logical database per test."""
    import redis.asyncio as redis

    client = redis.from_url(require_redis, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest.fixture
async def live_box(require_mongo, require_redis, tmp_path):
    """A container wired to the real services, through the real connect path.

    Deliberately *not* built by injecting clients and flipping the status flags: that
    skips `Infrastructure.connect()`, which is itself one of the things worth testing —
    and an earlier version of this fixture did exactly that and silently ran the whole
    suite against the in-memory fallback.
    """
    from app.core.infrastructure import Infrastructure
    from app.core.logstore import DiskLogStore
    from app.dependencies import Container, set_container

    database = f"zidane_test_{uuid.uuid4().hex[:10]}"
    infrastructure = Infrastructure(
        mongo_uri=require_mongo, mongo_db_name=database, redis_url=require_redis)

    container = Container(infrastructure=infrastructure,
                          log_store=DiskLogStore(tmp_path / "logs"),
                          start_scheduler=False)
    await container.start()
    assert infrastructure.mongo_status.connected, "the fixture must not silently degrade"
    assert infrastructure.redis_status.connected, "the fixture must not silently degrade"
    set_container(container)
    try:
        yield container
    finally:
        if infrastructure.mongo_client is not None:
            await infrastructure.mongo_client.drop_database(database)
        if infrastructure.redis_client is not None:
            await infrastructure.redis_client.flushdb()
        await container.stop()
        set_container(None)
