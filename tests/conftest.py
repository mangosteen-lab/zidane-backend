from __future__ import annotations

import os
import shutil
import tempfile
import uuid

import pytest
from fastapi.testclient import TestClient
from pymongo import MongoClient
from redis import Redis

TEST_DATABASE = f"zidane_test_{uuid.uuid4().hex}"
TEST_DATA_DIR = tempfile.mkdtemp(prefix="zidane-server-test-")

os.environ["ZIDANE_MONGO_URI"] = os.getenv(
    "ZIDANE_TEST_MONGO_URI", "mongodb://127.0.0.1:17017"
)
os.environ["ZIDANE_MONGO_DB"] = TEST_DATABASE
os.environ["ZIDANE_REDIS_URL"] = os.getenv(
    "ZIDANE_TEST_REDIS_URL", "redis://127.0.0.1:17079/15"
)
os.environ["ZIDANE_DATA_DIR"] = TEST_DATA_DIR
# Keep the heartbeat out of the way: these tests assert on exact frame order, and a
# PING can otherwise land between any two frames.
os.environ.setdefault("ZIDANE_HEARTBEAT_INTERVAL_SECONDS", "3600")
# One live thread per slot, so the retention sweep is reachable without creating ten.
os.environ.setdefault("ZIDANE_THREADS_PER_SLOT", "1")
# Every test signs its people up from the same address; the suite outgrew twenty a minute.
os.environ.setdefault("ZIDANE_AUTH_RATE_LIMIT_PER_MINUTE", "1000")


@pytest.fixture(scope="session", autouse=True)
def isolated_persistence():
    yield
    MongoClient(os.environ["ZIDANE_MONGO_URI"]).drop_database(TEST_DATABASE)
    Redis.from_url(os.environ["ZIDANE_REDIS_URL"], decode_responses=True).flushdb()
    shutil.rmtree(TEST_DATA_DIR, ignore_errors=True)


@pytest.fixture(scope="session")
def client():
    """One TestClient for the whole session.

    The app's AsyncMongoClient binds to the event loop of the first client that starts
    it, so a second TestClient in the same process cannot reuse it.
    """
    from app.main import app

    with TestClient(app) as running:
        yield running
