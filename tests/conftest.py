from __future__ import annotations

import os
import shutil
import tempfile
import uuid

import pytest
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


@pytest.fixture(scope="session", autouse=True)
def isolated_persistence():
    yield
    MongoClient(os.environ["ZIDANE_MONGO_URI"]).drop_database(TEST_DATABASE)
    Redis.from_url(os.environ["ZIDANE_REDIS_URL"], decode_responses=True).flushdb()
    shutil.rmtree(TEST_DATA_DIR, ignore_errors=True)
