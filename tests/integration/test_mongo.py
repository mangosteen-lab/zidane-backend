"""Repository behaviour against a real MongoDB.

The unit suite runs the in-memory path. This checks the assumptions that path only
approximates: the `$in`/`$gte` operators, unique indexes, and that every record survives
a full encode → store → decode round trip with its types intact.
"""
from __future__ import annotations

import time

import pytest

from app.core.accounts import UserRepository, UserTokenRepository
from app.core.agents import AgentRepository
from app.core.audit import AuditLog, AuditRepository
from app.core.config_maps import ConfigEntry, ConfigMapRepository
from app.core.executions import (
    COMPLETED,
    FAILED,
    RUNNING,
    Attempt,
    ExecutionRepository,
    TaskRecord,
    TaskRepository,
)
from app.core.scripts import ScriptRepository
from app.core.workflows import WorkflowRepository

pytestmark = pytest.mark.integration


async def test_indexes_are_created_and_enforced(live_box):
    """The unique index on (org_id, email) is only real in Mongo."""
    from pymongo.errors import DuplicateKeyError

    org = await live_box.orgs.create("acme")
    await live_box.users.create(org.org_id, "a@example.com", "password-1234")

    # The repository guards this too, but the index is the actual backstop against a race.
    with pytest.raises(DuplicateKeyError):
        await live_box.infrastructure.mongo_db.users.insert_one(
            {"user_id": "x", "org_id": org.org_id, "email": "a@example.com"})


async def test_agent_round_trips_with_types_intact(mongo_db):
    repo = AgentRepository(mongo_db)
    created = await repo.create(
        "org-1", "owner-1", name="build-01", labels={"os": "linux", "zone": "a"},
        capacity=8, container=True, machine_version=2026080601)

    loaded = await repo.get(created.agent_id)
    assert loaded is not None
    assert loaded.labels == {"os": "linux", "zone": "a"}
    assert loaded.capacity == 8 and isinstance(loaded.capacity, int)
    assert loaded.container is True
    assert loaded.machine_version == 2026080601


async def test_in_operator_matches_mongo_semantics(mongo_db):
    repo = ExecutionRepository(mongo_db)
    for status in (RUNNING, COMPLETED, FAILED):
        await repo.create("org-1", "u1", "w1", f"wf-{status}", status=status)

    active = await repo.find({"org_id": "org-1", "status": {"$in": [RUNNING, COMPLETED]}})
    assert sorted(e.status for e in active) == [COMPLETED, RUNNING]


async def test_gte_operator_matches_mongo_semantics(mongo_db):
    from app.core.schedules import ScheduleRepository, TriggerSpec

    repo = ScheduleRepository(mongo_db)
    now = time.time()
    await repo.create("org-1", "local", "due", "wf",
                      trigger=TriggerSpec(kind="interval", seconds=60),
                      next_fire_at=now - 10)
    await repo.create("org-1", "local", "later", "wf",
                      trigger=TriggerSpec(kind="interval", seconds=60),
                      next_fire_at=now + 3600)

    due = await repo.due(now)
    assert [s.name for s in due] == ["due"]


async def test_nested_task_attempts_survive_the_round_trip(mongo_db):
    repo = TaskRepository(mongo_db)
    task = TaskRecord(
        task_id="t1", org_id="org-1", execution_id="e1", step_name="build",
        task_index=0, status=FAILED,
        attempts=[Attempt(attempt=1, command_id="c1", agent_id="a1",
                          status=FAILED, exit_code=2, error="boom"),
                  Attempt(attempt=2, command_id="c2", agent_id="a1",
                          status=COMPLETED, exit_code=0)],
        rendered={"script_type": 3, "env_keys": ["BRANCH", "TOKEN"]},
        outputs={"ARTIFACT": "a.tar"})
    await repo.save(task)

    loaded = await repo.get("t1")
    assert loaded is not None
    assert len(loaded.attempts) == 2
    assert loaded.attempts[0].exit_code == 2
    assert loaded.attempts[1].status == COMPLETED
    assert loaded.rendered["env_keys"] == ["BRANCH", "TOKEN"]
    assert loaded.outputs == {"ARTIFACT": "a.tar"}


async def test_config_map_secret_survives_and_stays_hidden(mongo_db):
    repo = ConfigMapRepository(mongo_db)
    record = await repo.create("org-1", "local", "creds", [
        ConfigEntry(key="URL", value="https://example.com"),
        ConfigEntry(key="TOKEN", value="super-secret", sensitive=True)])

    loaded = await repo.get(record.config_map_id)
    assert loaded.values()["TOKEN"] == "super-secret"      # readable internally
    public = loaded.public_dict()
    assert "super-secret" not in str(public)               # never over the wire
    assert next(e for e in public["entries"] if e["key"] == "TOKEN")["has_value"]


async def test_workflow_graph_survives_the_round_trip(mongo_db):
    repo = WorkflowRepository(mongo_db)
    created = await repo.create_from_dict("org-1", "local", {
        "name": "nightly",
        "inputs": [{"key": "BRANCH", "default": "main", "required": True}],
        "targets": [{"name": "builder", "selector": {"os": "linux"},
                     "sticky": True, "count": 1}],
        "steps": [
            {"name": "build", "uses": "script:build.sh", "target": "builder",
             "output_mapping": {"ARTIFACT": "ARTIFACT"},
             "retry": {"max_attempts": 3, "backoff_seconds": 10, "on": ["FAILED"]}},
            {"name": "test", "uses": "inline", "script_content": "echo t",
             "target": "builder", "depends_on": ["build"],
             "input_mapping": {"A": "{{ARTIFACT}}"}},
        ],
        "notification": {"enabled": True, "on_events": ["FAILED"],
                         "email_enabled": True},
        "concurrency": {"group": "nightly", "policy": "cancel_previous"}})

    loaded = await repo.get(created.workflow_id)
    assert loaded is not None
    assert loaded.targets[0].sticky is True
    assert loaded.steps[0].retry.max_attempts == 3
    assert loaded.steps[1].depends_on == ["build"]
    assert loaded.notification is not None and loaded.notification.email_enabled
    assert loaded.concurrency.policy == "cancel_previous"


async def test_script_unique_name_per_hub_is_enforced(mongo_db):
    from pymongo.errors import DuplicateKeyError

    from app.core.infrastructure import Infrastructure

    infrastructure = Infrastructure()
    infrastructure.mongo_db = mongo_db
    await infrastructure.ensure_indexes()

    repo = ScriptRepository(mongo_db)
    await repo.create("org-1", "hub-1", "build.sh", "echo a")
    with pytest.raises(DuplicateKeyError):
        await mongo_db.scripts.insert_one(
            {"script_id": "x", "org_id": "org-1", "hub_id": "hub-1", "name": "build.sh"})


async def test_token_lookup_by_hash(mongo_db):
    repo = UserTokenRepository(mongo_db)
    record, plaintext = await repo.create("org-1", "u1", "fleet")

    assert (await repo.verify(plaintext)).token_id == record.token_id
    assert await repo.verify("zdn_wrong") is None

    await repo.revoke(record.token_id)
    assert await repo.verify(plaintext) is None


async def test_password_verification_round_trips(mongo_db):
    repo = UserRepository(mongo_db)
    await repo.create("org-1", "user@example.com", "correct-horse-battery")

    assert await repo.authenticate("user@example.com", "correct-horse-battery")
    assert await repo.authenticate("user@example.com", "wrong") is None


async def test_audit_records_persist_and_query(mongo_db):
    repo = AuditRepository(mongo_db)
    log = AuditLog(repo)
    for action in ("workflow.create", "workflow.run", "agent.drain"):
        await log.record(org_id="org-1", action=action, actor_id="u1",
                         actor_label="a@example.com", target_id="t1")

    everything = await repo.list_for_org("org-1")
    assert len(everything) == 3
    # Newest first.
    assert everything[0].at >= everything[-1].at

    filtered = await repo.list_for_org("org-1", action="workflow.run")
    assert [r.action for r in filtered] == ["workflow.run"]

    by_target = await repo.list_for_org("org-1", target_id="t1")
    assert len(by_target) == 3


async def test_count_and_delete(mongo_db):
    repo = ScriptRepository(mongo_db)
    created = await repo.create("org-1", "hub-1", "a.sh", "echo")
    await repo.create("org-1", "hub-1", "b.sh", "echo")

    assert await repo.count({"org_id": "org-1"}) == 2
    assert await repo.delete(created.script_id) is True
    assert await repo.count({"org_id": "org-1"}) == 1
    assert await repo.delete("nonexistent") is False
