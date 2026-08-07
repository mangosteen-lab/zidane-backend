"""The whole stack against real MongoDB and Redis.

This is the run the design's scaling claims rest on: a container built through the real
`connect()` path, so the engine schedules through the **Redis** registry (Lua slot claim,
label index) and persists through **Mongo**, not the in-memory fallbacks.
"""
from __future__ import annotations

import asyncio

import pytest

from app.core.cluster import ClusterRegistry
from app.core.executions import COMPLETED, FAILED
from app.core.registry import AgentSession

pytestmark = pytest.mark.integration


class FakeGateway:
    def __init__(self) -> None:
        self.dispatched: list[dict] = []
        self.concurrent = 0
        self.max_concurrent = 0
        self.delay = 0.0
        self.behaviour: dict[str, list[dict]] = {}

    def script_for(self, step: str, results: list[dict]) -> None:
        self.behaviour[step] = list(results)

    async def send_execute(self, agent_id: str, payload: dict):
        self.dispatched.append({"agent_id": agent_id, **payload})
        future = asyncio.get_running_loop().create_future()
        asyncio.create_task(self._respond(payload, future))
        return future

    async def _respond(self, payload: dict, future) -> None:
        self.concurrent += 1
        self.max_concurrent = max(self.max_concurrent, self.concurrent)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            step = payload["env"].get("ZIDANE_STEP_NAME", "")
            queue = self.behaviour.get(step)
            result = queue.pop(0) if queue else {"status": "COMPLETED", "exit_code": 0}
        finally:
            self.concurrent -= 1
        if not future.done():
            future.set_result({"command_id": payload["command_id"], **result})

    async def send_kill(self, *args, **kwargs) -> None:
        return None


def workflow_of(box, data: dict):
    return box.workflows._decode(  # noqa: SLF001
        {**data, "workflow_id": "w1", "org_id": "o1", "hub_id": "local"})


async def register(box, agent_id: str, capacity: int = 4,
                   labels: dict | None = None) -> AgentSession:
    live = AgentSession(agent_id=agent_id, org_id="o1", ws=object(), name=agent_id,
                        capacity=capacity, labels=labels or {"os": "linux"})
    box.registry.register(live)
    await box.registry.publish_session(live)
    return live


async def test_the_container_really_uses_redis_and_mongo(live_box):
    assert isinstance(live_box.registry, ClusterRegistry)
    assert live_box.bus is not None
    assert live_box.leases.enabled
    assert live_box.infrastructure.mongo_db is not None


async def test_a_workflow_runs_end_to_end_on_the_real_stack(live_box):
    gateway = FakeGateway()
    live_box.engine._gateway = gateway  # noqa: SLF001
    await register(live_box, "a1")

    gateway.script_for("build", [
        {"status": "COMPLETED", "exit_code": 0, "outputs": {"ARTIFACT": "a.tar"}}])

    definition = workflow_of(live_box, {
        "name": "real-stack",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "build", "uses": "inline", "script_content": "x", "target": "pool",
             "output_mapping": {"ARTIFACT": "ARTIFACT"}},
            {"name": "test", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["build"], "input_mapping": {"A": "{{ARTIFACT}}"}},
        ]})
    await live_box.workflows.save(definition)

    execution = await live_box.engine.launch(definition, {}, owner="u1")
    final = await live_box.engine.wait(execution.execution_id, timeout=30)

    assert final.status == COMPLETED, final.error
    assert final.state["ARTIFACT"] == "a.tar"

    # Persisted in Mongo, not just in memory.
    stored = await live_box.infrastructure.mongo_db.executions.find_one(
        {"execution_id": execution.execution_id})
    assert stored is not None and stored["status"] == COMPLETED
    tasks = await live_box.infrastructure.mongo_db.tasks.count_documents(
        {"execution_id": execution.execution_id})
    assert tasks == 2

    # And the slot was taken and released through Redis.
    assert int(await live_box.infrastructure.redis_client.hget(
        "agent:a1", "in_flight")) == 0


async def test_capacity_is_enforced_by_the_real_lua_claim(live_box):
    """The concurrency bound is Redis's, not a Python counter's."""
    gateway = FakeGateway()
    gateway.delay = 0.25
    live_box.engine._gateway = gateway  # noqa: SLF001
    await register(live_box, "solo", capacity=2)

    definition = workflow_of(live_box, {
        "name": "fan",
        "inputs": [{"key": "ITEMS", "default": "a,b,c,d,e,f"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}, "count": 10}],
        "steps": [{"name": "work", "uses": "inline", "script_content": "x",
                   "target": "pool", "for_each": "{{ITEMS}}",
                   "input_mapping": {"I": "{{ITEM}}"}}]})
    await live_box.workflows.save(definition)

    execution = await live_box.engine.launch(definition, {}, owner="u1")
    final = await live_box.engine.wait(execution.execution_id, timeout=60)

    assert final.status == COMPLETED
    assert len(gateway.dispatched) == 6
    assert gateway.max_concurrent <= 2


async def test_leases_are_taken_and_released_around_a_task(live_box):
    gateway = FakeGateway()
    gateway.delay = 0.4
    live_box.engine._gateway = gateway  # noqa: SLF001
    await register(live_box, "a1")

    definition = workflow_of(live_box, {
        "name": "leased",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "slow", "uses": "inline", "script_content": "x",
                   "target": "pool"}]})
    await live_box.workflows.save(definition)

    execution = await live_box.engine.launch(definition, {}, owner="u1")
    await asyncio.sleep(0.2)
    live_leases = await live_box.infrastructure.redis_client.keys("lease:*")
    assert live_leases, "a running task must hold a lease"

    await live_box.engine.wait(execution.execution_id, timeout=30)
    assert await live_box.infrastructure.redis_client.keys("lease:*") == []


async def test_execution_retry_persists_across_the_real_store(live_box):
    gateway = FakeGateway()
    live_box.engine._gateway = gateway  # noqa: SLF001
    await register(live_box, "a1")
    gateway.script_for("publish", [
        {"status": "FAILED", "exit_code": 1, "error": "registry down"}])

    definition = workflow_of(live_box, {
        "name": "retryable",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "build", "uses": "inline", "script_content": "x", "target": "pool"},
            {"name": "publish", "uses": "inline", "script_content": "x",
             "target": "pool", "depends_on": ["build"]},
        ]})
    await live_box.workflows.save(definition)

    execution = await live_box.engine.launch(definition, {}, owner="u1")
    assert (await live_box.engine.wait(execution.execution_id, timeout=30)).status == FAILED

    await live_box.engine.retry(execution.execution_id)
    final = await live_box.engine.wait(execution.execution_id, timeout=30)

    assert final.status == COMPLETED
    assert final.attempt == 2
    # Only `publish` ran again; the build's result was kept.
    assert [d["env"]["ZIDANE_STEP_NAME"] for d in gateway.dispatched] == \
        ["build", "publish", "publish"]


async def test_audit_records_land_in_mongo(live_box):
    org = await live_box.orgs.create("acme")
    await live_box.audit.record(org_id=org.org_id, action="workflow.run",
                                actor_id="u1", actor_label="a@example.com",
                                payload={"password": "hunter2"})

    stored = await live_box.infrastructure.mongo_db.audit_log.find_one(
        {"org_id": org.org_id})
    assert stored is not None
    assert stored["action"] == "workflow.run"
    # Redaction happens before the write, so the secret is never at rest.
    assert "hunter2" not in str(stored)


async def test_hub_round_trip_on_the_real_stack(live_box, tmp_path):
    """Import → export → re-import must converge when records live in Mongo."""
    hub_dir = tmp_path / "hub"
    (hub_dir / "scripts/shell").mkdir(parents=True)
    (hub_dir / "scripts/shell/build.sh").write_text("#!/bin/bash\necho build\n")
    (hub_dir / "workflows").mkdir()
    (hub_dir / "workflows/nightly.yaml").write_text(
        "name: nightly\nsteps:\n  - {name: build, uses: 'script:build.sh'}\n")

    org = await live_box.orgs.create("acme")
    hub = await live_box.hubs.create(org.org_id, "mstr", provider="folder",
                                     folder_path=str(hub_dir))

    first = await live_box.hub_sync.import_hub(hub)
    assert first.ok, first.errors
    assert first.counts()["created"] == 2

    export = await live_box.hub_sync.export_hub(hub, "round trip")
    assert export.ok, export.errors

    again = await live_box.hub_sync.import_hub(hub)
    assert again.ok and set(again.counts()) == {"unchanged"}


async def test_a_replica_can_place_work_on_an_agent_it_does_not_hold(live_box, real_redis):
    """The actual D2 claim: scheduling authority is cluster-wide, not per-replica.

    Regression — placement used to run against the *local* session map, so a replica
    could only schedule onto agents whose socket it happened to own. Slot claims and
    dispatch already crossed replicas; selection did not, which made the whole thing
    single-replica in practice.
    """
    # An agent registered by a peer replica: present in Redis, absent from ours.
    peer = ClusterRegistry(real_redis, "replica-peer")
    remote = AgentSession(agent_id="remote-1", org_id="o1", ws=object(),
                          name="remote-1", capacity=4, labels={"os": "linux"})
    peer.register(remote)
    await peer.publish_session(remote)

    assert live_box.registry.get("remote-1") is None, "must not be a local session"

    chosen = await live_box.registry.pick_agent({"os": "linux"}, "o1")
    assert chosen is not None, "a peer's agent must be schedulable"
    assert chosen.agent_id == "remote-1"
    assert chosen.name == "remote-1"


async def test_local_agents_are_preferred_over_remote_ones(live_box, real_redis):
    """Same rank, no socket hop: routing through a peer costs a round trip."""
    peer = ClusterRegistry(real_redis, "replica-peer")
    remote = AgentSession(agent_id="remote-1", org_id="o1", ws=object(),
                          name="remote-1", capacity=4, labels={"os": "linux"})
    peer.register(remote)
    await peer.publish_session(remote)
    await register(live_box, "local-1", capacity=4)

    chosen = await live_box.registry.pick_agent({"os": "linux"}, "o1")
    assert chosen.agent_id == "local-1"


async def test_the_engine_runs_a_task_on_a_peer_replicas_agent(live_box, real_redis):
    """End to end across replicas: select remotely, claim in Redis, dispatch over the
    bus, and resolve the future back on the scheduling replica.

    This is the whole D2 claim in one test. Every piece was covered individually while the
    seam between them — placement — was still local-only.
    """
    from app.core.cluster import ClusterBus, ClusterGateway

    # Replica B owns the socket.
    class PeerGateway:
        def __init__(self) -> None:
            self.dispatched: list[str] = []

        async def send_execute(self, agent_id, payload):
            self.dispatched.append(payload["command_id"])
            future = asyncio.get_running_loop().create_future()
            future.set_result({"command_id": payload["command_id"],
                               "status": "COMPLETED", "exit_code": 0,
                               "outputs": {"RAN_ON": agent_id}})
            return future

        async def send_kill(self, *args, **kwargs):
            return None

        async def push(self, *args, **kwargs):
            return True

    peer_local = PeerGateway()
    peer_registry = ClusterRegistry(real_redis, "replica-peer")
    peer_bus = ClusterBus(real_redis, "replica-peer", peer_local)
    await peer_bus.start()

    remote = AgentSession(agent_id="peer-agent", org_id="o1", ws=object(),
                          name="peer-agent", capacity=4, labels={"os": "linux"})
    peer_registry.register(remote)
    await peer_registry.publish_session(remote)

    # Our replica holds no socket for it, and routes through its own bus.
    assert live_box.registry.get("peer-agent") is None
    live_box.engine._gateway = ClusterGateway(  # noqa: SLF001
        live_box.local_gateway, live_box.registry, live_box.bus)

    definition = workflow_of(live_box, {
        "name": "cross-replica",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "work", "uses": "inline", "script_content": "x",
                   "target": "pool", "output_mapping": {"RAN_ON": "RAN_ON"}}]})
    await live_box.workflows.save(definition)

    try:
        execution = await live_box.engine.launch(definition, {}, owner="u1")
        final = await live_box.engine.wait(execution.execution_id, timeout=30)

        assert final.status == COMPLETED, final.error
        assert final.state["RAN_ON"] == "peer-agent"
        assert peer_local.dispatched, "the peer replica never received the command"

        task = (await live_box.tasks.list_for_execution(execution.execution_id))[0]
        assert task.agent_id == "peer-agent"
        # The slot was claimed and released in Redis, by a replica holding no socket.
        assert int(await real_redis.hget("agent:peer-agent", "in_flight")) == 0
    finally:
        await peer_bus.stop()


async def test_retention_sweeps_real_mongo_and_disk(live_box):
    """The sweep against real storage: a Mongo `delete_many` and real files removed."""
    import time

    from app.core.audit import AuditLog
    from app.core.executions import TaskRecord

    day = 86400
    org = await live_box.orgs.create("acme")
    org.settings["log_retention_days"] = 30
    org.settings["audit_retention_days"] = 90
    await live_box.orgs.save(org)

    execution = await live_box.executions.create(
        org.org_id, "u1", "w1", "old", status=COMPLETED,
        finished_at=time.time() - 60 * day)
    await live_box.tasks.save(TaskRecord(
        task_id="t-old", org_id=org.org_id, execution_id=execution.execution_id,
        step_name="build", task_index=0, status=COMPLETED,
        finished_at=time.time() - 60 * day,
        log_ref={"store": "disk", "key": "x", "bytes": 20}))
    await live_box.log_store.append(execution.execution_id, 0, "ancient output\n")
    log_path = live_box.log_store.path_for(execution.execution_id, 0)
    assert log_path.exists()

    audit = AuditLog(live_box.audit_records)
    stale = await audit.record(org_id=org.org_id, action="workflow.run")
    stale.at = time.time() - 200 * day
    await live_box.audit_records.save(stale)
    fresh = await audit.record(org_id=org.org_id, action="workflow.create")

    result = await live_box.sweeper.sweep(force=True)

    assert result.logs_deleted == 1
    assert result.audit_deleted == 1
    assert not log_path.exists(), "the file must actually be gone from disk"

    # Mongo really lost the row, and kept the recent one.
    remaining = await live_box.infrastructure.mongo_db.audit_log.count_documents(
        {"org_id": org.org_id})
    assert remaining == 1
    assert (await live_box.audit_records.get(fresh.audit_id)) is not None

    # History survives its logs.
    stored = await live_box.infrastructure.mongo_db.executions.find_one(
        {"execution_id": execution.execution_id})
    assert stored is not None
    task = await live_box.tasks.get("t-old")
    assert task.log_ref["store"] == "expired"
