"""Cluster registry, cross-replica dispatch and the reconciler.

The registry tests run the **real Lua** against fakeredis, so the atomic slot claim is
genuinely exercised rather than approximated.
"""
from __future__ import annotations

import asyncio

import pytest

from app.core.cluster import ClusterBus, ClusterGateway, ClusterRegistry
from app.core.executions import COMPLETED, FAILED, LOST, RUNNING, TaskRecord
from app.core.reconciler import LeaseManager, Reconciler
from app.core.registry import AgentSession, SlotResult


@pytest.fixture
async def redis():
    import fakeredis.aioredis as fake

    client = fake.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


def session(agent_id: str, capacity: int = 2, labels: dict | None = None,
            **kwargs) -> AgentSession:
    return AgentSession(agent_id=agent_id, org_id="o1", ws=object(), name=agent_id,
                        capacity=capacity, labels=labels or {"os": "linux"}, **kwargs)


@pytest.fixture
async def cluster(redis):
    registry = ClusterRegistry(redis, replica_id="replica-a")
    return {"registry": registry, "redis": redis}


# ------------------------------------------------------------- shared registry

async def test_a_session_is_published_for_peers_to_see(cluster):
    registry = cluster["registry"]
    live = session("a1", capacity=4, labels={"os": "linux", "zone": "a"})
    registry.register(live)
    await registry.publish_session(live)

    stored = await cluster["redis"].hgetall("agent:a1")
    assert stored["replica"] == "replica-a"
    assert stored["capacity"] == "4"
    assert await cluster["redis"].sismember("agents:o1:label:os=linux", "a1")


async def test_lua_slot_claim_respects_capacity(cluster):
    registry = cluster["registry"]
    live = session("a1", capacity=2)
    registry.register(live)
    await registry.publish_session(live)

    assert await registry.claim_slot("a1", "c1") is SlotResult.OK
    assert await registry.claim_slot("a1", "c2") is SlotResult.OK
    assert await registry.claim_slot("a1", "c3") is SlotResult.FULL

    await registry.release_slot("a1", "c1")
    assert await registry.claim_slot("a1", "c3") is SlotResult.OK


async def test_concurrent_claims_across_replicas_never_oversubscribe(redis):
    """The reason the claim is a Lua script: two replicas racing must not both win."""
    a = ClusterRegistry(redis, replica_id="replica-a")
    b = ClusterRegistry(redis, replica_id="replica-b")
    live = session("shared", capacity=3)
    a.register(live)
    await a.publish_session(live)

    results = await asyncio.gather(*[
        (a if index % 2 == 0 else b).claim_slot("shared", f"c{index}")
        for index in range(12)])
    assert sum(1 for r in results if r is SlotResult.OK) == 3
    assert int(await redis.hget("agent:shared", "in_flight")) == 3


async def test_claiming_an_unknown_or_drained_agent_fails(cluster):
    registry = cluster["registry"]
    assert await registry.claim_slot("ghost", "c1") is SlotResult.UNKNOWN_AGENT

    live = session("a1")
    registry.register(live)
    await registry.publish_session(live)
    await registry.set_drain("a1", True)
    assert await registry.claim_slot("a1", "c1") is SlotResult.DRAINED


async def test_release_is_idempotent(cluster):
    registry = cluster["registry"]
    live = session("a1", capacity=2)
    registry.register(live)
    await registry.publish_session(live)
    await registry.claim_slot("a1", "c1")

    await registry.release_slot("a1", "c1")
    await registry.release_slot("a1", "c1")
    assert int(await cluster["redis"].hget("agent:a1", "in_flight")) == 0


async def test_cluster_candidates_intersect_label_sets(cluster):
    registry = cluster["registry"]
    for name, labels in (("linux-a", {"os": "linux", "zone": "a"}),
                         ("linux-b", {"os": "linux", "zone": "b"}),
                         ("windows", {"os": "windows", "zone": "a"})):
        live = session(name, capacity=4, labels=labels)
        registry.register(live)
        await registry.publish_session(live)

    matches = await registry.cluster_candidates({"os": "linux"}, "o1")
    assert sorted(m["agent_id"] for m in matches) == ["linux-a", "linux-b"]

    narrowed = await registry.cluster_candidates({"os": "linux", "zone": "b"}, "o1")
    assert [m["agent_id"] for m in narrowed] == ["linux-b"]


async def test_candidates_are_ranked_by_free_slots_then_pressure(cluster):
    registry = cluster["registry"]
    busy = session("busy", capacity=4)
    idle = session("idle", capacity=4, cpu_percent=5.0)
    hot = session("hot", capacity=4, cpu_percent=95.0)
    for live in (busy, idle, hot):
        registry.register(live)
        await registry.publish_session(live)
    await registry.claim_slot("busy", "c1")
    await registry.claim_slot("busy", "c2")

    ranked = await registry.cluster_candidates({"os": "linux"}, "o1")
    assert ranked[0]["agent_id"] == "idle"     # same free slots as hot, but calmer
    assert ranked[-1]["agent_id"] == "busy"    # fewest free slots


async def test_a_full_agent_is_not_a_candidate(cluster):
    registry = cluster["registry"]
    live = session("a1", capacity=1)
    registry.register(live)
    await registry.publish_session(live)
    await registry.claim_slot("a1", "c1")
    assert await registry.cluster_candidates({"os": "linux"}, "o1") == []


async def test_a_drain_on_one_replica_is_honoured_by_every_other(redis):
    """Regression: the drain flag used to live only in the process that received the API
    call, so peer replicas kept scheduling onto an agent taken out of rotation."""
    a = ClusterRegistry(redis, replica_id="replica-a")
    b = ClusterRegistry(redis, replica_id="replica-b")
    live = session("shared", capacity=4)
    a.register(live)
    await a.publish_session(live)

    await a.set_drain("shared", True)

    # Replica B, which holds no socket for this agent, must refuse to place work on it.
    assert await b.claim_slot("shared", "c1") is SlotResult.DRAINED
    assert await b.cluster_candidates({"os": "linux"}, "o1") == []


async def test_a_drain_survives_the_agent_reconnecting_elsewhere(redis):
    a = ClusterRegistry(redis, replica_id="replica-a")
    live = session("shared", capacity=4)
    a.register(live)
    await a.publish_session(live)
    await a.set_drain("shared", True)

    # The agent drops and reconnects to another replica.
    b = ClusterRegistry(redis, replica_id="replica-b")
    reconnected = session("shared", capacity=4)
    b.register(reconnected)
    await b.publish_session(reconnected)

    assert reconnected.disabled is True
    assert await b.claim_slot("shared", "c1") is SlotResult.DRAINED


async def test_retiring_a_session_clears_the_shared_state(cluster):
    registry = cluster["registry"]
    live = session("a1")
    registry.register(live)
    await registry.publish_session(live)
    await registry.retire_session("a1", "o1")
    assert await cluster["redis"].hgetall("agent:a1") == {}
    assert not await cluster["redis"].sismember("agents:o1:online", "a1")


# ------------------------------------------------------- cross-replica dispatch

class _LocalGateway:
    def __init__(self) -> None:
        self.dispatched: list[dict] = []
        self.killed: list[str] = []

    async def send_execute(self, agent_id, payload):
        self.dispatched.append({"agent_id": agent_id, **payload})
        future = asyncio.get_running_loop().create_future()
        future.set_result({"command_id": payload["command_id"], "status": "COMPLETED",
                           "exit_code": 0})
        return future

    async def send_kill(self, agent_id, command_id, grace_seconds=10):
        self.killed.append(command_id)

    async def push(self, agent_id, msg_type, **fields):
        return True


async def test_a_command_for_a_peers_agent_is_routed_and_the_result_comes_back(redis):
    """Replica A schedules; replica B owns the socket. A must still get the result."""
    registry_b = ClusterRegistry(redis, replica_id="replica-b")
    local_b = _LocalGateway()
    bus_b = ClusterBus(redis, "replica-b", local_b)
    await bus_b.start()

    live = session("remote-agent", capacity=2)
    registry_b.register(live)
    await registry_b.publish_session(live)

    # Replica A holds no socket for this agent.
    registry_a = ClusterRegistry(redis, replica_id="replica-a")
    bus_a = ClusterBus(redis, "replica-a", _LocalGateway())
    await bus_a.start()
    gateway_a = ClusterGateway(_LocalGateway(), registry_a, bus_a)

    try:
        future = await gateway_a.send_execute(
            "remote-agent", {"command_id": "cmd-1", "script_content": "echo hi"})
        result = await asyncio.wait_for(future, timeout=10)
        assert result["status"] == "COMPLETED"
        # It really went over the bus to B's socket.
        assert [d["command_id"] for d in local_b.dispatched] == ["cmd-1"]
    finally:
        await bus_a.stop()
        await bus_b.stop()


async def test_a_command_for_a_local_agent_never_touches_the_bus(redis):
    registry = ClusterRegistry(redis, replica_id="replica-a")
    local = _LocalGateway()
    bus = ClusterBus(redis, "replica-a", local)
    live = session("mine", capacity=2)
    registry.register(live)
    await registry.publish_session(live)
    gateway = ClusterGateway(local, registry, bus)

    future = await gateway.send_execute("mine", {"command_id": "cmd-2"})
    assert (await future)["status"] == "COMPLETED"
    assert local.dispatched[0]["command_id"] == "cmd-2"


# ----------------------------------------------------------------- reconciler

async def make_reconciler(box, redis=None, replica_id="replica-a"):
    leases = LeaseManager(redis, replica_id)
    return Reconciler(executions=box.executions, tasks=box.tasks,
                      registry=box.registry, engine=None, leases=leases,
                      redis=redis, replica_id=replica_id), leases


async def test_a_task_whose_agent_is_gone_becomes_lost(box, org_id):
    reconciler, _ = await make_reconciler(box)
    execution = await box.executions.create(org_id, "u1", "w1", "demo", status=RUNNING)
    task = TaskRecord(task_id="t1", org_id=org_id,
                      execution_id=execution.execution_id, step_name="build",
                      task_index=0, status=RUNNING, agent_id="vanished")
    await box.tasks.save(task)

    actions = await reconciler.reconcile_once()
    assert actions["lost"] == 1
    assert (await box.tasks.get("t1")).status == LOST


async def test_a_task_whose_agent_is_still_connected_is_readopted(box, org_id):
    """A rolling deploy must not kill a build that is running perfectly well."""
    reconciler, leases = await make_reconciler(box)
    box.registry.register(session("alive"))
    execution = await box.executions.create(org_id, "u1", "w1", "demo", status=RUNNING)
    task = TaskRecord(task_id="t1", org_id=org_id,
                      execution_id=execution.execution_id, step_name="build",
                      task_index=0, status=RUNNING, agent_id="alive")
    await box.tasks.save(task)

    actions = await reconciler.reconcile_once()
    assert actions["readopted"] == 1
    assert actions["lost"] == 0
    assert (await box.tasks.get("t1")).status == RUNNING
    assert await leases.holder("t1")


async def test_a_task_with_a_live_lease_is_left_alone(box, org_id):
    reconciler, leases = await make_reconciler(box)
    execution = await box.executions.create(org_id, "u1", "w1", "demo", status=RUNNING)
    task = TaskRecord(task_id="t1", org_id=org_id,
                      execution_id=execution.execution_id, step_name="build",
                      task_index=0, status=RUNNING, agent_id="vanished")
    await box.tasks.save(task)
    await leases.acquire("t1")

    actions = await reconciler.reconcile_once()
    assert actions == {"readopted": 0, "lost": 0, "finalized": 0, "slots_released": 0}
    assert (await box.tasks.get("t1")).status == RUNNING


async def test_an_execution_whose_tasks_all_settled_is_finalized(box, org_id):
    """Recovers a crash between 'last task done' and 'execution finished'."""
    reconciler, _ = await make_reconciler(box)
    execution = await box.executions.create(org_id, "u1", "w1", "demo", status=RUNNING)
    await box.tasks.save(TaskRecord(
        task_id="t1", org_id=org_id, execution_id=execution.execution_id,
        step_name="a", task_index=0, status=COMPLETED))

    actions = await reconciler.reconcile_once()
    assert actions["finalized"] == 1
    assert (await box.executions.get(execution.execution_id)).status == COMPLETED


async def test_a_failed_task_finalizes_the_execution_as_failed(box, org_id):
    reconciler, _ = await make_reconciler(box)
    execution = await box.executions.create(org_id, "u1", "w1", "demo", status=RUNNING)
    await box.tasks.save(TaskRecord(
        task_id="t1", org_id=org_id, execution_id=execution.execution_id,
        step_name="a", task_index=0, status=FAILED, error="boom"))

    await reconciler.reconcile_once()
    reloaded = await box.executions.get(execution.execution_id)
    assert reloaded.status == FAILED
    assert reloaded.error == "boom"


async def test_leaked_slots_are_released(box, org_id):
    reconciler, _ = await make_reconciler(box)
    live = session("a1", capacity=4)
    box.registry.register(live)
    # A slot held by a command with no task behind it.
    live.slots.add("orphan-command")

    actions = await reconciler.reconcile_once()
    assert actions["slots_released"] >= 1
    assert "orphan-command" not in box.registry.get("a1").slots


async def test_sticky_reservations_are_not_mistaken_for_leaks(box, org_id):
    """They are execution-scoped and released by the engine, not the reconciler."""
    reconciler, _ = await make_reconciler(box)
    live = session("a1", capacity=4)
    box.registry.register(live)
    live.slots.add("sticky:exec-1:builder:a1")

    await reconciler.reconcile_once()
    assert "sticky:exec-1:builder:a1" in box.registry.get("a1").slots


async def test_only_one_replica_reconciles_at_a_time(box, org_id, redis):
    first, _ = await make_reconciler(box, redis, "replica-a")
    second, _ = await make_reconciler(box, redis, "replica-b")

    assert await first._acquire_leadership() is True   # noqa: SLF001
    assert await second._acquire_leadership() is False  # noqa: SLF001
    # The holder can renew.
    assert await first._acquire_leadership() is True   # noqa: SLF001
