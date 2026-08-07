"""Cluster behaviour against a real Redis.

fakeredis executes the real Lua, but it is still a model. This exercises the guarantees
the design actually depends on against a real server: EVALSHA atomicity under genuine
concurrency, pub/sub delivery between two independent connections, TTL expiry driving
lease recovery, and SINTER for label placement.
"""
from __future__ import annotations

import asyncio

import pytest

from app.core.cluster import ClusterBus, ClusterGateway, ClusterRegistry, agent_key
from app.core.executions import RUNNING, TaskRecord
from app.core.reconciler import LeaseManager, Reconciler
from app.core.registry import AgentSession, SlotResult

pytestmark = pytest.mark.integration


def session(agent_id: str, capacity: int = 2, labels: dict | None = None,
            **kwargs) -> AgentSession:
    return AgentSession(agent_id=agent_id, org_id="o1", ws=object(), name=agent_id,
                        capacity=capacity, labels=labels or {"os": "linux"}, **kwargs)


# ------------------------------------------------------------------ the Lua claim

async def test_lua_claim_is_atomic_under_real_concurrency(real_redis):
    """The reason the claim is a script and not two round trips.

    Sixty concurrent claimants across three registries; a capacity-5 agent must hand out
    exactly five slots.
    """
    registries = [ClusterRegistry(real_redis, f"replica-{i}") for i in range(3)]
    live = session("shared", capacity=5)
    registries[0].register(live)
    await registries[0].publish_session(live)

    results = await asyncio.gather(*[
        registries[index % 3].claim_slot("shared", f"cmd-{index}")
        for index in range(60)])

    assert sum(1 for r in results if r is SlotResult.OK) == 5
    assert int(await real_redis.hget(agent_key("shared"), "in_flight")) == 5
    assert await real_redis.scard("agent:shared:slots") == 5


async def test_release_then_reclaim_under_concurrency(real_redis):
    registry = ClusterRegistry(real_redis, "replica-a")
    live = session("a1", capacity=2)
    registry.register(live)
    await registry.publish_session(live)

    await asyncio.gather(*(registry.claim_slot("a1", f"c{i}") for i in range(2)))
    assert await registry.claim_slot("a1", "extra") is SlotResult.FULL

    await asyncio.gather(*(registry.release_slot("a1", f"c{i}") for i in range(2)))
    assert int(await real_redis.hget(agent_key("a1"), "in_flight")) == 0
    assert await registry.claim_slot("a1", "extra") is SlotResult.OK


async def test_double_release_cannot_drive_in_flight_negative(real_redis):
    registry = ClusterRegistry(real_redis, "replica-a")
    live = session("a1", capacity=2)
    registry.register(live)
    await registry.publish_session(live)
    await registry.claim_slot("a1", "c1")

    for _ in range(5):
        await registry.release_slot("a1", "c1")
    assert int(await real_redis.hget(agent_key("a1"), "in_flight")) == 0


async def test_agent_hash_expires_and_placement_stops(real_redis):
    """Liveness is a TTL. If heartbeats stop, the agent must vanish from placement."""
    registry = ClusterRegistry(real_redis, "replica-a")
    live = session("a1", capacity=4)
    registry.register(live)
    await registry.publish_session(live)

    assert await registry.cluster_candidates({"os": "linux"}, "o1")

    # Simulate the heartbeat stopping: expire the hash the way the TTL eventually would.
    await real_redis.expire(agent_key("a1"), 1)
    await asyncio.sleep(1.3)

    assert await registry.cluster_candidates({"os": "linux"}, "o1") == []
    assert await registry.claim_slot("a1", "c1") is SlotResult.UNKNOWN_AGENT


async def test_label_intersection_scales_by_smallest_set(real_redis):
    registry = ClusterRegistry(real_redis, "replica-a")
    for index in range(20):
        zone = "a" if index % 2 == 0 else "b"
        live = session(f"agent-{index}", capacity=4,
                       labels={"os": "linux", "zone": zone})
        registry.register(live)
        await registry.publish_session(live)

    linux = await registry.cluster_candidates({"os": "linux"}, "o1")
    assert len(linux) == 20

    zone_b = await registry.cluster_candidates({"os": "linux", "zone": "b"}, "o1")
    assert len(zone_b) == 10
    assert all(c["labels"]["zone"] == "b" for c in zone_b)


async def test_drain_is_visible_to_a_peer_immediately(real_redis):
    a = ClusterRegistry(real_redis, "replica-a")
    b = ClusterRegistry(real_redis, "replica-b")
    live = session("shared", capacity=4)
    a.register(live)
    await a.publish_session(live)

    await a.set_drain("shared", True)

    assert await b.claim_slot("shared", "c1") is SlotResult.DRAINED
    assert await b.cluster_candidates({"os": "linux"}, "o1") == []


# ------------------------------------------------------------- pub/sub routing

class _LocalGateway:
    def __init__(self) -> None:
        self.dispatched: list[dict] = []
        self.killed: list[str] = []
        self.pushed: list[tuple[str, str]] = []

    async def send_execute(self, agent_id, payload):
        self.dispatched.append({"agent_id": agent_id, **payload})
        future = asyncio.get_running_loop().create_future()
        future.set_result({"command_id": payload["command_id"],
                           "status": "COMPLETED", "exit_code": 0,
                           "outputs": {"WHO": agent_id}})
        return future

    async def send_kill(self, agent_id, command_id, grace_seconds=10):
        self.killed.append(command_id)

    async def push(self, agent_id, msg_type, **fields):
        self.pushed.append((agent_id, msg_type))
        return True


async def test_execute_crosses_replicas_over_real_pubsub(real_redis):
    """Replica A schedules work on an agent whose socket replica B holds."""
    local_b = _LocalGateway()
    registry_b = ClusterRegistry(real_redis, "replica-b")
    bus_b = ClusterBus(real_redis, "replica-b", local_b)
    await bus_b.start()

    live = session("remote", capacity=2)
    registry_b.register(live)
    await registry_b.publish_session(live)

    registry_a = ClusterRegistry(real_redis, "replica-a")
    bus_a = ClusterBus(real_redis, "replica-a", _LocalGateway())
    await bus_a.start()
    gateway_a = ClusterGateway(_LocalGateway(), registry_a, bus_a)

    try:
        future = await gateway_a.send_execute(
            "remote", {"command_id": "cmd-x", "script_content": "echo hi"})
        result = await asyncio.wait_for(future, timeout=15)
        assert result["status"] == "COMPLETED"
        assert result["outputs"]["WHO"] == "remote"
        assert [d["command_id"] for d in local_b.dispatched] == ["cmd-x"]
    finally:
        await bus_a.stop()
        await bus_b.stop()


async def test_kill_and_push_cross_replicas(real_redis):
    local_b = _LocalGateway()
    registry_b = ClusterRegistry(real_redis, "replica-b")
    bus_b = ClusterBus(real_redis, "replica-b", local_b)
    await bus_b.start()
    live = session("remote", capacity=2)
    registry_b.register(live)
    await registry_b.publish_session(live)

    registry_a = ClusterRegistry(real_redis, "replica-a")
    bus_a = ClusterBus(real_redis, "replica-a", _LocalGateway())
    gateway_a = ClusterGateway(_LocalGateway(), registry_a, bus_a)

    try:
        await gateway_a.send_kill("remote", "cmd-y")
        await gateway_a.push("remote", "SET_CAPACITY", capacity=8)
        for _ in range(30):
            if local_b.killed and local_b.pushed:
                break
            await asyncio.sleep(0.1)
        assert local_b.killed == ["cmd-y"]
        assert local_b.pushed == [("remote", "SET_CAPACITY")]
    finally:
        await bus_b.stop()


# ------------------------------------------------------------------- leases

async def test_a_lease_expires_and_the_reconciler_reacts(live_box, real_redis):
    """The recovery path the whole design rests on: a replica dies, its lease lapses."""
    leases = LeaseManager(real_redis, "replica-a", ttl=1)
    org = await live_box.orgs.create("acme")
    execution = await live_box.executions.create(org.org_id, "u1", "w1", "demo",
                                                 status=RUNNING)
    await live_box.tasks.save(TaskRecord(
        task_id="t1", org_id=org.org_id, execution_id=execution.execution_id,
        step_name="build", task_index=0, status=RUNNING, agent_id="vanished"))

    await leases.acquire("t1")
    assert await leases.holder("t1") == "replica-a"

    reconciler = Reconciler(executions=live_box.executions, tasks=live_box.tasks,
                            registry=live_box.registry, engine=None, leases=leases,
                            redis=real_redis, replica_id="replica-b")
    # While the lease is live, nothing is touched.
    assert (await reconciler.reconcile_once())["lost"] == 0

    await asyncio.sleep(1.3)   # the holding replica has "died"
    assert await leases.holder("t1") == ""
    assert (await reconciler.reconcile_once())["lost"] == 1
    assert (await live_box.tasks.get("t1")).status == "LOST"


async def test_lease_renewal_keeps_a_task_owned(real_redis):
    leases = LeaseManager(real_redis, "replica-a", ttl=2)
    await leases.start()
    try:
        await leases.acquire("t1")
        await asyncio.sleep(2.5)   # past the TTL; the renewer must have refreshed it
        assert await leases.holder("t1") == "replica-a"
    finally:
        await leases.stop()


async def test_leader_election_is_exclusive_and_renewable(real_redis):
    from app.core.reconciler import Reconciler as R

    def make(replica: str) -> R:
        return R(executions=None, tasks=None, registry=None, engine=None,
                 leases=LeaseManager(real_redis, replica), redis=real_redis,
                 replica_id=replica)

    a, b = make("replica-a"), make("replica-b")
    assert await a._acquire_leadership() is True    # noqa: SLF001
    assert await b._acquire_leadership() is False   # noqa: SLF001
    assert await a._acquire_leadership() is True    # noqa: SLF001 - renews its own

    await a._release_leadership()                   # noqa: SLF001
    assert await b._acquire_leadership() is True    # noqa: SLF001


async def test_redis_loss_is_survivable(real_redis):
    """Redis holds nothing durable — a flush is recovered by the next heartbeat."""
    registry = ClusterRegistry(real_redis, "replica-a")
    live = session("a1", capacity=4)
    registry.register(live)
    await registry.publish_session(live)
    await registry.claim_slot("a1", "c1")

    await real_redis.flushdb()
    assert await registry.cluster_candidates({"os": "linux"}, "o1") == []

    # The agent heartbeats; the shared view rebuilds from the local session.
    await registry.publish_session(live)
    assert len(await registry.cluster_candidates({"os": "linux"}, "o1")) == 1
