from __future__ import annotations

import asyncio

from app.core.agents import matches_selector
from app.core.registry import AgentRegistry, AgentSession, AgentStatus, SlotResult


def session(agent_id: str, capacity: int = 2, labels: dict | None = None,
            **kwargs) -> AgentSession:
    return AgentSession(agent_id=agent_id, org_id="o1", ws=object(),
                        name=agent_id, capacity=capacity,
                        labels=labels or {"os": "linux"}, **kwargs)


def test_matches_selector_is_case_insensitive_on_both_sides():
    assert matches_selector({"OS": "Linux"}, {"os": "linux"})
    assert not matches_selector({"os": "linux"}, {"os": "windows"})
    assert matches_selector({"os": "linux"}, {})  # empty selector matches everything
    assert not matches_selector({}, {"os": "linux"})


async def test_claim_slot_respects_capacity():
    registry = AgentRegistry()
    registry.register(session("a", capacity=2))

    assert await registry.claim_slot("a", "c1") is SlotResult.OK
    assert await registry.claim_slot("a", "c2") is SlotResult.OK
    assert await registry.claim_slot("a", "c3") is SlotResult.FULL

    await registry.release_slot("a", "c1")
    assert await registry.claim_slot("a", "c3") is SlotResult.OK


async def test_claim_slot_is_idempotent_for_the_same_command():
    """A retry after a transient dispatch error must not consume a second slot."""
    registry = AgentRegistry()
    registry.register(session("a", capacity=1))
    assert await registry.claim_slot("a", "c1") is SlotResult.OK
    assert await registry.claim_slot("a", "c1") is SlotResult.OK
    assert registry.get("a").in_flight == 1


async def test_concurrent_claims_never_oversubscribe():
    registry = AgentRegistry()
    registry.register(session("a", capacity=3))
    results = await asyncio.gather(
        *(registry.claim_slot("a", f"c{i}") for i in range(10)))
    assert sum(1 for r in results if r is SlotResult.OK) == 3
    assert registry.get("a").in_flight == 3


async def test_drained_agent_refuses_new_work_but_keeps_its_session():
    registry = AgentRegistry()
    registry.register(session("a"))
    registry.set_disabled("a", True)
    assert await registry.claim_slot("a", "c1") is SlotResult.DRAINED
    assert registry.get("a") is not None


def test_select_agent_prefers_most_free_slots_then_lowest_pressure():
    registry = AgentRegistry()
    registry.register(session("busy", capacity=4))
    registry.register(session("idle", capacity=4, cpu_percent=5.0))
    registry.register(session("hot", capacity=4, cpu_percent=95.0))
    registry.get("busy").slots = {"x", "y"}

    chosen = registry.select_agent({"os": "linux"}, "o1")
    assert chosen.agent_id == "idle"  # same free slots as "hot", but calmer


def test_select_agent_honours_labels():
    registry = AgentRegistry()
    registry.register(session("linux", labels={"os": "linux"}))
    registry.register(session("windows", labels={"os": "windows"}))
    assert registry.select_agent({"os": "windows"}, "o1").agent_id == "windows"
    assert registry.select_agent({"os": "solaris"}, "o1") is None


def test_explain_unschedulable_names_the_actual_mismatch():
    registry = AgentRegistry()
    registry.register(session("a", labels={"os": "linux"}))
    message = registry.explain_unschedulable({"gpu": "a100"}, "o1")
    assert "1 online" in message
    assert "0 match labels" in message


async def test_disconnect_orphans_pending_futures_so_a_reconnect_can_resolve_them():
    registry = AgentRegistry()
    live = session("a")
    registry.register(live)
    future: asyncio.Future = asyncio.get_running_loop().create_future()
    live.add_pending("c1", future)

    registry.orphan_session(live)
    registry.deregister("a")
    assert registry.has_orphan("c1")

    # The agent comes back and re-delivers the result from its journal.
    assert registry.resolve_anywhere("a", "c1", {"status": "COMPLETED"}) is True
    assert (await future)["status"] == "COMPLETED"


async def test_duplicate_result_delivery_is_a_no_op():
    """At-least-once delivery means the same COMMAND_DONE can arrive twice."""
    registry = AgentRegistry()
    live = session("a")
    registry.register(live)
    future: asyncio.Future = asyncio.get_running_loop().create_future()
    live.add_pending("c1", future)

    assert registry.resolve_anywhere("a", "c1", {"status": "COMPLETED"}) is True
    assert registry.resolve_anywhere("a", "c1", {"status": "COMPLETED"}) is False


def test_sweep_marks_agents_offline_after_the_miss_limit():
    registry = AgentRegistry(heartbeat_miss_limit=2)
    registry.register(session("a"))
    assert registry.sweep() == []
    newly_offline = registry.sweep()
    assert [s.agent_id for s in newly_offline] == ["a"]
    assert registry.get("a").status is AgentStatus.OFFLINE
    # A pong brings it straight back.
    registry.get("a").record_pong()
    assert registry.get("a").status is AgentStatus.ONLINE


async def test_reconnect_carries_slots_so_capacity_is_not_lost():
    registry = AgentRegistry()
    first = session("a", capacity=2)
    registry.register(first)
    await registry.claim_slot("a", "c1")

    registry.register(session("a", capacity=2))  # reconnect
    assert registry.get("a").in_flight == 1
