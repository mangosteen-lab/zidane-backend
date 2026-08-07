"""Live agent registry: sessions, label matching, slot-based capacity, placement.

This is the in-process implementation (D2 stage 1). Every method that a multi-replica
Redis implementation would need to make atomic is already funnelled through this one
class — `claim_slot`, `release_slot`, `select_agent` — so swapping in the Lua-backed
version from docs/design/03-scheduling.md §2 is a substitution, not a refactor.

Capacity is *slots*, not exclusive machine reservation (design decision D1): an agent with
capacity=4 runs four independent tasks concurrently.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from app.core.agents import matches_selector

logger = logging.getLogger("zidane.registry")

# How long after a slot is claimed we refuse to trust the agent's own in_flight count.
# Without it, a heartbeat that races a fresh dispatch would "correct" a legitimate claim.
CAPACITY_DRIFT_GRACE = 30.0


class AgentStatus(str, Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"
    DRAINING = "DRAINING"


class SlotResult(str, Enum):
    OK = "OK"
    UNKNOWN_AGENT = "UNKNOWN_AGENT"
    DRAINED = "DRAINED"
    FULL = "FULL"


@dataclass
class AgentSession:
    agent_id: str
    org_id: str
    ws: Any
    owner: str = ""
    name: str = ""
    hostname: str = ""
    ip: str = ""
    os: str = "unknown"
    arch: str = ""
    container: bool = False
    capacity: int = 1
    labels: dict[str, str] = field(default_factory=dict)
    agent_version: str = ""
    version_code: int = 0
    machine_version: int = 0
    auto_upgrade: bool = False
    upgrade_channel: str = "stable"
    commit: str = ""

    status: AgentStatus = AgentStatus.ONLINE
    disabled: bool = False
    cpu_percent: float | None = None
    memory_percent: float | None = None
    disk_percent: float | None = None
    last_seen_at: float = field(default_factory=time.time)
    last_dispatch_at: float = 0.0
    last_claim_at: float = 0.0
    last_upgrade_status: str = ""
    last_upgrade_message: str = ""

    # True when this is a view of an agent held by another replica; its `ws` is
    # None and every command for it is routed over the cluster bus.
    remote: bool = False

    slots: set[str] = field(default_factory=set, repr=False)
    _miss_count: int = field(default=0, repr=False)
    _pending: dict[str, asyncio.Future] = field(default_factory=dict, repr=False)

    # -- capacity ---------------------------------------------------------
    @property
    def in_flight(self) -> int:
        return len(self.slots)

    @property
    def free_slots(self) -> int:
        return max(0, self.capacity - self.in_flight)

    @property
    def pressure(self) -> float:
        """Worst of CPU/memory, 0.0 when the agent has not reported yet."""
        values = [v for v in (self.cpu_percent, self.memory_percent) if v is not None]
        return max(values) if values else 0.0

    @property
    def schedulable(self) -> bool:
        return (self.status == AgentStatus.ONLINE and not self.disabled
                and self.free_slots > 0)

    def matches(self, selector: dict[str, str]) -> bool:
        return matches_selector(self.labels, selector)

    # -- heartbeat --------------------------------------------------------
    def record_pong(self) -> None:
        self._miss_count = 0
        self.last_seen_at = time.time()
        if self.status == AgentStatus.OFFLINE:
            self.status = AgentStatus.ONLINE

    def record_miss(self, limit: int) -> bool:
        """Returns True when this miss tipped the agent into OFFLINE."""
        self._miss_count += 1
        if self._miss_count >= limit and self.status != AgentStatus.OFFLINE:
            self.status = AgentStatus.OFFLINE
            return True
        return False

    # -- pending commands -------------------------------------------------
    def add_pending(self, command_id: str, future: asyncio.Future) -> None:
        self._pending[command_id] = future

    def has_pending(self, command_id: str) -> bool:
        return command_id in self._pending

    def resolve_pending(self, command_id: str, result: dict) -> bool:
        fut = self._pending.pop(command_id, None)
        if fut is not None and not fut.done():
            fut.set_result(result)
            return True
        return False

    def fail_pending(self, command_id: str, error: Exception) -> None:
        fut = self._pending.pop(command_id, None)
        if fut is not None and not fut.done():
            fut.set_exception(error)

    def drain_pending(self) -> dict[str, asyncio.Future]:
        pending = dict(self._pending)
        self._pending.clear()
        return pending

    def public_dict(self) -> dict[str, Any]:
        return {
            "agent_id": self.agent_id, "org_id": self.org_id, "owner": self.owner,
            "name": self.name, "hostname": self.hostname, "ip": self.ip,
            "os": self.os, "arch": self.arch, "container": self.container,
            "labels": dict(self.labels), "capacity": self.capacity,
            "in_flight": self.in_flight, "free_slots": self.free_slots,
            "status": self.status.value, "disabled": self.disabled,
            "agent_version": self.agent_version, "machine_version": self.machine_version,
            "auto_upgrade": self.auto_upgrade, "upgrade_channel": self.upgrade_channel,
            "cpu_percent": self.cpu_percent, "memory_percent": self.memory_percent,
            "disk_percent": self.disk_percent, "last_seen_at": self.last_seen_at,
            "last_upgrade_status": self.last_upgrade_status,
            "last_upgrade_message": self.last_upgrade_message,
        }


class AgentRegistry:
    """In-memory registry of connected agents."""

    def __init__(self, heartbeat_miss_limit: int = 3):
        self._sessions: dict[str, AgentSession] = {}
        self._heartbeat_miss_limit = heartbeat_miss_limit
        # Command futures whose session disconnected mid-flight. A reconnecting agent
        # re-delivers COMMAND_DONE via RESUME and we resolve it here, so a network blip
        # does not fail a task that actually succeeded.
        self._orphans: dict[str, asyncio.Future] = {}
        # Operator-disabled agent ids, kept outside the session so a drain survives
        # a reconnect within this process.
        self._disabled: set[str] = set()
        self._lock = asyncio.Lock()

    # -- lifecycle --------------------------------------------------------
    def register(self, session: AgentSession) -> AgentSession:
        previous = self._sessions.get(session.agent_id)
        if previous is not None:
            self.orphan_session(previous)
            # Carry the slot set across a reconnect: the agent reports what it still has
            # in flight, and reconcile_capacity() trues this up on the next heartbeat.
            session.slots = set(previous.slots)
        session.disabled = session.agent_id in self._disabled
        self._sessions[session.agent_id] = session
        return session

    def deregister(self, agent_id: str) -> AgentSession | None:
        return self._sessions.pop(agent_id, None)

    def get(self, agent_id: str) -> AgentSession | None:
        return self._sessions.get(agent_id)

    def all(self) -> list[AgentSession]:
        return list(self._sessions.values())

    def all_online(self, org_id: str | None = None) -> list[AgentSession]:
        return [s for s in self._sessions.values()
                if s.status == AgentStatus.ONLINE
                and (org_id is None or s.org_id == org_id)]

    async def set_drain(self, agent_id: str, disabled: bool) -> bool:
        """Async drain hook.

        The base implementation is just `set_disabled`; the cluster registry overrides it
        to publish the flag, because a drain that only reaches one replica still lets
        every other replica schedule onto the agent.
        """
        return self.set_disabled(agent_id, disabled)

    def set_disabled(self, agent_id: str, disabled: bool) -> bool:
        session = self._sessions.get(agent_id)
        if session is None and agent_id not in self._disabled:
            return False
        if disabled:
            self._disabled.add(agent_id)
        else:
            self._disabled.discard(agent_id)
        if session is not None:
            session.disabled = disabled
        return True

    # -- capacity ---------------------------------------------------------
    async def claim_slot(self, agent_id: str, command_id: str) -> SlotResult:
        """Atomically take one concurrency slot. The single choke point that a Redis
        implementation replaces with the Lua script in design doc 03 §2."""
        async with self._lock:
            session = self._sessions.get(agent_id)
            if session is None or session.status != AgentStatus.ONLINE:
                return SlotResult.UNKNOWN_AGENT
            if session.disabled:
                return SlotResult.DRAINED
            if command_id in session.slots:
                return SlotResult.OK  # idempotent re-claim (retry after a transient error)
            if session.in_flight >= session.capacity:
                return SlotResult.FULL
            session.slots.add(command_id)
            session.last_claim_at = time.time()
            session.last_dispatch_at = time.time()
            return SlotResult.OK

    async def release_slot(self, agent_id: str, command_id: str) -> None:
        async with self._lock:
            session = self._sessions.get(agent_id)
            if session is not None:
                session.slots.discard(command_id)

    async def reconcile_capacity(self, agent_id: str, reported_in_flight: int) -> None:
        """The agent is authoritative for what it is actually running. Correct drift, but
        only outside the grace window so we do not undo a claim that is legitimately in
        flight but has not yet reached the agent."""
        async with self._lock:
            session = self._sessions.get(agent_id)
            if session is None:
                return
            if time.time() - session.last_claim_at < CAPACITY_DRIFT_GRACE:
                return
            if reported_in_flight != session.in_flight:
                logger.warning(
                    "capacity drift corrected: was %d, agent reports %d",
                    session.in_flight, reported_in_flight,
                    extra={"agent_id": agent_id})
                if reported_in_flight == 0:
                    session.slots.clear()

    # -- placement --------------------------------------------------------
    def candidates(self, selector: dict[str, str], org_id: str | None = None,
                   include_full: bool = False) -> list[AgentSession]:
        return [
            s for s in self._sessions.values()
            if (org_id is None or s.org_id == org_id)
            and s.status == AgentStatus.ONLINE
            and not s.disabled
            and (include_full or s.free_slots > 0)
            and s.matches(selector)
        ]

    def select_agent(self, selector: dict[str, str], org_id: str | None = None,
                     pinned_agent_id: str | None = None,
                     exclude: set[str] | None = None) -> AgentSession | None:
        """Rank per design doc 03 §3: sticky affinity, then most free slots, then lowest
        resource pressure, then least-recently-dispatched as a rotation guard."""
        exclude = exclude or set()
        if pinned_agent_id:
            session = self._sessions.get(pinned_agent_id)
            if session is not None and session.schedulable and pinned_agent_id not in exclude:
                return session
            return None
        pool = [s for s in self.candidates(selector, org_id) if s.agent_id not in exclude]
        if not pool:
            return None
        pool.sort(key=lambda s: (-s.free_slots, s.pressure, s.last_dispatch_at))
        return pool[0]

    async def pick_agent(self, selector: dict[str, str], org_id: str | None = None,
                         pinned_agent_id: str | None = None,
                         exclude: set[str] | None = None) -> AgentSession | None:
        """Placement entry point the engine calls.

        Async because the cluster implementation has to consult Redis: selection must see
        every agent in the deployment, not only the ones whose socket this replica holds.
        """
        return self.select_agent(selector, org_id, pinned_agent_id, exclude)

    async def explain(self, selector: dict[str, str],
                      org_id: str | None = None) -> str:
        return self.explain_unschedulable(selector, org_id)

    def explain_unschedulable(self, selector: dict[str, str],
                              org_id: str | None = None) -> str:
        """A diagnosable message instead of silent starvation — the failure mode that
        costs the most time in a label-matched fleet."""
        online = self.all_online(org_id)
        matching = [s for s in online if s.matches(selector) and not s.disabled]
        with_capacity = [s for s in matching if s.free_slots > 0]
        return (
            f"no agent available for selector {selector or '{}'}: "
            f"{len(online)} online, {len(matching)} match labels, "
            f"{len(with_capacity)} of those have free capacity"
        )

    # -- orphaned commands ------------------------------------------------
    def orphan_session(self, session: AgentSession) -> None:
        for command_id, fut in session.drain_pending().items():
            if fut.done():
                continue
            self._orphans[command_id] = fut
            fut.add_done_callback(lambda f, cid=command_id: self._orphans.pop(cid, None))

    def has_orphan(self, command_id: str) -> bool:
        return command_id in self._orphans

    def resolve_orphan(self, command_id: str, result: dict) -> bool:
        fut = self._orphans.pop(command_id, None)
        if fut is not None and not fut.done():
            fut.set_result(result)
            return True
        return False

    def resolve_anywhere(self, agent_id: str | None, command_id: str, result: dict) -> bool:
        """Resolve a command result whether it arrived on its original session or after a
        reconnect. Idempotent: a duplicate delivery is a no-op, which is what makes the
        agent's at-least-once RESUME replay safe."""
        session = self._sessions.get(agent_id) if agent_id else None
        if session is not None and session.resolve_pending(command_id, result):
            return True
        return self.resolve_orphan(command_id, result)

    # -- heartbeat sweep --------------------------------------------------
    def sweep(self) -> list[AgentSession]:
        """Mark agents that missed too many heartbeats OFFLINE. Returns those that just
        transitioned, so the caller can fail their in-flight tasks."""
        newly_offline = []
        for session in list(self._sessions.values()):
            if session.status == AgentStatus.OFFLINE:
                continue
            if session.record_miss(self._heartbeat_miss_limit):
                newly_offline.append(session)
        return newly_offline
