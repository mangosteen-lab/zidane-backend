"""Redis-backed clustering: shared agent registry and cross-replica dispatch (D2).

The split that makes multi-replica work: **connection ownership** is inherently pinned to
one replica (an agent's WebSocket lands wherever it dialled), but **scheduling authority**
must be available to all. So:

* capacity, labels and liveness live in Redis, where any replica can read and claim them;
* an EXECUTE for an agent this replica does not hold is published to the owning replica,
  which forwards it over its local socket;
* the result is published back on the command's channel, so the replica that scheduled the
  task resolves its own future.

Every method mirrors `AgentRegistry`, so the engine and gateway are unchanged and a
deployment without Redis simply keeps using the in-process implementation.

The slot claim is a Lua script because "find capacity and take it" must be atomic across
replicas; doing it in two round trips oversubscribes an agent under load.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

from app.core.agents import matches_selector
from app.core.registry import AgentRegistry, AgentSession, AgentStatus, SlotResult

logger = logging.getLogger("zidane.cluster")

AGENT_TTL = 90                # refreshed on every heartbeat
CLAIM_GRACE = 30.0

# KEYS[1] = agent:{id}   KEYS[2] = agent:{id}:slots
# ARGV[1] = command_id   ARGV[2] = now
# Returns remaining slots, or a negative code.
CLAIM_SLOT_LUA = """
local h = redis.call('HMGET', KEYS[1], 'capacity', 'in_flight', 'disabled', 'status')
if not h[1] then return -1 end
if h[4] ~= 'ONLINE' then return -1 end
if h[3] == '1' then return -2 end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return tonumber(h[1]) - tonumber(h[2] or '0')
end
local cap = tonumber(h[1])
local inflight = tonumber(h[2] or '0')
if inflight >= cap then return -3 end
redis.call('HINCRBY', KEYS[1], 'in_flight', 1)
redis.call('HSET', KEYS[1], 'last_claim_at', ARGV[2])
redis.call('SADD', KEYS[2], ARGV[1])
return cap - inflight - 1
"""

RELEASE_SLOT_LUA = """
if redis.call('SREM', KEYS[2], ARGV[1]) == 1 then
  local n = tonumber(redis.call('HGET', KEYS[1], 'in_flight') or '0')
  if n > 0 then redis.call('HINCRBY', KEYS[1], 'in_flight', -1) end
end
return 1
"""


def agent_key(agent_id: str) -> str:
    return f"agent:{agent_id}"


def slots_key(agent_id: str) -> str:
    return f"agent:{agent_id}:slots"


def label_key(org_id: str, key: str, value: str) -> str:
    return f"agents:{org_id}:label:{key.lower()}={value.lower()}"


class ClusterRegistry(AgentRegistry):
    """Agent registry whose capacity and placement state lives in Redis.

    Sessions (the sockets) stay local — they cannot be anything else. Everything a peer
    replica needs to make a scheduling decision is mirrored into Redis on register and
    heartbeat, and rebuilt from heartbeats if Redis is ever lost.
    """

    def __init__(self, redis: Any, replica_id: str, heartbeat_miss_limit: int = 3):
        super().__init__(heartbeat_miss_limit=heartbeat_miss_limit)
        self._redis = redis
        self._replica_id = replica_id
        self._claim_sha: str | None = None
        self._release_sha: str | None = None

    @property
    def replica_id(self) -> str:
        return self._replica_id

    async def _scripts(self) -> tuple[str, str]:
        if self._claim_sha is None:
            self._claim_sha = await self._redis.script_load(CLAIM_SLOT_LUA)
            self._release_sha = await self._redis.script_load(RELEASE_SLOT_LUA)
        return self._claim_sha, self._release_sha  # type: ignore[return-value]

    # ------------------------------------------------------------- lifecycle
    async def publish_session(self, session: AgentSession) -> None:
        """Mirror a locally-connected agent into the shared registry."""
        # A drain recorded by another replica must survive this agent reconnecting here.
        drained = await self.is_drained(session.agent_id)
        if drained:
            session.disabled = True
            self._disabled.add(session.agent_id)
        pipe = self._redis.pipeline()
        pipe.hset(agent_key(session.agent_id), mapping={
            "agent_id": session.agent_id, "org_id": session.org_id,
            "name": session.name, "capacity": session.capacity,
            "in_flight": session.in_flight, "replica": self._replica_id,
            "labels": json.dumps(session.labels), "status": session.status.value,
            "disabled": "1" if (session.disabled or drained) else "0",
            "ip": session.ip, "hostname": session.hostname,
            "cpu_percent": session.cpu_percent if session.cpu_percent is not None else -1,
            "memory_percent": (session.memory_percent
                               if session.memory_percent is not None else -1),
            "last_seen": time.time(), "last_claim_at": 0,
            "last_dispatch_at": session.last_dispatch_at,
        })
        pipe.expire(agent_key(session.agent_id), AGENT_TTL)
        pipe.sadd(f"agents:{session.org_id}:online", session.agent_id)
        for key, value in session.labels.items():
            pipe.sadd(label_key(session.org_id, key, value), session.agent_id)
            pipe.expire(label_key(session.org_id, key, value), AGENT_TTL * 10)
        await pipe.execute()

    async def touch_session(self, session: AgentSession) -> None:
        """Refresh liveness and resource pressure on heartbeat.

        This is also the self-healing path: Redis holds no durable truth, so a total loss
        is recovered by agents simply heartbeating again.
        """
        pipe = self._redis.pipeline()
        pipe.hset(agent_key(session.agent_id), mapping={
            "in_flight": session.in_flight, "status": session.status.value,
            "capacity": session.capacity, "labels": json.dumps(session.labels),
            "disabled": "1" if session.disabled else "0",
            "cpu_percent": session.cpu_percent if session.cpu_percent is not None else -1,
            "memory_percent": (session.memory_percent
                               if session.memory_percent is not None else -1),
            "last_seen": time.time()})
        pipe.expire(agent_key(session.agent_id), AGENT_TTL)
        await pipe.execute()

    async def retire_session(self, agent_id: str, org_id: str) -> None:
        pipe = self._redis.pipeline()
        pipe.delete(agent_key(agent_id))
        pipe.delete(slots_key(agent_id))
        pipe.srem(f"agents:{org_id}:online", agent_id)
        await pipe.execute()

    async def set_drain(self, agent_id: str, disabled: bool) -> bool:
        """Publish the drain flag so every replica's placement honours it.

        Without this the Lua claim on a peer would still see `disabled: 0` and keep
        sending work to an agent an operator has taken out of rotation.
        """
        ok = self.set_disabled(agent_id, disabled)
        try:
            await self._redis.hset(agent_key(agent_id), "disabled",
                                   "1" if disabled else "0")
        except Exception as exc:  # noqa: BLE001
            logger.warning("could not publish drain flag for %s: %s", agent_id, exc)
        return ok

    async def is_drained(self, agent_id: str) -> bool:
        try:
            return await self._redis.hget(agent_key(agent_id), "disabled") == "1"
        except Exception:  # noqa: BLE001
            return agent_id in self._disabled

    # -------------------------------------------------------------- capacity
    async def claim_slot(self, agent_id: str, command_id: str) -> SlotResult:
        try:
            claim_sha, _ = await self._scripts()
            code = await self._redis.evalsha(
                claim_sha, 2, agent_key(agent_id), slots_key(agent_id),
                command_id, str(time.time()))
        except Exception as exc:  # noqa: BLE001 - degrade rather than stall the fleet
            logger.warning("redis claim failed (%s); falling back to local accounting",
                           exc)
            return await super().claim_slot(agent_id, command_id)
        code = int(code)
        if code >= 0:
            session = self.get(agent_id)
            if session is not None:
                session.slots.add(command_id)
                session.last_claim_at = time.time()
                session.last_dispatch_at = time.time()
            return SlotResult.OK
        return {-1: SlotResult.UNKNOWN_AGENT, -2: SlotResult.DRAINED,
                -3: SlotResult.FULL}.get(code, SlotResult.UNKNOWN_AGENT)

    async def release_slot(self, agent_id: str, command_id: str) -> None:
        session = self.get(agent_id)
        if session is not None:
            session.slots.discard(command_id)
        try:
            _, release_sha = await self._scripts()
            await self._redis.evalsha(release_sha, 2, agent_key(agent_id),
                                      slots_key(agent_id), command_id)
        except Exception as exc:  # noqa: BLE001
            logger.warning("redis release failed (%s)", exc)

    async def reconcile_capacity(self, agent_id: str, reported_in_flight: int) -> None:
        await super().reconcile_capacity(agent_id, reported_in_flight)
        session = self.get(agent_id)
        if session is not None:
            await self.touch_session(session)

    # ------------------------------------------------------------- placement
    async def cluster_candidates(self, selector: dict[str, str],
                                 org_id: str) -> list[dict[str, Any]]:
        """Agents anywhere in the cluster that match, with free capacity.

        Intersects the per-label sets rather than scanning every agent, so the cost is
        O(smallest matching set) instead of O(fleet).
        """
        try:
            if selector:
                keys = [label_key(org_id, k, v) for k, v in selector.items()]
                ids = await self._redis.sinter(*keys)
            else:
                ids = await self._redis.smembers(f"agents:{org_id}:online")
        except Exception as exc:  # noqa: BLE001
            logger.warning("redis candidate lookup failed (%s); using local view", exc)
            return []

        out: list[dict[str, Any]] = []
        for agent_id in ids:
            data = await self._redis.hgetall(agent_key(agent_id))
            if not data or data.get("status") != AgentStatus.ONLINE.value:
                continue
            if data.get("disabled") == "1":
                continue
            capacity = int(data.get("capacity", 0) or 0)
            in_flight = int(data.get("in_flight", 0) or 0)
            if in_flight >= capacity:
                continue
            labels = json.loads(data.get("labels") or "{}")
            if not matches_selector(labels, selector):
                continue
            out.append({
                "agent_id": agent_id, "replica": data.get("replica", ""),
                "name": data.get("name", ""), "labels": labels,
                "free_slots": capacity - in_flight,
                "pressure": max(float(data.get("cpu_percent", -1) or -1),
                                float(data.get("memory_percent", -1) or -1)),
                "last_dispatch_at": float(data.get("last_dispatch_at", 0) or 0),
            })
        # Same ranking as the local registry: most free slots, calmest, then rotate.
        out.sort(key=lambda a: (-a["free_slots"], a["pressure"], a["last_dispatch_at"]))
        return out

    async def pick_agent(self, selector: dict[str, str], org_id: str | None = None,
                         pinned_agent_id: str | None = None,
                         exclude: set[str] | None = None) -> AgentSession | None:
        """Choose from the whole cluster, preferring agents this replica already holds.

        A local agent at the same rank is strictly better: dispatching to it is a socket
        write, while a peer's agent costs a pub/sub round trip each way.
        """
        exclude = exclude or set()
        if pinned_agent_id:
            # Sticky reservations name a specific agent; local session first, then a
            # remote view so a reservation survives the agent reconnecting elsewhere.
            local = self.get(pinned_agent_id)
            if local is not None and pinned_agent_id not in exclude:
                return local
            return await self._remote_view(pinned_agent_id)

        local = self.select_agent(selector, org_id, exclude=exclude)
        if local is not None:
            return local

        for candidate in await self.cluster_candidates(selector, org_id or ""):
            agent_id = candidate["agent_id"]
            if agent_id in exclude or self.get(agent_id) is not None:
                continue
            return _remote_session(candidate, org_id or "")
        return None

    async def explain(self, selector: dict[str, str],
                      org_id: str | None = None) -> str:
        return await self.explain_unschedulable_cluster(selector, org_id or "")

    async def _remote_view(self, agent_id: str) -> AgentSession | None:
        try:
            data = await self._redis.hgetall(agent_key(agent_id))
        except Exception:  # noqa: BLE001
            return None
        if not data or data.get("status") != AgentStatus.ONLINE.value:
            return None
        capacity = int(data.get("capacity", 0) or 0)
        in_flight = int(data.get("in_flight", 0) or 0)
        return _remote_session({
            "agent_id": agent_id, "name": data.get("name", ""),
            "labels": json.loads(data.get("labels") or "{}"),
            "free_slots": max(0, capacity - in_flight),
            "ip": data.get("ip", ""), "hostname": data.get("hostname", ""),
            "capacity": capacity}, data.get("org_id", ""))

    async def explain_unschedulable_cluster(self, selector: dict[str, str],
                                            org_id: str) -> str:
        try:
            online = await self._redis.scard(f"agents:{org_id}:online")
        except Exception:  # noqa: BLE001
            return self.explain_unschedulable(selector, org_id)
        matching = await self.cluster_candidates(selector, org_id)
        return (f"no agent available for selector {selector or '{}'}: "
                f"{online} online cluster-wide, {len(matching)} match with free capacity")


def _remote_session(candidate: dict[str, Any], org_id: str) -> AgentSession:
    """A read-only stand-in for an agent held by another replica.

    `ws` is None on purpose: nothing may write to it directly. The `ClusterGateway`
    routes by `agent_id` over pub/sub, and the engine only reads the descriptive fields
    (name, ip, hostname) to build the task's runtime environment.
    """
    session = AgentSession(
        agent_id=candidate["agent_id"], org_id=org_id, ws=None,
        name=candidate.get("name", ""), ip=candidate.get("ip", ""),
        hostname=candidate.get("hostname", ""),
        capacity=int(candidate.get("capacity", candidate.get("free_slots", 1)) or 1),
        labels=dict(candidate.get("labels", {})))
    session.remote = True
    return session


class ClusterBus:
    """Routes commands to the replica that owns an agent's socket, and results back.

    Two channel families:
      `replica:{id}`  — work destined for that replica's local sockets
      `cmd:{id}`      — the result of one command, for whoever is awaiting it
    """

    def __init__(self, redis: Any, replica_id: str, gateway: Any):
        self._redis = redis
        self._replica_id = replica_id
        self._gateway = gateway
        self._pubsub: Any = None
        self._task: asyncio.Task | None = None
        self._waiters: dict[str, asyncio.Future] = {}

    async def start(self) -> None:
        self._pubsub = self._redis.pubsub()
        await self._pubsub.subscribe(f"replica:{self._replica_id}")
        self._task = asyncio.create_task(self._listen())
        logger.info("cluster bus listening as replica %s", self._replica_id)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._pubsub is not None:
            await self._pubsub.close()
            self._pubsub = None

    async def _listen(self) -> None:
        while True:
            try:
                message = await self._pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=5.0)
                if message is None:
                    continue
                payload = json.loads(message["data"])
                await self._handle(payload)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - the bus must never die
                logger.exception("cluster bus error")

    async def _handle(self, payload: dict[str, Any]) -> None:
        kind = payload.get("kind")
        if kind == "EXECUTE":
            await self._forward_execute(payload)
        elif kind == "KILL":
            await self._gateway.send_kill(payload["agent_id"], payload["command_id"],
                                          payload.get("grace_seconds", 10))
        elif kind == "PUSH":
            await self._gateway.push(payload["agent_id"], payload["msg_type"],
                                     **payload.get("fields", {}))

    async def _forward_execute(self, payload: dict[str, Any]) -> None:
        """Dispatch on behalf of a peer, then publish the result back to it."""
        agent_id = payload["agent_id"]
        command = payload["payload"]
        command_id = command["command_id"]
        try:
            future = await self._gateway.send_execute(agent_id, command)
            result = await future
        except Exception as exc:  # noqa: BLE001
            result = {"command_id": command_id, "status": "LOST", "exit_code": -1,
                      "error": f"remote dispatch failed: {exc}"}
        await self._redis.publish(f"cmd:{command_id}", json.dumps(result, default=str))

    async def dispatch_remote(self, replica: str, agent_id: str,
                              command: dict[str, Any]) -> asyncio.Future:
        """Send EXECUTE to a peer replica and return a future for its result."""
        command_id = command["command_id"]
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._waiters[command_id] = future

        pubsub = self._redis.pubsub()
        await pubsub.subscribe(f"cmd:{command_id}")

        async def await_result() -> None:
            try:
                while not future.done():
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=5.0)
                    if message is None:
                        continue
                    if not future.done():
                        future.set_result(json.loads(message["data"]))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                if not future.done():
                    future.set_exception(exc)
            finally:
                await pubsub.close()
                self._waiters.pop(command_id, None)

        asyncio.create_task(await_result())
        await self._redis.publish(f"replica:{replica}", json.dumps(
            {"kind": "EXECUTE", "agent_id": agent_id, "payload": command},
            default=str))
        return future

    async def kill_remote(self, replica: str, agent_id: str, command_id: str,
                          grace_seconds: int = 10) -> None:
        await self._redis.publish(f"replica:{replica}", json.dumps(
            {"kind": "KILL", "agent_id": agent_id, "command_id": command_id,
             "grace_seconds": grace_seconds}))

    async def push_remote(self, replica: str, agent_id: str, msg_type: str,
                          **fields: Any) -> None:
        await self._redis.publish(f"replica:{replica}", json.dumps(
            {"kind": "PUSH", "agent_id": agent_id, "msg_type": msg_type,
             "fields": fields}, default=str))


class ClusterGateway:
    """Gateway facade that dispatches locally when it owns the socket, remotely when a
    peer does. The engine calls this and never knows the difference."""

    def __init__(self, local: Any, registry: ClusterRegistry, bus: ClusterBus):
        self._local = local
        self._registry = registry
        self._bus = bus

    def __getattr__(self, item: str) -> Any:
        # Anything not routed (start/stop/handle_connection/request/...) is local.
        return getattr(self._local, item)

    async def _replica_for(self, agent_id: str) -> str:
        if self._registry.get(agent_id) is not None:
            return self._registry.replica_id
        try:
            return await self._registry._redis.hget(  # noqa: SLF001
                agent_key(agent_id), "replica") or ""
        except Exception:  # noqa: BLE001
            return ""

    async def send_execute(self, agent_id: str, payload: dict[str, Any]) -> Any:
        replica = await self._replica_for(agent_id)
        if replica == self._registry.replica_id or not replica:
            return await self._local.send_execute(agent_id, payload)
        return await self._bus.dispatch_remote(replica, agent_id, payload)

    async def send_kill(self, agent_id: str, command_id: str,
                        grace_seconds: int = 10) -> None:
        replica = await self._replica_for(agent_id)
        if replica == self._registry.replica_id or not replica:
            await self._local.send_kill(agent_id, command_id, grace_seconds)
        else:
            await self._bus.kill_remote(replica, agent_id, command_id, grace_seconds)

    async def push(self, agent_id: str, msg_type: str, **fields: Any) -> bool:
        replica = await self._replica_for(agent_id)
        if replica == self._registry.replica_id or not replica:
            return await self._local.push(agent_id, msg_type, **fields)
        await self._bus.push_remote(replica, agent_id, msg_type, **fields)
        return True
