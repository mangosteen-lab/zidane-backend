"""Leases and the reconciler — recovery when a *backend* replica dies (D3).

The agent-side story (D4) already survives an agent restart. This is the other half: if
the replica that scheduled a task disappears, something must notice and decide whether the
work is still alive.

The important branch is **re-adopt**. A rolling deploy must not kill a two-hour build that
is running perfectly well on an agent, so when a lease expires the reconciler first asks
whether the agent is still connected; only if it is gone is the task declared LOST.

Leader election keeps one replica doing this at a time. With no Redis there is only one
replica, so it is trivially the leader — and the pass still matters, because it recovers
tasks left RUNNING by this process's own previous life.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from app.core.executions import (
    COMPLETED,
    FAILED,
    LOST,
    QUEUED,
    RUNNING,
    SCHEDULED,
    SUCCESS_STATUSES,
)

logger = logging.getLogger("zidane.reconciler")

LEASE_TTL = 60
LEASE_RENEW_INTERVAL = 20
RECONCILE_INTERVAL = 15
LEADER_LOCK_TTL = 10


class LeaseManager:
    """Per-task leases. A no-op without Redis, which keeps the engine unconditional."""

    def __init__(self, redis: Any = None, replica_id: str = "local",
                 ttl: int = LEASE_TTL):
        self._redis = redis
        self._replica_id = replica_id
        self._ttl = ttl
        # Derived, not a constant: a manager constructed with a short TTL used to keep
        # the default 20s interval and let its own leases expire before renewing them.
        # Renewing at a third of the TTL survives one missed pass.
        self._renew_every = max(1.0, ttl / 3)
        self._held: set[str] = set()
        self._renewer: asyncio.Task | None = None

    @property
    def enabled(self) -> bool:
        return self._redis is not None

    async def start(self) -> None:
        if self.enabled and self._renewer is None:
            self._renewer = asyncio.create_task(self._renew_loop())

    async def stop(self) -> None:
        if self._renewer is not None:
            self._renewer.cancel()
            try:
                await self._renewer
            except asyncio.CancelledError:
                pass
            self._renewer = None

    async def acquire(self, task_id: str) -> None:
        self._held.add(task_id)
        if self.enabled:
            await self._redis.set(f"lease:{task_id}", self._replica_id, ex=self._ttl)

    async def release(self, task_id: str) -> None:
        self._held.discard(task_id)
        if self.enabled:
            await self._redis.delete(f"lease:{task_id}")

    async def holder(self, task_id: str) -> str:
        if not self.enabled:
            return self._replica_id if task_id in self._held else ""
        return await self._redis.get(f"lease:{task_id}") or ""

    async def _renew_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self._renew_every)
                for task_id in list(self._held):
                    await self._redis.expire(f"lease:{task_id}", self._ttl)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - renewal must never kill the process
                logger.exception("lease renewal failed")


class Reconciler:
    def __init__(self, *, executions: Any, tasks: Any, registry: Any, engine: Any,
                 leases: LeaseManager, redis: Any = None,
                 replica_id: str = "local", interval: float = RECONCILE_INTERVAL,
                 sweeper: Any = None):
        self._executions = executions
        self._tasks = tasks
        self._registry = registry
        self._engine = engine
        self._leases = leases
        self._redis = redis
        self._replica_id = replica_id
        self._interval = interval
        # Retention rides the same leader lock: exactly one replica sweeps,
        # and the sweeper's own hourly guard keeps it off every tick.
        self._sweeper = sweeper
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self._release_leadership()

    async def _loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self._interval)
                if await self._acquire_leadership():
                    await self.reconcile_once()
                    if self._sweeper is not None:
                        await self._sweeper.sweep()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception("reconcile pass failed")

    # ------------------------------------------------------------ leadership
    async def _acquire_leadership(self) -> bool:
        if self._redis is None:
            return True  # single replica: trivially the leader
        try:
            acquired = await self._redis.set("lock:leader:reconciler", self._replica_id,
                                             nx=True, ex=LEADER_LOCK_TTL)
            if acquired:
                return True
            holder = await self._redis.get("lock:leader:reconciler")
            if holder == self._replica_id:
                await self._redis.expire("lock:leader:reconciler", LEADER_LOCK_TTL)
                return True
            return False
        except Exception:  # noqa: BLE001
            return False

    async def _release_leadership(self) -> None:
        if self._redis is None:
            return
        try:
            if await self._redis.get("lock:leader:reconciler") == self._replica_id:
                await self._redis.delete("lock:leader:reconciler")
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------ the pass
    async def reconcile_once(self) -> dict[str, int]:
        actions = {"readopted": 0, "lost": 0, "finalized": 0, "slots_released": 0}

        stranded = await self._tasks.find({"status": {"$in": [RUNNING, SCHEDULED]}})
        for task in stranded:
            holder = await self._leases.holder(task.task_id)
            if holder:
                continue  # someone is still on it

            session = self._registry.get(task.agent_id) if task.agent_id else None
            if session is not None:
                # The agent is still connected and still running the work; the replica
                # that scheduled it died. Take the lease and let its result arrive.
                await self._leases.acquire(task.task_id)
                actions["readopted"] += 1
                logger.info("re-adopted in-flight task %s on agent %s",
                            task.task_id, task.agent_name,
                            extra={"task_id": task.task_id,
                                   "execution_id": task.execution_id})
                continue

            task.status = LOST
            task.error = task.error or "the replica running this task died and the " \
                                       "agent is no longer connected"
            task.finished_at = time.time()
            await self._tasks.save(task)
            if task.agent_id and task.current_command_id:
                await self._registry.release_slot(task.agent_id,
                                                  task.current_command_id)
                actions["slots_released"] += 1
            actions["lost"] += 1

        # An execution whose tasks are all settled but which never got its terminal write
        # — a crash between "last task done" and "execution finished".
        for execution in await self._executions.find(
                {"status": {"$in": [RUNNING, SCHEDULED, QUEUED]}}):
            if self._engine is not None and execution.execution_id in getattr(
                    self._engine, "_runs", {}):
                continue
            tasks = await self._tasks.list_for_execution(execution.execution_id)
            if not tasks:
                continue
            if any(t.status in {RUNNING, SCHEDULED, QUEUED} for t in tasks):
                continue
            failed = [t for t in tasks if t.status not in SUCCESS_STATUSES]
            execution.status = FAILED if failed else COMPLETED
            execution.execute_status = execution.status
            execution.error = execution.error or (
                failed[0].error if failed else "")
            execution.finished_at = execution.finished_at or time.time()
            await self._executions.save(execution)
            actions["finalized"] += 1
            logger.info("finalized orphaned execution %s as %s",
                        execution.execution_id, execution.status,
                        extra={"execution_id": execution.execution_id})

        # Leaked capacity: a slot held by a command with no non-terminal task behind it.
        for session in self._registry.all():
            live = {t.current_command_id
                    for t in await self._tasks.list_for_agent(
                        session.agent_id, [RUNNING, SCHEDULED])}
            for command_id in list(session.slots):
                if command_id.startswith("sticky:"):
                    continue  # execution-scoped reservation, released by the engine
                if command_id not in live:
                    await self._registry.release_slot(session.agent_id, command_id)
                    actions["slots_released"] += 1

        if any(actions.values()):
            logger.info("reconcile pass: %s", actions)
        return actions
