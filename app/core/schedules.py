"""Schedules — cron/interval triggers that launch workflows — and the tick loop.

The loop ships alongside the records deliberately. Storing an imported schedule without
running it would be a silent no-op: a user imports a hub, sees their nightly job listed,
and nothing ever fires. That is worse than not supporting schedules at all.
"""
from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from app.core.repository import Repository

logger = logging.getLogger("zidane.schedules")

MISFIRE_POLICIES = ("fire_once", "skip")
TICK_INTERVAL = 5.0


@dataclass
class TriggerSpec:
    kind: str = "cron"              # cron | interval
    expr: str = ""                  # cron expression
    seconds: int = 0                # interval period
    timezone: str = "UTC"


@dataclass
class ScheduleRecord:
    schedule_id: str
    org_id: str
    hub_id: str
    name: str
    workflow_ref: str
    owner: str = ""
    description: str = ""
    enabled: bool = True
    trigger: TriggerSpec = field(default_factory=TriggerSpec)
    inputs: dict[str, str] = field(default_factory=dict)
    misfire_policy: str = "fire_once"
    next_fire_at: float = 0.0
    last_fire_at: float = 0.0
    last_execution_id: str = ""
    last_error: str = ""
    source_filename: str = ""
    content_sha: str = ""
    dirty: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def compute_next(trigger: TriggerSpec, after: float) -> float:
    """Next fire time strictly after `after`, or 0.0 if the trigger cannot be evaluated."""
    if trigger.kind == "interval":
        period = max(1, int(trigger.seconds or 0))
        return after + period
    if trigger.kind != "cron" or not trigger.expr:
        return 0.0
    try:
        from zoneinfo import ZoneInfo

        from croniter import croniter

        tz = ZoneInfo(trigger.timezone or "UTC")
        base = datetime.fromtimestamp(after, tz=tz)
        return croniter(trigger.expr, base).get_next(datetime).timestamp()
    except ImportError:  # pragma: no cover - croniter is a declared dependency
        logger.error("croniter is not installed; cron schedules cannot fire")
        return 0.0
    except Exception as exc:  # noqa: BLE001 - a bad expression must not kill the loop
        logger.warning("invalid cron %r (%s): %s", trigger.expr, trigger.timezone, exc)
        return 0.0


def preview(trigger: TriggerSpec, count: int = 10, after: float | None = None
            ) -> list[float]:
    moment = after if after is not None else time.time()
    times: list[float] = []
    for _ in range(count):
        moment = compute_next(trigger, moment)
        if not moment:
            break
        times.append(moment)
    return times


class ScheduleRepository(Repository[ScheduleRecord]):
    collection = "schedules"
    key_field = "schedule_id"

    def _decode(self, data: dict[str, Any]) -> ScheduleRecord:
        raw = data.get("trigger") or {}
        return ScheduleRecord(
            schedule_id=data["schedule_id"], org_id=data.get("org_id", ""),
            hub_id=data.get("hub_id", ""), name=data.get("name", ""),
            workflow_ref=data.get("workflow_ref", ""), owner=data.get("owner", ""),
            description=data.get("description", ""),
            enabled=bool(data.get("enabled", True)),
            trigger=TriggerSpec(
                kind=str(raw.get("kind", "cron")).lower(),
                expr=str(raw.get("expr", "")),
                seconds=int(raw.get("seconds", 0) or 0),
                timezone=str(raw.get("timezone", "UTC"))),
            inputs={str(k): str(v) for k, v in (data.get("inputs") or {}).items()},
            misfire_policy=data.get("misfire_policy", "fire_once"),
            next_fire_at=data.get("next_fire_at", 0.0),
            last_fire_at=data.get("last_fire_at", 0.0),
            last_execution_id=data.get("last_execution_id", ""),
            last_error=data.get("last_error", ""),
            source_filename=data.get("source_filename", ""),
            content_sha=data.get("content_sha", ""),
            dirty=bool(data.get("dirty", False)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, hub_id: str, name: str, workflow_ref: str,
                     **kwargs: Any) -> ScheduleRecord:
        record = ScheduleRecord(schedule_id=str(uuid.uuid4()), org_id=org_id,
                                hub_id=hub_id, name=name, workflow_ref=workflow_ref,
                                **kwargs)
        if not record.next_fire_at:
            record.next_fire_at = compute_next(record.trigger, time.time())
        return await self.save(record)

    async def get_by_name(self, org_id: str, name: str,
                          hub_id: str | None = None) -> ScheduleRecord | None:
        query: dict[str, Any] = {"org_id": org_id, "name": name}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find_one(query)

    async def list_for_org(self, org_id: str,
                           hub_id: str | None = None) -> list[ScheduleRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find(query, sort_key=lambda s: s.name.lower())

    async def due(self, now: float) -> list[ScheduleRecord]:
        return await self.find({"enabled": True, "next_fire_at": {"$lte": now}})


class SchedulerService:
    """Ticks every few seconds and launches whatever is due.

    Single-replica today. The multi-replica version takes a Redis leader lock around the
    same loop (docs/design/03-scheduling.md §7); the CAS-before-launch ordering below is
    already what makes a leader crash cost at most one *missed* run rather than a
    duplicate one.
    """

    def __init__(self, schedules: ScheduleRepository, workflows: Any, engine: Any,
                 resolver: Any = None, tick: float = TICK_INTERVAL):
        self._schedules = schedules
        self._workflows = workflows
        self._engine = engine
        self._resolver = resolver
        self._tick = tick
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

    async def _loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self._tick)
                await self.tick_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - the loop must never die
                logger.exception("scheduler tick failed")

    async def tick_once(self, now: float | None = None) -> list[str]:
        """Fire everything due. Returns the execution ids launched."""
        now = now if now is not None else time.time()
        launched: list[str] = []
        for schedule in await self._schedules.due(now):
            missed = self._missed_count(schedule, now)
            # Claim the fire by advancing next_fire_at *before* launching: a crash in
            # between then costs one missed run, never a duplicate.
            schedule.next_fire_at = compute_next(schedule.trigger, now)
            schedule.last_fire_at = now
            await self._schedules.save(schedule)

            if missed > 1 and schedule.misfire_policy == "skip":
                logger.info("skipping %d missed fire(s) for %s", missed, schedule.name)
                continue
            execution_id = await self._launch(schedule)
            if execution_id:
                launched.append(execution_id)
        return launched

    def _missed_count(self, schedule: ScheduleRecord, now: float) -> int:
        """How many slots elapsed while we were not running."""
        if not schedule.next_fire_at:
            return 1
        count, moment = 0, schedule.next_fire_at
        while moment and moment <= now and count < 1000:
            count += 1
            moment = compute_next(schedule.trigger, moment)
        return count

    async def _launch(self, schedule: ScheduleRecord) -> str:
        try:
            workflow = await self._resolve_workflow(schedule)
            if workflow is None:
                raise LookupError(f"workflow {schedule.workflow_ref!r} not found")
            execution = await self._engine.launch(
                workflow, dict(schedule.inputs), owner=schedule.owner,
                trigger={"kind": "schedule", "schedule_id": schedule.schedule_id,
                         "name": schedule.name})
            schedule.last_execution_id = execution.execution_id
            schedule.last_error = ""
            await self._schedules.save(schedule)
            logger.info("schedule %s launched execution %s", schedule.name,
                        execution.execution_id,
                        extra={"org_id": schedule.org_id,
                               "execution_id": execution.execution_id})
            return execution.execution_id
        except Exception as exc:  # noqa: BLE001 - one bad schedule must not stop the rest
            logger.warning("schedule %s failed to launch: %s", schedule.name, exc)
            schedule.last_error = str(exc)
            await self._schedules.save(schedule)
            return ""

    async def _resolve_workflow(self, schedule: ScheduleRecord) -> Any:
        if self._resolver is not None:
            resolved = await self._resolver.try_resolve(
                schedule.org_id, schedule.workflow_ref, default_kind="workflow")
            if resolved is not None:
                return resolved.record
        name = schedule.workflow_ref.rsplit("/", 1)[-1]
        return await self._workflows.get_by_name(schedule.org_id, name)
