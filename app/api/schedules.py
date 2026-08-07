from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_operator,
    writable_hub,
)
from app.core.schedules import MISFIRE_POLICIES, TriggerSpec, compute_next, preview
from app.dependencies import DEFAULT_HUB_ID, Container

router = APIRouter(tags=["schedules"])


class TriggerModel(BaseModel):
    kind: str = "cron"
    expr: str = ""
    seconds: int = 0
    timezone: str = "UTC"


class ScheduleRequest(BaseModel):
    name: str
    workflow_ref: str
    description: str = ""
    enabled: bool = True
    trigger: TriggerModel = Field(default_factory=TriggerModel)
    inputs: dict[str, str] = Field(default_factory=dict)
    misfire_policy: str = "fire_once"


def _spec(model: TriggerModel) -> TriggerSpec:
    return TriggerSpec(kind=model.kind.lower(), expr=model.expr,
                       seconds=model.seconds, timezone=model.timezone)


def _validate(spec: TriggerSpec) -> None:
    if spec.kind not in {"cron", "interval"}:
        raise api_error(400, "schedule.bad_trigger", "kind must be cron or interval")
    if spec.kind == "interval" and spec.seconds < 1:
        raise api_error(400, "schedule.bad_interval", "seconds must be at least 1")
    if spec.kind == "cron":
        # Reject an unparseable expression now; otherwise it silently never fires, which
        # looks identical to a broken scheduler.
        if not spec.expr or not compute_next(spec, time.time()):
            raise api_error(400, "schedule.bad_cron",
                            f"cron expression {spec.expr!r} could not be evaluated "
                            f"in timezone {spec.timezone!r}")


async def _load(box: Container, schedule_id: str, principal: Principal):
    record = await box.schedules.get(schedule_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "schedule.not_found", "schedule not found")
    return record


@router.get("/schedules")
async def list_schedules(principal: Principal = Depends(current_principal),
                         box: Container = Depends(container),
                         hub_id: str | None = None) -> dict[str, Any]:
    records = await box.schedules.list_for_org(principal.org_id, hub_id)
    return {"items": [r.to_dict() for r in records]}


@router.post("/schedules", status_code=201)
async def create_schedule(body: ScheduleRequest,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container),
                          hub_id: str = DEFAULT_HUB_ID) -> dict[str, Any]:
    await writable_hub(box, principal, hub_id)
    spec = _spec(body.trigger)
    _validate(spec)
    if body.misfire_policy not in MISFIRE_POLICIES:
        raise api_error(400, "schedule.bad_misfire",
                        f"misfire_policy must be one of {MISFIRE_POLICIES}")
    if await box.schedules.get_by_name(principal.org_id, body.name, hub_id):
        raise api_error(409, "schedule.exists", f"schedule {body.name!r} already exists")
    if await box.resolver.try_resolve(principal.org_id, body.workflow_ref,
                                      default_kind="workflow") is None:
        raise api_error(400, "schedule.unknown_workflow",
                        f"workflow {body.workflow_ref!r} did not resolve in any hub")
    record = await box.schedules.create(
        principal.org_id, hub_id, body.name, body.workflow_ref,
        owner=principal.user.user_id, description=body.description,
        enabled=body.enabled, trigger=spec, inputs=body.inputs,
        misfire_policy=body.misfire_policy)
    return record.to_dict()


@router.get("/schedules/{schedule_id}")
async def get_schedule(schedule_id: str,
                       principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)) -> dict[str, Any]:
    return (await _load(box, schedule_id, principal)).to_dict()


@router.patch("/schedules/{schedule_id}")
async def patch_schedule(schedule_id: str, body: ScheduleRequest,
                         principal: Principal = Depends(require_operator),
                         box: Container = Depends(container)) -> dict[str, Any]:
    record = await _load(box, schedule_id, principal)
    spec = _spec(body.trigger)
    _validate(spec)
    record.name = body.name
    record.workflow_ref = body.workflow_ref
    record.description = body.description
    record.enabled = body.enabled
    record.trigger = spec
    record.inputs = body.inputs
    record.misfire_policy = body.misfire_policy
    record.next_fire_at = compute_next(spec, time.time())
    record.dirty = True
    return (await box.schedules.save(record)).to_dict()


@router.post("/schedules/{schedule_id}/enable")
async def enable_schedule(schedule_id: str, enabled: bool = True,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    record = await _load(box, schedule_id, principal)
    record.enabled = enabled
    if enabled:
        # Re-arm from now, so re-enabling does not immediately fire every slot that
        # elapsed while it was off.
        record.next_fire_at = compute_next(record.trigger, time.time())
    await box.schedules.save(record)
    return {"schedule_id": schedule_id, "enabled": enabled,
            "next_fire_at": record.next_fire_at}


@router.get("/schedules/{schedule_id}/preview")
async def preview_schedule(schedule_id: str, count: int = 10,
                           principal: Principal = Depends(current_principal),
                           box: Container = Depends(container)) -> dict[str, Any]:
    record = await _load(box, schedule_id, principal)
    return {"next_fire_times": preview(record.trigger, min(count, 50))}


@router.post("/schedules/{schedule_id}/trigger", status_code=202)
async def trigger_schedule(schedule_id: str,
                           principal: Principal = Depends(require_operator),
                           box: Container = Depends(container)) -> dict[str, Any]:
    """Fire now, out of band. Does not disturb the regular cadence."""
    record = await _load(box, schedule_id, principal)
    resolved = await box.resolver.try_resolve(principal.org_id, record.workflow_ref,
                                              default_kind="workflow")
    if resolved is None:
        raise api_error(404, "schedule.unknown_workflow",
                        f"workflow {record.workflow_ref!r} did not resolve")
    execution = await box.engine.launch(
        resolved.record, dict(record.inputs), owner=principal.user.user_id,
        trigger={"kind": "manual", "schedule_id": schedule_id,
                 "by": principal.user.user_id})
    return {"execution_id": execution.execution_id}


@router.delete("/schedules/{schedule_id}")
async def delete_schedule(schedule_id: str,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    await _load(box, schedule_id, principal)
    await box.schedules.delete(schedule_id)
    return {"deleted": True}
