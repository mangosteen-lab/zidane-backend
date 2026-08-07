from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends, Query

from app.api.deps import Principal, container, require_admin
from app.dependencies import Container

router = APIRouter(tags=["audit"])


@router.get("/audit")
async def list_audit(principal: Principal = Depends(require_admin),
                     box: Container = Depends(container),
                     action: str | None = None,
                     actor_id: str | None = None,
                     target_id: str | None = None,
                     hours: int | None = Query(default=None, le=24 * 365),
                     limit: int = Query(default=100, le=1000)) -> dict[str, Any]:
    """Read the audit trail.

    Admin-only: it names who did what, and in aggregate that is more revealing than any
    single resource it describes.
    """
    since = time.time() - hours * 3600 if hours else None
    records = await box.audit_records.list_for_org(
        principal.org_id, action=action, actor_id=actor_id,
        target_id=target_id, since=since, limit=limit)
    return {"items": [r.to_dict() for r in records], "count": len(records)}


@router.get("/audit/actions")
async def audit_actions(principal: Principal = Depends(require_admin),
                        box: Container = Depends(container),
                        hours: int = Query(default=24, le=24 * 90)) -> dict[str, Any]:
    """Action counts over a window — the shape of what has been happening."""
    records = await box.audit_records.list_for_org(
        principal.org_id, since=time.time() - hours * 3600, limit=5000)
    counts: dict[str, int] = {}
    actors: dict[str, int] = {}
    failures = 0
    for record in records:
        counts[record.action] = counts.get(record.action, 0) + 1
        label = record.actor_label or record.actor_id or record.actor_kind
        actors[label] = actors.get(label, 0) + 1
        if record.outcome != "ok":
            failures += 1
    return {
        "window_hours": hours,
        "total": len(records),
        "failures": failures,
        "by_action": dict(sorted(counts.items(), key=lambda kv: -kv[1])),
        "by_actor": dict(sorted(actors.items(), key=lambda kv: -kv[1])),
    }
