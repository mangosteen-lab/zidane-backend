from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_admin,
    require_operator,
    writable_hub,
)
from app.core.config_maps import ConfigEntry
from app.dependencies import DEFAULT_HUB_ID, Container

router = APIRouter(tags=["config-maps"])


class EntryModel(BaseModel):
    key: str
    value: str = ""
    sensitive: bool = False


class ConfigMapRequest(BaseModel):
    name: str
    description: str = ""
    entries: list[EntryModel] = Field(default_factory=list)


def _entries(models: list[EntryModel]) -> list[ConfigEntry]:
    return [ConfigEntry(key=m.key, value=m.value, sensitive=m.sensitive) for m in models]


@router.get("/config-maps")
async def list_config_maps(principal: Principal = Depends(current_principal),
                           box: Container = Depends(container)) -> dict[str, Any]:
    records = await box.config_maps.list_for_org(principal.org_id)
    # public_dict() masks every sensitive value — for every role, without exception.
    return {"items": [r.public_dict() for r in records]}


@router.post("/config-maps", status_code=201)
async def create_config_map(body: ConfigMapRequest,
                            principal: Principal = Depends(require_admin),
                            box: Container = Depends(container),
                            hub_id: str = DEFAULT_HUB_ID) -> dict[str, Any]:
    await writable_hub(box, principal, hub_id)
    if await box.config_maps.get_by_name(principal.org_id, body.name, hub_id):
        raise api_error(409, "config_map.exists",
                        f"config-map {body.name!r} already exists")
    record = await box.config_maps.create(
        principal.org_id, hub_id, body.name, _entries(body.entries), body.description)
    return record.public_dict()


@router.get("/config-maps/{config_map_id}")
async def get_config_map(config_map_id: str,
                         principal: Principal = Depends(current_principal),
                         box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.config_maps.get(config_map_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "config_map.not_found", "config-map not found")
    return record.public_dict()


@router.put("/config-maps/{config_map_id}")
async def update_config_map(config_map_id: str, body: ConfigMapRequest,
                            principal: Principal = Depends(require_admin),
                            box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.config_maps.get(config_map_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "config_map.not_found", "config-map not found")
    # A blank value for an existing sensitive key means "unchanged" — that is what lets
    # the UI round-trip a form without wiping every credential it could not display.
    updated = await box.config_maps.update(
        config_map_id, body.name, _entries(body.entries), body.description)
    return updated.public_dict()


@router.delete("/config-maps/{config_map_id}")
async def delete_config_map(config_map_id: str,
                            principal: Principal = Depends(require_operator),
                            box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.config_maps.get(config_map_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "config_map.not_found", "config-map not found")
    await box.config_maps.delete(config_map_id)
    return {"deleted": True}
