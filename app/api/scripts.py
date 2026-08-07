from __future__ import annotations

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
from app.core.scripts import (
    IOParam,
    coerce_script_type,
    normalize_script_name,
    script_type_name,
)
from app.dependencies import DEFAULT_HUB_ID, Container

router = APIRouter(tags=["scripts"])


class IOParamModel(BaseModel):
    key: str
    label: str = ""
    default: str = ""
    required: bool = False


class ScriptRequest(BaseModel):
    name: str
    content: str
    script_type: str | int = "shell"
    description: str = ""
    path: str = ""
    inputs: list[IOParamModel] = Field(default_factory=list)
    outputs: list[IOParamModel] = Field(default_factory=list)
    required_labels: dict[str, str] = Field(default_factory=dict)
    default_timeout: int = 1800


class CheckRequest(BaseModel):
    script_type: str | int
    content: str


def _public(record: Any) -> dict[str, Any]:
    data = record.to_dict()
    data["script_type_name"] = script_type_name(record.script_type)
    return data


@router.get("/scripts")
async def list_scripts(principal: Principal = Depends(current_principal),
                       box: Container = Depends(container),
                       hub_id: str | None = None) -> dict[str, Any]:
    records = await box.scripts.list_for_org(principal.org_id, hub_id)
    return {"items": [_public(r) for r in records]}


@router.post("/scripts", status_code=201)
async def create_script(body: ScriptRequest,
                        principal: Principal = Depends(require_operator),
                        box: Container = Depends(container),
                        hub_id: str = DEFAULT_HUB_ID) -> dict[str, Any]:
    await writable_hub(box, principal, hub_id)
    if await box.scripts.get_by_name(principal.org_id, body.name, hub_id):
        raise api_error(409, "script.exists", f"script {body.name!r} already exists")
    record = await box.scripts.create(
        org_id=principal.org_id, hub_id=hub_id, name=body.name, content=body.content,
        script_type=body.script_type, description=body.description,
        path=body.path or body.name,
        inputs=[IOParam(**p.model_dump()) for p in body.inputs],
        outputs=[IOParam(**p.model_dump()) for p in body.outputs],
        required_labels=body.required_labels, default_timeout=body.default_timeout)
    return _public(record)


@router.get("/scripts/{script_id}")
async def get_script(script_id: str, principal: Principal = Depends(current_principal),
                     box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.scripts.get(script_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "script.not_found", "script not found")
    return _public(record)


@router.put("/scripts/{script_id}")
async def update_script(script_id: str, body: ScriptRequest,
                        principal: Principal = Depends(require_operator),
                        box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.scripts.get(script_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "script.not_found", "script not found")
    record.script_type = coerce_script_type(body.script_type)
    record.name = normalize_script_name(body.name, record.script_type)
    record.content = body.content
    record.description = body.description
    record.path = body.path or record.path
    record.inputs = [IOParam(**p.model_dump()) for p in body.inputs]
    record.outputs = [IOParam(**p.model_dump()) for p in body.outputs]
    record.required_labels = body.required_labels
    record.default_timeout = body.default_timeout
    record.dirty = True
    return _public(await box.scripts.save(record))


@router.delete("/scripts/{script_id}")
async def delete_script(script_id: str, principal: Principal = Depends(require_operator),
                        box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.scripts.get(script_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "script.not_found", "script not found")
    await box.scripts.delete(script_id)
    return {"deleted": True}


@router.post("/scripts/check")
async def check_script(body: CheckRequest,
                       _: Principal = Depends(current_principal)) -> dict[str, Any]:
    """Syntax check without saving.

    Python is checked in-process with `compile()`. The other languages need their own
    interpreter and are checked in a sandbox by the skill compiler; reporting
    `checked: false` here is honest rather than pretending a shell script passed.
    """
    script_type = coerce_script_type(body.script_type)
    if script_type_name(script_type) != "python":
        return {"ok": True, "checked": False,
                "message": f"no in-process checker for {script_type_name(script_type)}"}
    try:
        compile(body.content, "<script>", "exec")
    except SyntaxError as exc:
        return {"ok": False, "checked": True, "line": exc.lineno,
                "offset": exc.offset, "message": exc.msg}
    return {"ok": True, "checked": True}
