from __future__ import annotations

from typing import Any

import yaml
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
from app.core.engine import LaunchError
from app.core.validation import Issue, validate_workflow
from app.core.workflows import WorkflowRecord
from app.dependencies import DEFAULT_HUB_ID, Container

router = APIRouter(tags=["workflows"])


class RunRequest(BaseModel):
    inputs: dict[str, str] = Field(default_factory=dict)


class ValidateRequest(BaseModel):
    workflow: dict[str, Any] | None = None
    yaml_source: str | None = None


async def _validation_context(box: Container, workflow: WorkflowRecord) -> dict[str, Any]:
    """Resolve each step's resource through the hub resolver so validation sees the
    labels it requires, and collect the fleet's label sets for the no-match warning."""
    resource_labels: dict[str, dict[str, str]] = {}
    known_refs: set[str] = set()
    ambiguous: list[tuple[str, str, list[str]]] = []
    for step in workflow.steps:
        if step.ref_kind == "inline":
            known_refs.add(step.uses or "inline")
            continue
        resolved = await box.resolver.try_resolve(
            workflow.org_id, step.uses, default_kind=step.ref_kind)
        if resolved is not None:
            known_refs.add(step.uses)
            resource_labels[step.name] = getattr(resolved.record, "required_labels", {})
            if resolved.ambiguous_in:
                ambiguous.append((step.name, step.uses, resolved.ambiguous_in))
    agents = await box.agents.list_for_org(workflow.org_id)
    return {"resource_labels": resource_labels, "known_refs": known_refs,
            "agent_labels": [a.labels for a in agents], "_ambiguous": ambiguous}


async def _validate(box: Container, workflow: WorkflowRecord) -> dict[str, Any]:
    context = await _validation_context(box, workflow)
    ambiguous = context.pop("_ambiguous")
    result = validate_workflow(workflow, **context)
    for step_name, ref, hubs in ambiguous:
        # Resolution still succeeds (lowest priority wins), but hiding the shadowing is
        # how a workflow silently starts running a different hub's script.
        result.warnings.append(Issue(
            code="ref.ambiguous", step=step_name,
            message=(f"{ref!r} exists in {len(hubs)} hubs ({', '.join(hubs)}); "
                     f"qualify it as {hubs[0]}/{ref.split(':')[-1]}"),
            details={"ref": ref, "hubs": hubs}))
    return result.to_dict()


@router.get("/workflows")
async def list_workflows(principal: Principal = Depends(current_principal),
                         box: Container = Depends(container),
                         hub_id: str | None = None) -> dict[str, Any]:
    records = await box.workflows.list_for_org(principal.org_id, hub_id)
    return {"items": [r.to_dict() for r in records]}


@router.post("/workflows", status_code=201)
async def create_workflow(body: dict[str, Any],
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container),
                          hub_id: str = DEFAULT_HUB_ID) -> dict[str, Any]:
    await writable_hub(box, principal, hub_id)
    name = str(body.get("name", "")).strip()
    if not name:
        raise api_error(400, "workflow.no_name", "workflow name is required")
    if await box.workflows.get_by_name(principal.org_id, name, hub_id):
        raise api_error(409, "workflow.exists", f"workflow {name!r} already exists")
    record = await box.workflows.create_from_dict(principal.org_id, hub_id, body)
    return {**record.to_dict(), "validation": await _validate(box, record)}


@router.get("/workflows/{workflow_id}")
async def get_workflow(workflow_id: str, principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.workflows.get(workflow_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "workflow.not_found", "workflow not found")
    return record.to_dict()


@router.put("/workflows/{workflow_id}")
async def update_workflow(workflow_id: str, body: dict[str, Any],
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    existing = await box.workflows.get(workflow_id)
    if existing is None or existing.org_id != principal.org_id:
        raise api_error(404, "workflow.not_found", "workflow not found")
    record = await box.workflows.update_from_dict(workflow_id, body)
    return {**record.to_dict(), "validation": await _validate(box, record)}


@router.delete("/workflows/{workflow_id}")
async def delete_workflow(workflow_id: str,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.workflows.get(workflow_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "workflow.not_found", "workflow not found")
    await box.workflows.delete(workflow_id)
    return {"deleted": True}


@router.post("/workflows/validate")
async def validate(body: ValidateRequest,
                   principal: Principal = Depends(current_principal),
                   box: Container = Depends(container)) -> dict[str, Any]:
    """The single validation contract shared by the UI, the API and the chat agent."""
    payload = body.workflow
    if payload is None and body.yaml_source:
        try:
            payload = yaml.safe_load(body.yaml_source)
        except yaml.YAMLError as exc:
            raise api_error(400, "workflow.bad_yaml", str(exc)) from exc
    if not isinstance(payload, dict):
        raise api_error(400, "workflow.bad_body",
                        "provide either `workflow` or `yaml_source`")
    record = box.workflows._decode(  # noqa: SLF001 - decode without persisting
        {**payload, "workflow_id": "draft", "org_id": principal.org_id,
         "hub_id": DEFAULT_HUB_ID})
    return await _validate(box, record)


@router.post("/workflows/{workflow_id}/run", status_code=202)
async def run_workflow(workflow_id: str, body: RunRequest,
                       principal: Principal = Depends(require_operator),
                       box: Container = Depends(container)) -> dict[str, Any]:
    workflow = await box.workflows.get(workflow_id)
    if workflow is None or workflow.org_id != principal.org_id:
        raise api_error(404, "workflow.not_found", "workflow not found")
    try:
        execution = await box.engine.launch(
            workflow, body.inputs, owner=principal.user.user_id,
            trigger={"kind": "manual", "by": principal.user.user_id})
    except LaunchError as exc:
        raise api_error(400, "workflow.launch_failed", str(exc),
                        details=exc.details) from exc
    return {"execution_id": execution.execution_id, "status": execution.status}
