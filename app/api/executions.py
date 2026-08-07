from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator

from fastapi import APIRouter, Depends, Query
from fastapi.responses import PlainTextResponse, Response

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_operator,
    sse,
)
from app.core.engine import LaunchError
from app.dependencies import Container

router = APIRouter(tags=["executions"])


async def _load_execution(box: Container, execution_id: str, principal: Principal):
    execution = await box.executions.get(execution_id)
    if execution is None or execution.org_id != principal.org_id:
        raise api_error(404, "execution.not_found", "execution not found")
    return execution


async def _load_task(box: Container, task_id: str, principal: Principal):
    task = await box.tasks.get(task_id)
    if task is None or task.org_id != principal.org_id:
        raise api_error(404, "task.not_found", "task not found")
    return task


@router.get("/executions")
async def list_executions(principal: Principal = Depends(current_principal),
                          box: Container = Depends(container),
                          status: str | None = None, workflow_id: str | None = None,
                          limit: int = Query(default=50, le=200)) -> dict[str, Any]:
    records = await box.executions.list_for_org(
        principal.org_id, status=status, workflow_id=workflow_id, limit=limit)
    return {"items": [r.to_dict() for r in records]}


@router.get("/executions/{execution_id}")
async def get_execution(execution_id: str,
                        principal: Principal = Depends(current_principal),
                        box: Container = Depends(container)) -> dict[str, Any]:
    execution = await _load_execution(box, execution_id, principal)
    tasks = await box.tasks.list_for_execution(execution_id)
    return {**execution.to_dict(), "tasks": [t.to_dict() for t in tasks]}


@router.get("/executions/{execution_id}/graph")
async def execution_graph(execution_id: str,
                          principal: Principal = Depends(current_principal),
                          box: Container = Depends(container)) -> dict[str, Any]:
    """Nodes and edges with live status, for the execution canvas."""
    execution = await _load_execution(box, execution_id, principal)
    workflow = await box.workflows.get(execution.workflow_id)
    tasks = await box.tasks.list_for_execution(execution_id)
    by_step: dict[str, list[dict[str, Any]]] = {}
    for task in tasks:
        by_step.setdefault(task.step_name, []).append(
            {"task_id": task.task_id, "status": task.status, "agent": task.agent_name,
             "progress": task.progress, "item": task.for_each_item})
    nodes = [{"id": name, "status": status, "tasks": by_step.get(name, [])}
             for name, status in execution.step_status.items()]
    edges = []
    if workflow is not None:
        edges = [{"from": dependency, "to": step.name}
                 for step in workflow.steps for dependency in step.depends_on]
    return {"execution_id": execution_id, "status": execution.status,
            "nodes": nodes, "edges": edges}


@router.post("/executions/{execution_id}/cancel")
async def cancel_execution(execution_id: str,
                           principal: Principal = Depends(require_operator),
                           box: Container = Depends(container)) -> dict[str, Any]:
    await _load_execution(box, execution_id, principal)
    cancelled = await box.engine.cancel(execution_id)
    if not cancelled:
        raise api_error(409, "execution.terminal", "execution already finished")
    return {"cancelled": True}


@router.post("/executions/{execution_id}/retry", status_code=202)
async def retry_execution(execution_id: str,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    """Resume from the first non-terminal step; completed steps keep their outputs."""
    await _load_execution(box, execution_id, principal)
    try:
        execution = await box.engine.retry(execution_id)
    except LaunchError as exc:
        raise api_error(409, "execution.not_retryable", str(exc)) from exc
    return {"execution_id": execution.execution_id, "attempt": execution.attempt}


@router.get("/executions/{execution_id}/events")
async def execution_events(execution_id: str,
                           principal: Principal = Depends(current_principal),
                           box: Container = Depends(container)):
    """Live status/state transitions for one execution."""
    execution = await _load_execution(box, execution_id, principal)

    async def source() -> AsyncIterator[dict[str, Any]]:
        queue = box.engine.subscribe_execution(execution_id)
        try:
            # Prime the stream so a late subscriber immediately sees current state
            # instead of an empty pane until the next transition.
            yield {"type": "execution", "status": execution.status,
                   "state": dict(execution.state),
                   "step_status": dict(execution.step_status)}
            if execution.terminal:
                return
            while True:
                event = await queue.get()
                yield event
                if event.get("type") == "end":
                    return
        finally:
            box.engine.unsubscribe_execution(execution_id, queue)

    return sse(source())


@router.get("/tasks/{task_id}")
async def get_task(task_id: str, principal: Principal = Depends(current_principal),
                   box: Container = Depends(container)) -> dict[str, Any]:
    task = await _load_task(box, task_id, principal)
    return task.to_dict()


@router.get("/tasks/{task_id}/log", response_class=PlainTextResponse)
async def task_log(task_id: str, principal: Principal = Depends(current_principal),
                   box: Container = Depends(container),
                   offset: int = 0, limit: int | None = None,
                   tail: int | None = None) -> str:
    task = await _load_task(box, task_id, principal)
    if tail:
        return await box.log_store.tail(task.execution_id, task.task_index, tail)
    return await box.log_store.read(task.execution_id, task.task_index, offset, limit)


@router.get("/tasks/{task_id}/log/search")
async def search_task_log(task_id: str, pattern: str,
                          principal: Principal = Depends(current_principal),
                          box: Container = Depends(container),
                          context: int = 3) -> dict[str, Any]:
    """Server-side grep — the triage primitive. Nothing should ever need to pull a whole
    log to find an error."""
    task = await _load_task(box, task_id, principal)
    try:
        matches = await box.log_store.search(task.execution_id, task.task_index,
                                             pattern, context=context)
    except ValueError as exc:
        raise api_error(400, "log.bad_pattern", str(exc)) from exc
    return {"matches": [m.to_dict() for m in matches], "count": len(matches)}


@router.get("/tasks/{task_id}/log/stream")
async def stream_task_log(task_id: str,
                          principal: Principal = Depends(current_principal),
                          box: Container = Depends(container)):
    task = await _load_task(box, task_id, principal)

    async def source() -> AsyncIterator[dict[str, Any]]:
        queue = box.broadcaster.subscribe(task.task_id)
        try:
            existing = await box.log_store.read(task.execution_id, task.task_index)
            if existing:
                yield {"type": "backfill", "data": existing}
            if task.status in {"COMPLETED", "FAILED", "TERMINATED", "SKIPPED", "LOST"}:
                yield {"type": "end"}
                return
            while True:
                event = await asyncio.wait_for(queue.get(), timeout=3600)
                yield event
                if event.get("type") == "end":
                    return
        finally:
            box.broadcaster.unsubscribe(task.task_id, queue)

    return sse(source())


@router.get("/tasks/{task_id}/artifacts")
async def task_artifacts(task_id: str,
                         principal: Principal = Depends(current_principal),
                         box: Container = Depends(container)) -> dict[str, Any]:
    """Files the script registered with `@zidane:artifact`.

    Paths are reported as the agent saw them; Zidane records the reference rather than
    copying the bytes, so nothing here implies the file still exists on that host.
    """
    task = await _load_task(box, task_id, principal)
    return {"task_id": task_id, "agent_id": task.agent_id,
            "agent_name": task.agent_name, "artifacts": task.artifacts}


@router.get("/tasks/{task_id}/log/download")
async def download_task_log(task_id: str,
                            principal: Principal = Depends(current_principal),
                            box: Container = Depends(container)) -> Response:
    task = await _load_task(box, task_id, principal)
    content = await box.log_store.read(task.execution_id, task.task_index)
    filename = f"{task.step_name or 'task'}-{task.task_index}.log"
    return Response(
        content=content, media_type="text/plain; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'})
