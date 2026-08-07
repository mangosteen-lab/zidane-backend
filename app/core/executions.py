"""Execution and task records.

Vocabulary (docs/design/00 §7): a **workflow** is the definition, an **execution** is one
run of it, a **task** is one step of one execution dispatched to one agent, and a
**command** is the wire-level EXECUTE for one task attempt.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.repository import Repository

QUEUED = "QUEUED"
SCHEDULED = "SCHEDULED"
RUNNING = "RUNNING"
COMPLETED = "COMPLETED"
FAILED = "FAILED"
TERMINATED = "TERMINATED"
SKIPPED = "SKIPPED"
LOST = "LOST"

TERMINAL_STATUSES = {COMPLETED, FAILED, TERMINATED, SKIPPED, LOST}
SUCCESS_STATUSES = {COMPLETED, SKIPPED}


@dataclass
class Attempt:
    attempt: int
    command_id: str
    agent_id: str = ""
    status: str = SCHEDULED
    exit_code: int | None = None
    error: str = ""
    started_at: float = 0.0
    finished_at: float = 0.0


@dataclass
class TaskRecord:
    task_id: str
    org_id: str
    execution_id: str
    step_name: str
    task_index: int
    status: str = QUEUED
    for_each_item: str | None = None
    for_each_index: int | None = None
    selector: dict[str, str] = field(default_factory=dict)
    agent_id: str = ""
    agent_name: str = ""
    attempts: list[Attempt] = field(default_factory=list)
    # What actually ran, post-substitution. `env_keys` only — never env values, so this
    # is safe to expose to the UI and the chat agent even when secrets were bound.
    rendered: dict[str, Any] = field(default_factory=dict)
    outputs: dict[str, str] = field(default_factory=dict)
    progress: int = 0
    progress_text: str = ""
    artifacts: list[dict[str, str]] = field(default_factory=list)
    log_ref: dict[str, Any] = field(default_factory=dict)
    error: str = ""
    queued_at: float = field(default_factory=time.time)
    started_at: float = 0.0
    finished_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def attempt_count(self) -> int:
        return len(self.attempts)

    @property
    def current_command_id(self) -> str:
        return self.attempts[-1].command_id if self.attempts else ""


@dataclass
class ExecutionRecord:
    execution_id: str
    org_id: str
    owner: str
    workflow_id: str
    workflow_name: str
    inputs: dict[str, str] = field(default_factory=dict)
    state: dict[str, str] = field(default_factory=dict)
    status: str = QUEUED
    execute_status: str = ""
    notify_message: str = ""
    trigger: dict[str, Any] = field(default_factory=dict)
    # Sticky targets only: target name -> the agents reserved for the whole execution.
    reservations: dict[str, list[str]] = field(default_factory=dict)
    resolved_refs: dict[str, str] = field(default_factory=dict)
    workflow_snapshot_sha: str = ""
    concurrency_group: str = ""
    step_status: dict[str, str] = field(default_factory=dict)
    error: str = ""
    attempt: int = 1
    queued_at: float = field(default_factory=time.time)
    started_at: float = 0.0
    finished_at: float = 0.0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES


class ExecutionRepository(Repository[ExecutionRecord]):
    collection = "executions"
    key_field = "execution_id"

    def _decode(self, data: dict[str, Any]) -> ExecutionRecord:
        return ExecutionRecord(
            execution_id=data["execution_id"], org_id=data.get("org_id", ""),
            owner=data.get("owner", ""), workflow_id=data.get("workflow_id", ""),
            workflow_name=data.get("workflow_name", ""),
            inputs={str(k): str(v) for k, v in (data.get("inputs") or {}).items()},
            state={str(k): str(v) for k, v in (data.get("state") or {}).items()},
            status=data.get("status", QUEUED),
            execute_status=data.get("execute_status", ""),
            notify_message=data.get("notify_message", ""),
            trigger=dict(data.get("trigger", {})),
            reservations={str(k): list(v)
                          for k, v in (data.get("reservations") or {}).items()},
            resolved_refs=dict(data.get("resolved_refs", {})),
            workflow_snapshot_sha=data.get("workflow_snapshot_sha", ""),
            concurrency_group=data.get("concurrency_group", ""),
            step_status=dict(data.get("step_status", {})),
            error=data.get("error", ""),
            attempt=int(data.get("attempt", 1)),
            queued_at=data.get("queued_at", time.time()),
            started_at=data.get("started_at", 0.0),
            finished_at=data.get("finished_at", 0.0),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, owner: str, workflow_id: str, workflow_name: str,
                     **kwargs: Any) -> ExecutionRecord:
        record = ExecutionRecord(
            execution_id=str(uuid.uuid4()), org_id=org_id, owner=owner,
            workflow_id=workflow_id, workflow_name=workflow_name, **kwargs)
        return await self.save(record)

    async def list_for_org(self, org_id: str, status: str | None = None,
                           workflow_id: str | None = None,
                           limit: int = 50) -> list[ExecutionRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if status:
            query["status"] = status
        if workflow_id:
            query["workflow_id"] = workflow_id
        return await self.find(query, sort_key=lambda e: e.created_at,
                               reverse=True, limit=limit)

    async def active_in_group(self, org_id: str, group: str) -> list[ExecutionRecord]:
        if not group:
            return []
        return await self.find({"org_id": org_id, "concurrency_group": group,
                                "status": {"$in": [QUEUED, SCHEDULED, RUNNING]}})


class TaskRepository(Repository[TaskRecord]):
    collection = "tasks"
    key_field = "task_id"

    def _decode(self, data: dict[str, Any]) -> TaskRecord:
        return TaskRecord(
            task_id=data["task_id"], org_id=data.get("org_id", ""),
            execution_id=data.get("execution_id", ""),
            step_name=data.get("step_name", ""),
            task_index=int(data.get("task_index", 0)),
            status=data.get("status", QUEUED),
            for_each_item=data.get("for_each_item"),
            for_each_index=data.get("for_each_index"),
            selector=dict(data.get("selector", {})),
            agent_id=data.get("agent_id", ""), agent_name=data.get("agent_name", ""),
            attempts=[Attempt(**a) for a in data.get("attempts", [])],
            rendered=dict(data.get("rendered", {})),
            outputs={str(k): str(v) for k, v in (data.get("outputs") or {}).items()},
            progress=int(data.get("progress", 0)),
            progress_text=data.get("progress_text", ""),
            artifacts=[dict(a) for a in data.get("artifacts", [])],
            log_ref=dict(data.get("log_ref", {})),
            error=data.get("error", ""),
            queued_at=data.get("queued_at", time.time()),
            started_at=data.get("started_at", 0.0),
            finished_at=data.get("finished_at", 0.0))

    async def list_for_execution(self, execution_id: str) -> list[TaskRecord]:
        return await self.find({"execution_id": execution_id},
                               sort_key=lambda t: t.task_index)

    async def list_for_agent(self, agent_id: str,
                             statuses: list[str] | None = None) -> list[TaskRecord]:
        query: dict[str, Any] = {"agent_id": agent_id}
        if statuses:
            query["status"] = {"$in": statuses}
        return await self.find(query)
