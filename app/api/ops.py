"""Operational endpoints: Prometheus metrics and the agent release manifest."""
from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends, Query
from fastapi.responses import PlainTextResponse

from app.api.deps import Principal, api_error, container, current_principal
from app.core.executions import RUNNING, TERMINAL_STATUSES
from app.dependencies import Container

router = APIRouter(tags=["ops"])

_STARTED_AT = time.time()


def _line(name: str, value: Any, labels: dict[str, str] | None = None) -> str:
    if labels:
        rendered = ",".join(f'{k}="{_escape(str(v))}"' for k, v in sorted(labels.items()))
        return f"{name}{{{rendered}}} {value}"
    return f"{name} {value}"


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


@router.get("/metrics", response_class=PlainTextResponse)
async def metrics(principal: Principal = Depends(current_principal),
                  box: Container = Depends(container)) -> str:
    """Prometheus exposition, scoped to the caller's org.

    Authenticated, and every fleet series is filtered to `principal.org_id`: each account
    is its own tenant, and `zidane_agent_slots` carries agent *names*, so an open endpoint
    would list the machines of every other account. Only process-level gauges (up, uptime,
    backing-service connectivity, last retention sweep) are deployment-wide. Scrape it
    with a user token in `X-Zidane-Token`.

    The alert that matters most is `zidane_unschedulable_tasks`: silent starvation is the
    costliest failure mode in a label-matched fleet.
    """
    org_id = principal.org_id
    lines: list[str] = [
        "# HELP zidane_up 1 if the process is serving",
        "# TYPE zidane_up gauge",
        _line("zidane_up", 1),
        "# HELP zidane_uptime_seconds Seconds since process start",
        "# TYPE zidane_uptime_seconds gauge",
        _line("zidane_uptime_seconds", round(time.time() - _STARTED_AT, 1)),
    ]

    sessions = [s for s in box.registry.all() if s.org_id == org_id]
    by_status: dict[str, int] = {}
    for session in sessions:
        by_status[session.status.value] = by_status.get(session.status.value, 0) + 1
    lines += ["# HELP zidane_agents_total Connected agents by status",
              "# TYPE zidane_agents_total gauge"]
    for status, count in sorted(by_status.items()):
        lines.append(_line("zidane_agents_total", count, {"status": status}))
    if not by_status:
        lines.append(_line("zidane_agents_total", 0, {"status": "ONLINE"}))

    lines += ["# HELP zidane_agent_capacity_used_ratio In-flight tasks over capacity",
              "# TYPE zidane_agent_capacity_used_ratio gauge"]
    for session in sessions:
        ratio = session.in_flight / session.capacity if session.capacity else 0.0
        lines.append(_line("zidane_agent_capacity_used_ratio", round(ratio, 3),
                           {"agent": session.name or session.agent_id}))

    lines += ["# HELP zidane_agent_slots Capacity and in-flight slots per agent",
              "# TYPE zidane_agent_slots gauge"]
    for session in sessions:
        label = {"agent": session.name or session.agent_id}
        lines.append(_line("zidane_agent_slots", session.capacity, {**label, "kind": "capacity"}))
        lines.append(_line("zidane_agent_slots", session.in_flight, {**label, "kind": "in_flight"}))

    executions = await box.executions.find({"org_id": org_id})
    exec_counts: dict[str, int] = {}
    for execution in executions:
        exec_counts[execution.status] = exec_counts.get(execution.status, 0) + 1
    lines += ["# HELP zidane_executions_total Executions by status",
              "# TYPE zidane_executions_total gauge"]
    for status, count in sorted(exec_counts.items()):
        lines.append(_line("zidane_executions_total", count, {"status": status}))

    tasks = await box.tasks.find({"org_id": org_id})
    task_counts: dict[str, int] = {}
    unschedulable = 0
    for task in tasks:
        task_counts[task.status] = task_counts.get(task.status, 0) + 1
        if task.status == "FAILED" and "no agent available" in (task.error or ""):
            unschedulable += 1
    lines += ["# HELP zidane_tasks_total Tasks by status",
              "# TYPE zidane_tasks_total gauge"]
    for status, count in sorted(task_counts.items()):
        lines.append(_line("zidane_tasks_total", count, {"status": status}))

    lines += ["# HELP zidane_unschedulable_tasks Tasks that failed with no matching agent",
              "# TYPE zidane_unschedulable_tasks gauge",
              _line("zidane_unschedulable_tasks", unschedulable)]

    running = [t for t in tasks if t.status == RUNNING]
    lines += ["# HELP zidane_tasks_running Currently running tasks",
              "# TYPE zidane_tasks_running gauge",
              _line("zidane_tasks_running", len(running))]

    durations = [t.finished_at - t.started_at for t in tasks
                 if t.status in TERMINAL_STATUSES and t.finished_at and t.started_at]
    if durations:
        lines += ["# HELP zidane_task_duration_seconds_avg Mean terminal task duration",
                  "# TYPE zidane_task_duration_seconds_avg gauge",
                  _line("zidane_task_duration_seconds_avg",
                        round(sum(durations) / len(durations), 3))]

    schedules = await box.schedules.find({"org_id": org_id})
    lines += ["# HELP zidane_schedules_total Schedules by enabled state",
              "# TYPE zidane_schedules_total gauge",
              _line("zidane_schedules_total",
                    sum(1 for s in schedules if s.enabled), {"enabled": "true"}),
              _line("zidane_schedules_total",
                    sum(1 for s in schedules if not s.enabled), {"enabled": "false"})]

    sweep = box.sweeper.last_result
    lines += ["# HELP zidane_retention_last_sweep_timestamp Unix time of the last sweep",
              "# TYPE zidane_retention_last_sweep_timestamp gauge",
              _line("zidane_retention_last_sweep_timestamp",
                    0 if sweep.skipped else round(sweep.at, 0)),
              "# HELP zidane_retention_deleted_total Items removed by the last sweep",
              "# TYPE zidane_retention_deleted_total gauge",
              _line("zidane_retention_deleted_total", sweep.logs_deleted, {"kind": "log"}),
              _line("zidane_retention_deleted_total", sweep.audit_deleted,
                    {"kind": "audit"})]

    status = box.infrastructure.status()
    lines += ["# HELP zidane_backend_service_up Backing service connectivity",
              "# TYPE zidane_backend_service_up gauge"]
    for service, state in status.items():
        value = 1 if (state["connected"] or not state["configured"]) else 0
        lines.append(_line("zidane_backend_service_up", value, {"service": service}))

    return "\n".join(lines) + "\n"


@router.get("/agent-releases/latest")
async def latest_agent_release(channel: str = Query(default="stable"),
                               box: Container = Depends(container)) -> dict[str, Any]:
    """Self-upgrade manifest the agent polls.

    Returns 404 rather than a fabricated entry when no artifact is configured — an agent
    that receives a bogus URL would fail its upgrade and drain itself for nothing.
    """
    settings = box.settings
    if not settings.agent_release_url:
        raise api_error(404, "release.not_configured",
                        "no agent release artifact configured "
                        "(set ZIDANE_AGENT_RELEASE_URL / _VERSION / _SHA256)")
    return {
        "channel": channel,
        "version": settings.agent_release_version,
        "url": settings.agent_release_url,
        "sha256": settings.agent_release_sha256,
    }
