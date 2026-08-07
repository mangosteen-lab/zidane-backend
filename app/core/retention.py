"""Retention: age out task logs and audit rows.

Without this, `ZIDANE_LOG_RETENTION_DAYS` is a setting nobody honours and task logs grow
until the disk does. It runs inside the reconciler's leader-elected pass so exactly one
replica sweeps, on an hourly guard rather than every 15-second tick.

Two rules shape it:

* **Execution history survives its logs.** Deleting a log clears the task's `log_ref` and
  leaves the task and execution records intact — "what ran, when, and did it pass" is
  cheap to keep and is the part people come back for months later. The megabytes of
  stdout are not.
* **Never sweep something still running.** Only executions with a `finished_at` older than
  the cutoff are eligible, so a long build cannot have its log deleted underneath it.

Per-org `settings.log_retention_days` wins over the process default, because retention is
a policy decision a tenant makes, not a deployment constant.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("zidane.retention")

SWEEP_INTERVAL = 3600.0        # at most hourly; the reconciler ticks far more often
MAX_EXECUTIONS_PER_SWEEP = 500  # bound the work so one pass cannot stall the loop

# Marker left on a task whose log has aged out, so the UI can say "expired" rather than
# showing an empty pane — and so the next sweep can tell it apart from a live pointer.
EXPIRED_STORE = "expired"


def _retention_days(settings: Any, key: str, default: int) -> int:
    """Read a retention setting, treating an explicit 0 as "keep forever".

    `settings.get(key) or default` looks equivalent and is not: it swallows a deliberate
    zero and silently applies the default, which would delete data an operator asked to
    keep indefinitely.
    """
    value = (settings or {}).get(key)
    if value is None or value == "":
        return int(default)
    try:
        return int(value)
    except (TypeError, ValueError):
        logger.warning("ignoring unparseable %s=%r; using %s", key, value, default)
        return int(default)


def _has_live_log(task: Any) -> bool:
    ref = task.log_ref or {}
    return bool(ref) and ref.get("store") != EXPIRED_STORE


@dataclass
class SweepResult:
    executions_swept: int = 0
    logs_deleted: int = 0
    audit_deleted: int = 0
    orgs: int = 0
    skipped: bool = False
    at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {"executions_swept": self.executions_swept,
                "logs_deleted": self.logs_deleted,
                "audit_deleted": self.audit_deleted,
                "orgs": self.orgs, "skipped": self.skipped, "at": self.at}

    @property
    def did_work(self) -> bool:
        return bool(self.executions_swept or self.logs_deleted or self.audit_deleted)


class RetentionSweeper:
    def __init__(self, *, orgs: Any, executions: Any, tasks: Any, audit_records: Any,
                 log_store: Any, default_log_days: int = 30,
                 default_audit_days: int = 90, interval: float = SWEEP_INTERVAL):
        self._orgs = orgs
        self._executions = executions
        self._tasks = tasks
        self._audit = audit_records
        self._log_store = log_store
        self._default_log_days = default_log_days
        self._default_audit_days = default_audit_days
        self._interval = interval
        self._last_sweep = 0.0
        self.last_result = SweepResult(skipped=True)

    def due(self, now: float | None = None) -> bool:
        return (now or time.time()) - self._last_sweep >= self._interval

    async def sweep(self, *, force: bool = False,
                    now: float | None = None) -> SweepResult:
        now = now or time.time()
        if not force and not self.due(now):
            return SweepResult(skipped=True)
        self._last_sweep = now

        result = SweepResult(at=now)
        for org in await self._orgs.find({}):
            result.orgs += 1
            await self._sweep_logs(org, now, result)
            await self._sweep_audit(org, now, result)

        self.last_result = result
        if result.did_work:
            logger.info("retention sweep: %s", result.to_dict())
        return result

    # ------------------------------------------------------------------ logs
    async def _sweep_logs(self, org: Any, now: float, result: SweepResult) -> None:
        days = _retention_days(org.settings, "log_retention_days",
                               self._default_log_days)
        if days <= 0:
            return  # 0 means "keep forever", and is a legitimate choice
        cutoff = now - days * 86400

        candidates = [
            execution for execution in await self._executions.find({"org_id": org.org_id})
            # Only finished work: a long build must not lose its log mid-run.
            if execution.finished_at and execution.finished_at < cutoff
        ]
        candidates.sort(key=lambda e: e.finished_at)

        for execution in candidates[:MAX_EXECUTIONS_PER_SWEEP]:
            tasks = await self._tasks.list_for_execution(execution.execution_id)
            if not any(_has_live_log(task) for task in tasks):
                continue  # already swept — the expired marker is not a live pointer
            try:
                await self._log_store.delete_execution(execution.execution_id)
            except Exception as exc:  # noqa: BLE001 - a storage error must not stall
                logger.warning("could not delete logs for %s: %s",
                               execution.execution_id, exc,
                               extra={"execution_id": execution.execution_id})
                continue
            for task in tasks:
                if _has_live_log(task):
                    # The record stays; only the pointer to the bytes goes.
                    task.log_ref = {"store": EXPIRED_STORE, "key": "", "bytes": 0}
                    await self._tasks.save(task)
                    result.logs_deleted += 1
            result.executions_swept += 1

    # ----------------------------------------------------------------- audit
    async def _sweep_audit(self, org: Any, now: float, result: SweepResult) -> None:
        days = _retention_days(org.settings, "audit_retention_days",
                               self._default_audit_days)
        if days <= 0:
            return
        cutoff = now - days * 86400
        removed = await self._audit.delete_many(
            {"org_id": org.org_id, "at": {"$lte": cutoff}})
        result.audit_deleted += removed
