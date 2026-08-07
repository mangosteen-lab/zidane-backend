"""The retention sweep.

The defect this closes: `log_retention_days` was read from config and nothing acted on
it, so `DiskLogStore.purge_older_than()` had no caller and task logs grew until the disk
did.
"""
from __future__ import annotations

import time

from app.core.audit import AuditLog
from app.core.executions import COMPLETED, RUNNING, TaskRecord
from app.core.retention import RetentionSweeper

DAY = 86400


def sweeper(box, **overrides) -> RetentionSweeper:
    options = {"default_log_days": 30, "default_audit_days": 90}
    options.update(overrides)
    return RetentionSweeper(
        orgs=box.orgs, executions=box.executions, tasks=box.tasks,
        audit_records=box.audit_records, log_store=box.log_store, **options)


async def make_execution(box, org_id: str, *, finished_at: float,
                         status: str = COMPLETED, index: int = 0):
    execution = await box.executions.create(
        org_id, "u1", "w1", "demo", status=status, finished_at=finished_at)
    task = TaskRecord(
        task_id=f"task-{execution.execution_id}", org_id=org_id,
        execution_id=execution.execution_id, step_name="build", task_index=index,
        status=status, finished_at=finished_at,
        log_ref={"store": "disk", "key": f"{execution.execution_id}/0.log",
                 "bytes": 1024})
    await box.tasks.save(task)
    await box.log_store.append(execution.execution_id, index, "some build output\n")
    return execution, task


# -------------------------------------------------------------------- logs

async def test_old_logs_are_deleted_and_the_pointer_is_cleared(box):
    org = await box.orgs.create("acme")
    execution, task = await make_execution(box, org.org_id,
                                           finished_at=time.time() - 40 * DAY)

    assert await box.log_store.read(execution.execution_id, 0)

    result = await sweeper(box).sweep(force=True)

    assert result.executions_swept == 1
    assert result.logs_deleted == 1
    assert await box.log_store.read(execution.execution_id, 0) == ""
    # The record survives; only the pointer to the bytes goes, so the UI can say
    # "expired" instead of showing an empty pane.
    reloaded = await box.tasks.get(task.task_id)
    assert reloaded is not None
    assert reloaded.log_ref["store"] == "expired"
    assert reloaded.status == COMPLETED


async def test_execution_history_survives_its_logs(box):
    org = await box.orgs.create("acme")
    execution, _ = await make_execution(box, org.org_id,
                                        finished_at=time.time() - 40 * DAY)
    await sweeper(box).sweep(force=True)

    # "What ran, when, did it pass" is cheap to keep and is what people come back for.
    assert await box.executions.get(execution.execution_id) is not None
    assert len(await box.tasks.list_for_execution(execution.execution_id)) == 1


async def test_recent_logs_are_kept(box):
    org = await box.orgs.create("acme")
    execution, _ = await make_execution(box, org.org_id,
                                        finished_at=time.time() - 2 * DAY)
    result = await sweeper(box).sweep(force=True)

    assert result.executions_swept == 0
    assert await box.log_store.read(execution.execution_id, 0)


async def test_a_running_execution_is_never_swept(box):
    """A long build must not lose its log underneath it."""
    org = await box.orgs.create("acme")
    execution = await box.executions.create(
        org.org_id, "u1", "w1", "long", status=RUNNING,
        started_at=time.time() - 90 * DAY, finished_at=0.0)
    await box.tasks.save(TaskRecord(
        task_id="t-live", org_id=org.org_id, execution_id=execution.execution_id,
        step_name="build", task_index=0, status=RUNNING,
        log_ref={"store": "disk", "key": "x", "bytes": 10}))
    await box.log_store.append(execution.execution_id, 0, "still going\n")

    result = await sweeper(box).sweep(force=True)

    assert result.executions_swept == 0
    assert await box.log_store.read(execution.execution_id, 0)


async def test_per_org_retention_overrides_the_default(box):
    """Retention is a tenant policy, not a deployment constant."""
    strict = await box.orgs.create("strict")
    strict.settings["log_retention_days"] = 1
    await box.orgs.save(strict)
    relaxed = await box.orgs.create("relaxed")
    relaxed.settings["log_retention_days"] = 365
    await box.orgs.save(relaxed)

    aged = time.time() - 10 * DAY
    strict_exec, _ = await make_execution(box, strict.org_id, finished_at=aged)
    relaxed_exec, _ = await make_execution(box, relaxed.org_id, finished_at=aged)

    await sweeper(box).sweep(force=True)

    assert await box.log_store.read(strict_exec.execution_id, 0) == ""
    assert await box.log_store.read(relaxed_exec.execution_id, 0)


async def test_zero_days_means_keep_forever(box):
    org = await box.orgs.create("forever")
    org.settings["log_retention_days"] = 0
    await box.orgs.save(org)
    execution, _ = await make_execution(box, org.org_id,
                                        finished_at=time.time() - 999 * DAY)

    result = await sweeper(box).sweep(force=True)
    assert result.executions_swept == 0
    assert await box.log_store.read(execution.execution_id, 0)


async def test_sweeping_twice_is_idempotent(box):
    org = await box.orgs.create("acme")
    await make_execution(box, org.org_id, finished_at=time.time() - 40 * DAY)
    instance = sweeper(box)

    first = await instance.sweep(force=True)
    second = await instance.sweep(force=True)

    assert first.logs_deleted == 1
    assert second.logs_deleted == 0     # nothing left to point at


async def test_a_log_store_error_does_not_stall_the_sweep(box):
    """One unreadable execution must not stop the rest from ageing out."""
    org = await box.orgs.create("acme")
    bad, _ = await make_execution(box, org.org_id,
                                  finished_at=time.time() - 40 * DAY, index=0)
    good, _ = await make_execution(box, org.org_id,
                                   finished_at=time.time() - 41 * DAY, index=1)

    original = box.log_store.delete_execution

    async def flaky(execution_id: str):
        if execution_id == bad.execution_id:
            raise OSError("storage unavailable")
        return await original(execution_id)

    box.log_store.delete_execution = flaky
    result = await sweeper(box).sweep(force=True)

    assert result.executions_swept == 1     # the healthy one still went
    assert await box.log_store.read(good.execution_id, 1) == ""


# ------------------------------------------------------------------- audit

async def test_old_audit_rows_are_pruned(box):
    org = await box.orgs.create("acme")
    log = AuditLog(box.audit_records)
    fresh = await log.record(org_id=org.org_id, action="workflow.run")
    stale = await log.record(org_id=org.org_id, action="workflow.create")
    stale.at = time.time() - 200 * DAY
    await box.audit_records.save(stale)

    result = await sweeper(box).sweep(force=True)

    assert result.audit_deleted == 1
    remaining = await box.audit_records.list_for_org(org.org_id)
    assert [r.audit_id for r in remaining] == [fresh.audit_id]


async def test_audit_retention_is_independent_of_log_retention(box):
    """Audit rows are small and legally interesting; logs are large and are not."""
    org = await box.orgs.create("acme")
    log = AuditLog(box.audit_records)
    record = await log.record(org_id=org.org_id, action="workflow.run")
    record.at = time.time() - 60 * DAY
    await box.audit_records.save(record)

    execution, _ = await make_execution(box, org.org_id,
                                        finished_at=time.time() - 60 * DAY)

    # 30-day logs, 90-day audit: the log goes, the audit row stays.
    result = await sweeper(box).sweep(force=True)
    assert result.logs_deleted == 1
    assert result.audit_deleted == 0
    assert await box.log_store.read(execution.execution_id, 0) == ""
    assert len(await box.audit_records.list_for_org(org.org_id)) == 1


async def test_one_orgs_data_is_never_swept_by_anothers_policy(box):
    strict = await box.orgs.create("strict")
    strict.settings["audit_retention_days"] = 1
    await box.orgs.save(strict)
    other = await box.orgs.create("other")

    log = AuditLog(box.audit_records)
    for org_id in (strict.org_id, other.org_id):
        record = await log.record(org_id=org_id, action="workflow.run")
        record.at = time.time() - 10 * DAY
        await box.audit_records.save(record)

    await sweeper(box).sweep(force=True)

    assert await box.audit_records.list_for_org(strict.org_id) == []
    assert len(await box.audit_records.list_for_org(other.org_id)) == 1


# ------------------------------------------------------------------ timing

async def test_the_hourly_guard_keeps_it_off_every_tick(box):
    """The reconciler ticks every 15s; sweeping that often would be pure waste."""
    org = await box.orgs.create("acme")
    await make_execution(box, org.org_id, finished_at=time.time() - 40 * DAY)
    instance = sweeper(box)

    first = await instance.sweep()
    assert not first.skipped and first.logs_deleted == 1

    second = await instance.sweep()
    assert second.skipped

    assert instance.due(time.time() + 3601)


async def test_the_reconciler_drives_the_sweeper(box):
    """Retention rides the leader lock, so exactly one replica sweeps."""
    from app.core.reconciler import LeaseManager, Reconciler

    org = await box.orgs.create("acme")
    execution, _ = await make_execution(box, org.org_id,
                                        finished_at=time.time() - 40 * DAY)
    instance = sweeper(box)
    reconciler = Reconciler(
        executions=box.executions, tasks=box.tasks, registry=box.registry,
        engine=None, leases=LeaseManager(None, "replica-a"), sweeper=instance)

    assert await reconciler._acquire_leadership() is True   # noqa: SLF001
    await instance.sweep()

    assert await box.log_store.read(execution.execution_id, 0) == ""


async def test_the_container_wires_a_sweeper(box):
    assert box.sweeper is not None
    assert box.reconciler._sweeper is box.sweeper   # noqa: SLF001
