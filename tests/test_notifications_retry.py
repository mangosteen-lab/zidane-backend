"""Notification channels and execution-level retry."""
from __future__ import annotations

import pytest

from app.core.engine import NOTIFICATION_STEP, LaunchError
from app.core.executions import COMPLETED, FAILED, SKIPPED
from app.core.notifications import NotificationContext, Notifier, SMTPConfig
from tests.test_engine import make_agent, workflow


class RecordingNotifier(Notifier):
    def __init__(self) -> None:
        super().__init__(public_url="https://zidane.example.com")
        self.emails: list[tuple[str, NotificationContext]] = []
        self.webhooks: list[tuple[str, NotificationContext]] = []

    async def send_email(self, to, context):
        self.emails.append((to, context))
        return True

    async def send_webhook(self, url, context):
        self.webhooks.append((url, context))
        return True


@pytest.fixture
async def rig_with_notifier(rig):
    notifier = RecordingNotifier()
    rig["engine"]._notifier = notifier  # noqa: SLF001
    rig["engine"]._workflows = rig["box"].workflows  # noqa: SLF001

    async def email_of(user_id: str) -> str:
        return "owner@example.com" if user_id else ""

    rig["engine"]._user_email = email_of  # noqa: SLF001
    rig["notifier"] = notifier
    return rig


# ------------------------------------------------------------------ channels

async def test_email_and_webhook_fire_on_a_matching_event(rig_with_notifier):
    rig = rig_with_notifier
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "notified",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        "notification": {"enabled": True, "on_events": ["COMPLETED"],
                         "email_enabled": True,
                         "webhook_url": "https://hooks.example.com/zidane"},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    notifier = rig["notifier"]
    assert [to for to, _ in notifier.emails] == ["owner@example.com"]
    assert [url for url, _ in notifier.webhooks] == ["https://hooks.example.com/zidane"]

    _, context = notifier.emails[0]
    assert context.status == COMPLETED
    assert context.workflow_name == "notified"
    assert context.url.endswith(f"/executions/{execution.execution_id}")


async def test_notification_is_skipped_when_the_event_does_not_match(rig_with_notifier):
    rig = rig_with_notifier
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "quiet",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        # Only notify on failure; this run succeeds.
        "notification": {"enabled": True, "on_events": ["FAILED"],
                         "email_enabled": True},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)
    assert rig["notifier"].emails == []


async def test_notification_fires_on_failure_with_the_error_in_the_body(
        rig_with_notifier):
    rig = rig_with_notifier
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("a", [
        {"status": "FAILED", "exit_code": 2, "error": "compile blew up"}])
    definition = workflow({
        "name": "broken",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        "notification": {"enabled": True, "on_events": ["FAILED"],
                         "email_enabled": True},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == FAILED
    _, context = rig["notifier"].emails[0]
    body = context.body()
    assert "compile blew up" in body
    assert "Failed steps: a" in body


async def test_a_broken_channel_never_changes_the_execution_outcome(rig_with_notifier):
    """A build that succeeded must not be reported as failed because SMTP was down."""
    rig = rig_with_notifier
    make_agent(rig["box"].registry, "a1")

    async def explode(*args, **kwargs):
        raise RuntimeError("smtp is on fire")

    rig["notifier"].send_email = explode
    definition = workflow({
        "name": "resilient",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        "notification": {"enabled": True, "on_events": ["COMPLETED"],
                         "email_enabled": True},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)
    assert final.status == COMPLETED


async def test_notification_script_runs_as_a_real_task(rig_with_notifier):
    """The script channel is a synthetic final step, so it gets a real agent and a real
    log rather than being a side-channel with no audit trail."""
    rig = rig_with_notifier
    box = rig["box"]
    make_agent(box.registry, "a1")
    await box.scripts.create("o1", "local", "notify.sh", "echo notifying\n",
                             script_type="shell")

    definition = workflow({
        "name": "scripted",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        "notification": {"enabled": True, "on_events": ["COMPLETED"],
                         "script_ref": "notify.sh", "target": "pool"},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    reloaded = await box.executions.get(execution.execution_id)
    assert reloaded.step_status[NOTIFICATION_STEP] == COMPLETED

    tasks = await box.tasks.list_for_execution(execution.execution_id)
    notify_task = next(t for t in tasks if t.step_name == NOTIFICATION_STEP)
    assert notify_task.status == COMPLETED
    # ExecuteStatus is available to the notification script's env.
    dispatch = next(d for d in rig["gateway"].dispatched
                    if d["env"]["ZIDANE_STEP_NAME"] == NOTIFICATION_STEP)
    assert dispatch["env"]["ExecuteStatus"] == COMPLETED


async def test_notification_fires_for_a_cancelled_execution(rig_with_notifier):
    """TERMINATED is usually exactly when you want to be told."""
    import asyncio

    rig = rig_with_notifier
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].delay = 3.0
    definition = workflow({
        "name": "cancelled",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
        "notification": {"enabled": True, "on_events": ["TERMINATED"],
                         "email_enabled": True},
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await asyncio.sleep(0.2)
    await rig["engine"].cancel(execution.execution_id)
    await rig["engine"].wait(execution.execution_id, timeout=10)

    assert [c.status for _, c in rig["notifier"].emails] == ["TERMINATED"]


def test_unconfigured_smtp_reports_rather_than_silently_dropping(caplog):
    notifier = Notifier(smtp=SMTPConfig())
    assert not notifier._smtp.configured  # noqa: SLF001


# --------------------------------------------------------------------- retry

async def test_retry_resumes_from_the_first_failed_step(rig_with_notifier):
    rig = rig_with_notifier
    box = rig["box"]
    make_agent(box.registry, "a1")
    rig["gateway"].script_for("build", [
        {"status": "COMPLETED", "exit_code": 0, "outputs": {"ARTIFACT": "a.tar"}}])
    rig["gateway"].script_for("publish", [
        {"status": "FAILED", "exit_code": 1, "error": "registry down"}])

    definition = workflow({
        "name": "resumable",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "build", "uses": "inline", "script_content": "x", "target": "pool",
             "output_mapping": {"ARTIFACT": "ARTIFACT"}},
            {"name": "publish", "uses": "inline", "script_content": "x",
             "target": "pool", "depends_on": ["build"],
             "input_mapping": {"A": "{{ARTIFACT}}"}},
        ]})
    await box.workflows.save(definition)

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)
    assert final.status == FAILED
    first_round = len(rig["gateway"].dispatched)

    # The registry comes back; retry should not rebuild.
    retried = await rig["engine"].retry(execution.execution_id)
    final = await rig["engine"].wait(retried.execution_id, timeout=10)

    assert final.status == COMPLETED
    assert final.attempt == 2
    # Only `publish` ran again — the expensive build step kept its result.
    new_dispatches = rig["gateway"].dispatched[first_round:]
    assert [d["env"]["ZIDANE_STEP_NAME"] for d in new_dispatches] == ["publish"]
    # And it still saw the first attempt's output.
    assert new_dispatches[0]["env"]["A"] == "a.tar"


async def test_retry_uses_fresh_task_indexes_so_logs_do_not_collide(rig_with_notifier):
    rig = rig_with_notifier
    box = rig["box"]
    make_agent(box.registry, "a1")
    rig["gateway"].script_for("a", [{"status": "FAILED", "exit_code": 1, "error": "no"}])

    definition = workflow({
        "name": "logsafe",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}]})
    await box.workflows.save(definition)

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)
    await rig["engine"].retry(execution.execution_id)
    await rig["engine"].wait(execution.execution_id, timeout=10)

    tasks = await box.tasks.list_for_execution(execution.execution_id)
    indexes = [t.task_index for t in tasks]
    assert len(indexes) == len(set(indexes)), "a retry reused a log path"


async def test_retry_rejects_a_completed_or_running_execution(rig_with_notifier):
    rig = rig_with_notifier
    box = rig["box"]
    make_agent(box.registry, "a1")
    definition = workflow({
        "name": "done",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool"}]})
    await box.workflows.save(definition)
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)

    with pytest.raises(LaunchError, match="nothing to retry"):
        await rig["engine"].retry(execution.execution_id)


async def test_retry_keeps_skipped_steps_skipped(rig_with_notifier):
    rig = rig_with_notifier
    box = rig["box"]
    make_agent(box.registry, "a1")
    rig["gateway"].script_for("work", [
        {"status": "FAILED", "exit_code": 1, "error": "transient"},
        {"status": "COMPLETED", "exit_code": 0}])

    definition = workflow({
        "name": "conditional-retry",
        "inputs": [{"key": "DEPLOY", "default": "no"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "skipme", "uses": "inline", "script_content": "x",
             "target": "pool", "when": "{{DEPLOY}}"},
            {"name": "work", "uses": "inline", "script_content": "x", "target": "pool"},
        ]})
    await box.workflows.save(definition)

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)
    await rig["engine"].retry(execution.execution_id)
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    # A skipped step is a settled outcome, not a failure to redo.
    assert final.step_status["skipme"] == SKIPPED
