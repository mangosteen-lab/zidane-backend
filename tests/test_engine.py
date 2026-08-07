"""Engine tests driven by a fake gateway that stands in for the agent fleet.

The fake speaks the same COMMAND_DONE / LOG_CHUNK shapes as the real protocol, so these
exercise the engine's scheduling, binding and retry logic without a socket. The gateway,
`rig` fixture and helpers live in conftest.py because the notification/retry suite uses
them too.
"""
from __future__ import annotations

import asyncio

import pytest

from app.core.engine import LaunchError
from app.core.executions import COMPLETED, FAILED, SKIPPED
from tests.conftest import make_agent, workflow


async def test_two_step_workflow_passes_state_between_steps(rig):
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("build", [
        {"status": "COMPLETED", "exit_code": 0,
         "outputs": {"ARTIFACT_URL": "https://example/a.tar"}}])

    definition = workflow({
        "name": "two-step",
        "inputs": [{"key": "BRANCH", "default": "main"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "build", "uses": "inline", "script_content": "echo build",
             "target": "pool", "input_mapping": {"BRANCH": "{{BRANCH}}"},
             "output_mapping": {"ARTIFACT_URL": "ARTIFACT_URL"}},
            {"name": "test", "uses": "inline", "script_content": "echo test",
             "target": "pool", "depends_on": ["build"],
             "input_mapping": {"ARTIFACT": "{{ARTIFACT_URL}}"}},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    assert final.state["ARTIFACT_URL"] == "https://example/a.tar"
    # The consumer really received the producer's value after substitution.
    test_dispatch = next(d for d in rig["gateway"].dispatched
                         if d["env"]["ZIDANE_STEP_NAME"] == "test")
    assert test_dispatch["env"]["ARTIFACT"] == "https://example/a.tar"


async def test_independent_steps_run_concurrently_on_different_agents(rig):
    make_agent(rig["box"].registry, "a1", capacity=1)
    make_agent(rig["box"].registry, "a2", capacity=1)
    rig["gateway"].delay = 0.15

    definition = workflow({
        "name": "fan",
        "targets": [{"name": "pool", "selector": {"os": "linux"}, "count": 2}],
        "steps": [
            {"name": "seed", "uses": "inline", "script_content": "x", "target": "pool"},
            {"name": "left", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["seed"]},
            {"name": "right", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["seed"]},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    # left and right have no dependency on each other, so they overlapped.
    assert rig["gateway"].max_concurrent == 2
    agents = {d["agent_id"] for d in rig["gateway"].dispatched
              if d["env"]["ZIDANE_STEP_NAME"] in {"left", "right"}}
    assert agents == {"a1", "a2"}


async def test_capacity_bounds_concurrency_on_one_agent(rig):
    """Slot-based capacity (D1): a capacity-2 agent runs at most two tasks at a time."""
    make_agent(rig["box"].registry, "solo", capacity=2)
    rig["gateway"].delay = 0.1

    definition = workflow({
        "name": "fan-out",
        "inputs": [{"key": "ITEMS", "default": "a,b,c,d,e"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}, "count": 10}],
        "steps": [
            {"name": "work", "uses": "inline", "script_content": "x", "target": "pool",
             "for_each": "{{ITEMS}}", "input_mapping": {"I": "{{ITEM}}"}},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=15)

    assert final.status == COMPLETED
    assert len(rig["gateway"].dispatched) == 5
    assert rig["gateway"].max_concurrent <= 2


async def test_for_each_expands_lazily_over_an_upstream_step_output(rig):
    """modric expands for_each up front, so it only works on workflow inputs. Zidane
    expands when the step becomes ready, so a producer step can supply the list."""
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("discover", [
        {"status": "COMPLETED", "exit_code": 0, "outputs": {"SUITES": "unit,api,ui"}}])

    definition = workflow({
        "name": "lazy",
        "targets": [{"name": "pool", "selector": {"os": "linux"}, "count": 3}],
        "steps": [
            {"name": "discover", "uses": "inline", "script_content": "x",
             "target": "pool", "output_mapping": {"SUITES": "SUITES"}},
            {"name": "run", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["discover"], "for_each": "{{SUITES}}",
             "input_mapping": {"SUITE": "{{ITEM}}"}},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    suites = sorted(d["env"]["SUITE"] for d in rig["gateway"].dispatched
                    if d["env"]["ZIDANE_STEP_NAME"] == "run")
    assert suites == ["api", "ui", "unit"]


async def test_falsy_condition_skips_the_step_and_satisfies_dependents(rig):
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "conditional",
        "inputs": [{"key": "DEPLOY", "default": "no"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "deploy", "uses": "inline", "script_content": "x", "target": "pool",
             "when": "{{DEPLOY}}"},
            {"name": "after", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["deploy"]},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    assert final.step_status["deploy"] == SKIPPED
    assert final.step_status["after"] == COMPLETED


async def test_failure_stops_the_run_and_leaves_downstream_unrun(rig):
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("build", [
        {"status": "FAILED", "exit_code": 1, "error": "compile error"}])

    definition = workflow({
        "name": "failing",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "build", "uses": "inline", "script_content": "x", "target": "pool"},
            {"name": "publish", "uses": "inline", "script_content": "x",
             "target": "pool", "depends_on": ["build"]},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == FAILED
    assert final.step_status["build"] == FAILED
    assert final.step_status["publish"] == SKIPPED
    assert "publish" not in [d["env"]["ZIDANE_STEP_NAME"]
                             for d in rig["gateway"].dispatched]


async def test_retry_reruns_a_failed_step_under_a_new_command_id(rig):
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("flaky", [
        {"status": "FAILED", "exit_code": 1, "error": "transient"},
        {"status": "COMPLETED", "exit_code": 0},
    ])

    definition = workflow({
        "name": "retrying",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "flaky", "uses": "inline", "script_content": "x", "target": "pool",
             "retry": {"max_attempts": 2, "backoff_seconds": 0, "on": ["FAILED"]}},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    tasks = await rig["box"].tasks.list_for_execution(execution.execution_id)
    assert len(tasks[0].attempts) == 2
    # Each attempt is its own command, which is what keeps result routing unambiguous.
    assert tasks[0].attempts[0].command_id != tasks[0].attempts[1].command_id


async def test_continue_on_error_lets_dependents_run(rig):
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].script_for("optional", [
        {"status": "FAILED", "exit_code": 1, "error": "nope"}])

    definition = workflow({
        "name": "tolerant",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [
            {"name": "optional", "uses": "inline", "script_content": "x",
             "target": "pool", "continue_on_error": True},
            {"name": "after", "uses": "inline", "script_content": "x", "target": "pool",
             "depends_on": ["optional"]},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.step_status["optional"] == FAILED
    assert final.step_status["after"] == COMPLETED


async def test_sticky_target_pins_every_step_to_one_agent(rig):
    make_agent(rig["box"].registry, "a1", capacity=4)
    make_agent(rig["box"].registry, "a2", capacity=4)

    definition = workflow({
        "name": "sticky",
        "targets": [{"name": "builder", "selector": {"os": "linux"},
                     "sticky": True, "count": 1}],
        "steps": [
            {"name": "one", "uses": "inline", "script_content": "x", "target": "builder"},
            {"name": "two", "uses": "inline", "script_content": "x", "target": "builder",
             "depends_on": ["one"]},
            {"name": "three", "uses": "inline", "script_content": "x",
             "target": "builder", "depends_on": ["two"]},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    assert final.status == COMPLETED
    assert len({d["agent_id"] for d in rig["gateway"].dispatched}) == 1
    # The reservation holds exactly one slot, leaving the rest of the box usable.
    reserved = final.reservations["builder"][0]
    assert rig["box"].registry.get(reserved).in_flight == 0  # released at the end


async def test_sticky_steps_share_a_workdir_key(rig):
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "shared-tree",
        "targets": [{"name": "builder", "selector": {"os": "linux"}, "sticky": True}],
        "steps": [
            {"name": "one", "uses": "inline", "script_content": "x", "target": "builder"},
            {"name": "two", "uses": "inline", "script_content": "x", "target": "builder",
             "depends_on": ["one"]},
        ]})
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)

    keys = {d["workdir_key"] for d in rig["gateway"].dispatched}
    modes = {d["workdir_mode"] for d in rig["gateway"].dispatched}
    assert modes == {"sticky"} and len(keys) == 1


async def test_unschedulable_selector_fails_with_a_diagnosable_message(rig):
    make_agent(rig["box"].registry, "a1", labels={"os": "linux"})
    definition = workflow({
        "name": "impossible",
        "targets": [{"name": "gpu", "selector": {"gpu": "a100"}}],
        "steps": [
            {"name": "train", "uses": "inline", "script_content": "x", "target": "gpu"},
        ]})

    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=20)

    assert final.status == FAILED
    tasks = await rig["box"].tasks.list_for_execution(execution.execution_id)
    assert "0 match labels" in tasks[0].error


async def test_missing_required_input_is_rejected_at_launch(rig):
    definition = workflow({
        "name": "needs-input",
        "inputs": [{"key": "BRANCH", "required": True}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x"}],
    })
    with pytest.raises(LaunchError, match="BRANCH"):
        await rig["engine"].launch(definition, {}, owner="u1")


async def test_logs_are_written_and_searchable(rig):
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "logged",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "noisy", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)

    tasks = await rig["box"].tasks.list_for_execution(execution.execution_id)
    content = await rig["box"].log_store.read(execution.execution_id, tasks[0].task_index)
    assert "running noisy" in content
    matches = await rig["box"].log_store.search(execution.execution_id,
                                                tasks[0].task_index, "noisy")
    assert len(matches) == 1
    assert tasks[0].log_ref["bytes"] > 0


async def test_rendered_record_stores_env_keys_but_never_values(rig):
    """`rendered` is what the UI and the chat agent read for troubleshooting, so it must
    be safe even when secrets were bound."""
    make_agent(rig["box"].registry, "a1")
    definition = workflow({
        "name": "secretish",
        "inputs": [{"key": "TOKEN", "default": "s3cr3t-value"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
                   "input_mapping": {"API_TOKEN": "{{TOKEN}}"}}],
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)

    tasks = await rig["box"].tasks.list_for_execution(execution.execution_id)
    rendered = tasks[0].rendered
    assert "API_TOKEN" in rendered["env_keys"]
    assert "s3cr3t-value" not in str(rendered)


async def test_cancel_kills_in_flight_commands(rig):
    make_agent(rig["box"].registry, "a1")
    rig["gateway"].delay = 3.0
    definition = workflow({
        "name": "slow",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "slow", "uses": "inline", "script_content": "x",
                   "target": "pool"}],
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await asyncio.sleep(0.2)
    assert await rig["engine"].cancel(execution.execution_id) is True
    final = await rig["engine"].wait(execution.execution_id, timeout=10)
    assert final.status == "TERMINATED"
    assert rig["gateway"].killed


async def test_config_map_binding_splits_sensitive_from_plain(rig):
    """Regression: everything used to land in `secret_env`, so the agent redacted
    non-sensitive values too and a registry URL came back as `***`."""
    make_agent(rig["box"].registry, "a1")
    box = rig["box"]
    from app.core.config_maps import ConfigEntry, build_resolver

    await box.config_maps.create("o1", "h1", "creds", [
        ConfigEntry(key="REGISTRY_URL", value="registry.example.com"),
        ConfigEntry(key="S3_TOKEN", value="sk-live-abcdef123456", sensitive=True),
    ])
    rig["engine"]._config_maps = build_resolver(box.config_maps)  # noqa: SLF001

    definition = workflow({
        "name": "bound",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool",
                   "config_maps": [{"name": "creds",
                                    "keys": {"REGISTRY_URL": "REGISTRY_URL",
                                             "S3_TOKEN": "S3_TOKEN"}}]}],
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)

    dispatch = rig["gateway"].dispatched[0]
    assert dispatch["env"]["REGISTRY_URL"] == "registry.example.com"
    assert "REGISTRY_URL" not in dispatch["secret_env"]
    assert dispatch["secret_env"]["S3_TOKEN"] == "sk-live-abcdef123456"
    # Only the sensitive value is registered for redaction.
    assert dispatch["redact"] == ["sk-live-abcdef123456"]


async def test_config_map_values_never_reach_execution_state(rig):
    make_agent(rig["box"].registry, "a1")
    box = rig["box"]
    from app.core.config_maps import ConfigEntry, build_resolver

    await box.config_maps.create("o1", "h1", "creds", [
        ConfigEntry(key="S3_TOKEN", value="sk-live-abcdef123456", sensitive=True)])
    rig["engine"]._config_maps = build_resolver(box.config_maps)  # noqa: SLF001

    definition = workflow({
        "name": "bound",
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool",
                   "config_maps": [{"name": "creds", "keys": {"S3_TOKEN": "S3_TOKEN"}}]}],
    })
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    final = await rig["engine"].wait(execution.execution_id, timeout=10)

    tasks = await box.tasks.list_for_execution(execution.execution_id)
    assert "sk-live-abcdef123456" not in str(final.state)
    assert "sk-live-abcdef123456" not in str(tasks[0].rendered)
    assert "S3_TOKEN" in tasks[0].rendered["env_keys"]
