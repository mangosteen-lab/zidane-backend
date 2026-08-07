"""Hub resolution and git sync, driven against a real folder-backed hub."""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
import yaml

from app.core.config_maps import ConfigEntry
from app.core.hub_sync import SECRET_PLACEHOLDER
from app.core.hubs import parse_ref
from app.dependencies import Container

SKILL_MD = """---
name: log-triage
description: Find the error in a failed run
required_labels: {os: linux}
inputs:
  - {key: LOG_PATH, required: true}
outputs:
  - {key: ROOT_CAUSE}
allowed_scripts: [official/scripts/grep_log.sh]
---

## Goal
Grep the log for the first fatal error and report it.
"""

WORKFLOW_YAML = """
name: nightly
inputs:
  - {key: BRANCH, default: main}
targets:
  - {name: pool, selector: {os: linux}}
steps:
  - name: build
    uses: script:build.sh
    target: pool
    input_mapping: {BRANCH: "{{BRANCH}}"}
    output_mapping: {ARTIFACT: ARTIFACT}
"""

CONFIGMAP_YAML = """
name: creds
description: Shared credentials
entries:
  - {key: REGISTRY_URL, value: registry.example.com}
  - {key: S3_TOKEN, sensitive: true, value: xxx}
"""

SCHEDULE_YAML = """
name: nightly-run
workflow: nightly
enabled: true
trigger: {kind: cron, expr: "0 2 * * *", timezone: UTC}
inputs: {BRANCH: main}
misfire_policy: fire_once
"""


def build_hub_folder(root: Path) -> Path:
    """A hub laid out exactly as docs/design/04-hub-sync.md §1 specifies."""
    (root / "scripts/shell").mkdir(parents=True)
    (root / "scripts/shell/build.sh").write_text("#!/bin/bash\necho build\n")
    (root / "skills/log-triage").mkdir(parents=True)
    (root / "skills/log-triage/SKILL.md").write_text(SKILL_MD)
    (root / "workflows").mkdir()
    (root / "workflows/nightly-build.yaml").write_text(WORKFLOW_YAML)
    (root / "configmaps").mkdir()
    (root / "configmaps/creds.yaml").write_text(CONFIGMAP_YAML)
    (root / "schedulers").mkdir()
    (root / "schedulers/nightly.yaml").write_text(SCHEDULE_YAML)
    (root / ".zidane").mkdir()
    (root / ".zidane/manifest.json").write_text(json.dumps({
        "version": 1,
        "scripts": [{"id": "b3f1", "path": "scripts/shell/build.sh",
                     "required_labels": {"os": "linux"},
                     "inputs": [{"key": "BRANCH", "required": True}],
                     "outputs": [{"key": "ARTIFACT"}],
                     "default_timeout": 900}]}))
    return root


@pytest.fixture
async def hub(box: Container, org_id: str, tmp_path: Path):
    folder = build_hub_folder(tmp_path / "hub")
    return await box.hubs.create(org_id, "mstr", provider="folder",
                                 folder_path=str(folder))


# --------------------------------------------------------------------- ref parsing

def test_parse_ref_shapes():
    assert parse_ref("script:build.sh") == ("", "script", "build.sh")
    assert parse_ref("script:mstr/scripts/build.sh") == ("mstr", "script", "build.sh")
    assert parse_ref("skill:mstr/log-triage") == ("mstr", "skill", "log-triage")
    # A directory segment names the kind even with no prefix.
    assert parse_ref("mstr/workflows/nightly") == ("mstr", "workflow", "nightly")
    assert parse_ref("build.sh") == ("", "script", "build.sh")


# ------------------------------------------------------------------------- import

async def test_import_reads_every_resource_kind(box: Container, org_id: str, hub):
    result = await box.hub_sync.import_hub(hub)
    assert result.ok, result.errors
    assert result.counts()["created"] == 5

    script = await box.scripts.get_by_name(org_id, "build.sh")
    assert script.content.strip().endswith("echo build")
    # Metadata a plain executable cannot carry comes from the manifest.
    assert script.required_labels == {"os": "linux"}
    assert [p.key for p in script.inputs] == ["BRANCH"]
    assert script.default_timeout == 900

    skill = await box.skills.get_by_name(org_id, "log-triage")
    assert skill.frontmatter.required_labels == {"os": "linux"}
    assert skill.frontmatter.allowed_scripts == ["official/scripts/grep_log.sh"]

    workflow = await box.workflows.get_by_name(org_id, "nightly")
    assert [s.name for s in workflow.steps] == ["build"]

    schedule = await box.schedules.get_by_name(org_id, "nightly-run")
    assert schedule.trigger.expr == "0 2 * * *"
    assert schedule.next_fire_at > 0


async def test_import_is_idempotent(box: Container, hub):
    await box.hub_sync.import_hub(hub)
    second = await box.hub_sync.import_hub(hub)
    assert set(second.counts()) == {"unchanged"}


async def test_dry_run_writes_nothing(box: Container, org_id: str, hub):
    result = await box.hub_sync.import_hub(hub, dry_run=True)
    assert result.ok
    assert result.counts()["created"] == 5
    assert await box.scripts.get_by_name(org_id, "build.sh") is None


async def test_a_single_bad_file_aborts_the_whole_import(box: Container, org_id: str,
                                                         hub, tmp_path: Path):
    """Import is transactional: a half-applied hub is harder to reason about than a
    rejected one."""
    (tmp_path / "hub/workflows/broken.yaml").write_text("name: [this is not a mapping\n")
    result = await box.hub_sync.import_hub(hub)
    assert not result.ok
    assert "broken.yaml" in result.errors[0]["path"]
    assert await box.scripts.get_by_name(org_id, "build.sh") is None


async def test_config_map_keys_are_git_authoritative_values_are_not(
        box: Container, org_id: str, hub, tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    record = await box.config_maps.get_by_name(org_id, "creds")
    # Git carried the placeholder; an operator fills in the real value.
    await box.config_maps.update(record.config_map_id, "creds", [
        ConfigEntry(key="REGISTRY_URL", value="registry.example.com"),
        ConfigEntry(key="S3_TOKEN", value="real-secret-value", sensitive=True)])

    # A re-import must not wipe it — git only ever carries "xxx".
    await box.hub_sync.import_hub(hub)
    record = await box.config_maps.get_by_name(org_id, "creds")
    assert record.values()["S3_TOKEN"] == "real-secret-value"

    # But the key set follows git: drop a key from the file and it goes.
    (tmp_path / "hub/configmaps/creds.yaml").write_text(
        "name: creds\nentries:\n  - {key: REGISTRY_URL, value: registry.example.com}\n")
    await box.hub_sync.import_hub(hub)
    record = await box.config_maps.get_by_name(org_id, "creds")
    assert list(record.values()) == ["REGISTRY_URL"]


async def test_removed_file_prunes_its_record(box: Container, org_id: str, hub,
                                              tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    (tmp_path / "hub/workflows/nightly-build.yaml").unlink()

    result = await box.hub_sync.import_hub(hub)
    deleted = [c for c in result.changes if c.action == "deleted"]
    assert [c.name for c in deleted] == ["nightly"]
    assert await box.workflows.get_by_name(org_id, "nightly") is None


async def test_reimport_overwrites_local_changes_with_the_hub_source(
        box: Container, org_id: str, hub, tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    script = await box.scripts.get_by_name(org_id, "build.sh")
    script.content = "#!/bin/bash\necho edited locally\n"
    script.dirty = True
    await box.scripts.save(script)

    (tmp_path / "hub/scripts/shell/build.sh").write_text("#!/bin/bash\necho upstream\n")
    result = await box.hub_sync.import_hub(hub)

    updated = next(c for c in result.changes if c.name == "build.sh")
    assert updated.action == "updated"
    script = await box.scripts.get_by_name(org_id, "build.sh")
    assert "upstream" in script.content
    assert script.dirty is False


async def test_reimport_deletes_unexported_objects_assigned_to_the_hub(
        box: Container, org_id: str, hub):
    await box.hub_sync.import_hub(hub)
    created = await box.scripts.create(
        org_id, hub.hub_id, "local-only.sh", "echo local\n", script_type="shell")

    result = await box.hub_sync.import_hub(hub)

    assert any(c.name == "local-only.sh" and c.action == "deleted"
               for c in result.changes)
    assert await box.scripts.get(created.script_id) is None


# ------------------------------------------------------------------------- export

async def test_export_never_writes_a_secret_value(box: Container, org_id: str, hub,
                                                  tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    record = await box.config_maps.get_by_name(org_id, "creds")
    await box.config_maps.update(record.config_map_id, "creds", [
        ConfigEntry(key="REGISTRY_URL", value="registry.example.com"),
        ConfigEntry(key="S3_TOKEN", value="super-secret-abc123", sensitive=True)])

    result = await box.hub_sync.export_hub(hub, "test export")
    assert result.ok, result.errors

    written = (tmp_path / "hub/configmaps/creds.yaml").read_text()
    assert "super-secret-abc123" not in written
    assert SECRET_PLACEHOLDER in written
    # The non-sensitive value round-trips normally.
    assert "registry.example.com" in written


async def test_export_to_a_chosen_folder_writes_the_complete_hub_without_pushing_source(
        box: Container, org_id: str, hub, tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    workflow = await box.workflows.get_by_name(org_id, "nightly")
    workflow.description = "local export"
    workflow.dirty = True
    await box.workflows.save(workflow)
    destination = tmp_path / "exported"

    result = await box.hub_sync.export_hub(
        hub, "local snapshot", destination_path=str(destination))

    assert result.ok, result.errors
    exported = yaml.safe_load(
        (destination / "workflows/nightly-build.yaml").read_text())
    assert exported["description"] == "local export"
    original = yaml.safe_load(
        (tmp_path / "hub/workflows/nightly-build.yaml").read_text())
    assert "description" not in original
    assert (destination / "scripts/shell/build.sh").exists()
    assert (destination / "skills/log-triage/SKILL.md").exists()
    assert (await box.workflows.get(workflow.workflow_id)).dirty is True


async def test_git_url_hub_imports_from_a_clone(
        box: Container, org_id: str, tmp_path: Path):
    repository = build_hub_folder(tmp_path / "git-source")
    subprocess.run(["git", "init", "-b", "main"], cwd=repository, check=True,
                   capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"],
                   cwd=repository, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repository, check=True)
    subprocess.run(["git", "add", "."], cwd=repository, check=True)
    subprocess.run(["git", "commit", "-m", "hub"], cwd=repository, check=True,
                   capture_output=True)
    hub = await box.hubs.create(
        org_id, "git-url", provider="git", repo=repository.as_uri(), branch="main")

    result = await box.hub_sync.import_hub(hub)

    assert result.ok, result.errors
    assert result.commit_sha
    script = await box.scripts.get_by_name(org_id, "build.sh", hub.hub_id)
    assert script is not None
    assert script.hub_id == hub.hub_id


async def test_export_round_trips_to_the_original_filename(box: Container, org_id: str,
                                                           hub, tmp_path: Path):
    """The workflow is named `nightly` but lives in `nightly-build.yaml`. Without
    round-trip filenames, every export would spawn a slug-named duplicate."""
    await box.hub_sync.import_hub(hub)
    workflow = await box.workflows.get_by_name(org_id, "nightly")
    workflow.description = "edited"
    workflow.dirty = True
    await box.workflows.save(workflow)

    await box.hub_sync.export_hub(hub, "test export")

    assert (tmp_path / "hub/workflows/nightly-build.yaml").exists()
    assert not (tmp_path / "hub/workflows/nightly.yaml").exists()
    assert len(list((tmp_path / "hub/workflows").glob("*.yaml"))) == 1


async def test_export_import_round_trip_is_stable(box: Container, org_id: str, hub):
    """Export then re-import must report no changes; otherwise every sync churns the
    repo and the diff view becomes useless."""
    await box.hub_sync.import_hub(hub)
    workflow = await box.workflows.get_by_name(org_id, "nightly")
    workflow.description = "edited in the UI"
    workflow.dirty = True
    await box.workflows.save(workflow)

    export = await box.hub_sync.export_hub(hub, "round trip")
    assert export.ok, export.errors

    reimport = await box.hub_sync.import_hub(hub)
    assert reimport.ok, reimport.errors
    assert set(reimport.counts()) == {"unchanged"}
    assert (await box.workflows.get_by_name(org_id, "nightly")).description == \
        "edited in the UI"


async def test_export_writes_a_manifest_for_scripts(box: Container, org_id: str, hub,
                                                    tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    script = await box.scripts.get_by_name(org_id, "build.sh")
    script.dirty = True
    await box.scripts.save(script)

    await box.hub_sync.export_hub(hub, "manifest")
    manifest = json.loads((tmp_path / "hub/.zidane/manifest.json").read_text())
    entry = manifest["scripts"][0]
    assert entry["path"] == "scripts/shell/build.sh"
    assert entry["required_labels"] == {"os": "linux"}


async def test_export_prunes_orphaned_definitions_but_never_scripts(
        box: Container, org_id: str, hub, tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    # A definition file with no backing record, and a stray script.
    (tmp_path / "hub/workflows/orphan.yaml").write_text("name: orphan\nsteps: []\n")
    (tmp_path / "hub/scripts/shell/helper.sh").write_text("echo helper\n")

    await box.hub_sync.export_hub(hub, "prune")

    assert not (tmp_path / "hub/workflows/orphan.yaml").exists()
    # The scripts directory holds arbitrary executables Zidane does not model.
    assert (tmp_path / "hub/scripts/shell/helper.sh").exists()


async def test_read_only_hub_refuses_export(box: Container, org_id: str, tmp_path: Path):
    folder = build_hub_folder(tmp_path / "official")
    official = await box.hubs.create(org_id, "official", provider="folder",
                                     folder_path=str(folder), read_only=True,
                                     priority=1000)
    result = await box.hub_sync.export_hub(official, "nope")
    assert not result.ok
    assert "read-only" in result.errors[0]["message"]


# --------------------------------------------------------------------- resolution

async def test_bare_name_resolves_by_priority_and_reports_shadowing(
        box: Container, org_id: str, tmp_path: Path):
    official = await box.hubs.create(
        org_id, "official", provider="folder",
        folder_path=str(build_hub_folder(tmp_path / "official")),
        priority=1000, read_only=True)
    private = await box.hubs.create(
        org_id, "mstr", provider="folder",
        folder_path=str(build_hub_folder(tmp_path / "mstr")), priority=100)
    await box.hub_sync.import_hub(official)
    await box.hub_sync.import_hub(private)

    resolved = await box.resolver.resolve(org_id, "script:build.sh")
    # Lower priority wins, so the user's hub shadows the official one.
    assert resolved.hub_name == "mstr"
    assert resolved.hub_id == private.hub_id
    # But the shadowing is reported, not hidden.
    assert sorted(resolved.ambiguous_in) == ["mstr", "official"]

    qualified = await box.resolver.resolve(org_id, "script:official/scripts/build.sh")
    assert qualified.hub_id == official.hub_id
    assert qualified.ambiguous_in == []


async def test_unresolvable_ref_names_the_hubs_searched(box: Container, org_id: str, hub):
    await box.hub_sync.import_hub(hub)
    assert await box.resolver.try_resolve(org_id, "script:nope.sh") is None


async def test_execution_freezes_the_resolved_ref(box: Container, org_id: str, hub):
    """Re-prioritising hubs must not retroactively change what a past run executed."""
    from app.core.registry import AgentSession

    await box.hub_sync.import_hub(hub)
    box.registry.register(AgentSession(agent_id="a1", org_id=org_id, ws=object(),
                                       name="a1", capacity=2, labels={"os": "linux"}))
    workflow = await box.workflows.get_by_name(org_id, "nightly")

    class _Gateway:
        async def send_execute(self, agent_id, payload):
            import asyncio
            future = asyncio.get_running_loop().create_future()
            future.set_result({"command_id": payload["command_id"],
                               "status": "COMPLETED", "exit_code": 0})
            return future

        async def send_kill(self, *args, **kwargs):
            pass

    box.engine._gateway = _Gateway()  # noqa: SLF001
    execution = await box.engine.launch(workflow, {}, owner="u1")
    await box.engine.wait(execution.execution_id, timeout=10)

    final = await box.executions.get(execution.execution_id)
    script = await box.scripts.get_by_name(org_id, "build.sh")
    assert final.resolved_refs["build"] == f"mstr/scripts/build.sh@{script.script_id}"
    assert final.workflow_snapshot_sha.startswith("sha256:")


# --------------------------------------------------------------------- scheduler

async def test_scheduler_fires_a_due_schedule_and_rearms(box: Container, org_id: str,
                                                         hub):
    import time

    await box.hub_sync.import_hub(hub)
    schedule = await box.schedules.get_by_name(org_id, "nightly-run")

    launched: list[str] = []

    class _Engine:
        async def launch(self, workflow, inputs, *, owner, trigger):
            launched.append(workflow.name)

            class _Execution:
                execution_id = "exec-1"

            return _Execution()

    box.scheduler._engine = _Engine()  # noqa: SLF001
    schedule.next_fire_at = time.time() - 1
    await box.schedules.save(schedule)

    fired = await box.scheduler.tick_once()
    assert fired == ["exec-1"]
    assert launched == ["nightly"]

    # next_fire_at is advanced before launching, so a crash costs a missed run, never a
    # duplicate one.
    schedule = await box.schedules.get_by_name(org_id, "nightly-run")
    assert schedule.next_fire_at > time.time()
    assert await box.scheduler.tick_once() == []


async def test_schedule_yaml_round_trips(box: Container, org_id: str, hub,
                                         tmp_path: Path):
    await box.hub_sync.import_hub(hub)
    schedule = await box.schedules.get_by_name(org_id, "nightly-run")
    schedule.dirty = True
    await box.schedules.save(schedule)

    await box.hub_sync.export_hub(hub, "schedules")
    written = yaml.safe_load((tmp_path / "hub/schedulers/nightly.yaml").read_text())
    assert written["trigger"] == {"kind": "cron", "expr": "0 2 * * *",
                                  "timezone": "UTC"}
    assert written["workflow"] == "nightly"


async def test_ui_created_script_exports_to_a_sane_filename(box: Container, org_id: str,
                                                            hub, tmp_path: Path):
    """Regression: the export path used to append an extension unconditionally, producing
    `build.sh.sh`. The next import then read that as a *different* script, created a
    duplicate and pruned the original — so the round trip never converged."""
    await box.hub_sync.import_hub(hub)
    await box.scripts.create(org_id, hub.hub_id, "deploy.sh",
                             "#!/bin/bash\necho deploy\n", script_type="shell")
    await box.scripts.create(org_id, hub.hub_id, "cleanup",
                             "#!/bin/bash\necho cleanup\n", script_type="shell")

    result = await box.hub_sync.export_hub(hub, "filenames")
    assert result.ok, result.errors

    written = {p.name for p in (tmp_path / "hub/scripts/shell").glob("*")}
    assert "deploy.sh" in written          # already had an extension
    assert "deploy.sh.sh" not in written
    assert "cleanup.sh" in written         # extension added where it was missing

    reimport = await box.hub_sync.import_hub(hub)
    assert reimport.ok, reimport.errors
    assert set(reimport.counts()) == {"unchanged"}


async def test_dotfiles_are_not_resources(box, org_id, tmp_path):
    """A `.gitkeep` holding an empty directory in git is housekeeping, not a script.

    Left unfiltered it imports as a script named ".gitkeep", and since nothing exports it
    back, each import recreates it and each prune deletes it — a hub that never reaches a
    steady state.
    """
    (tmp_path / "scripts" / "shell").mkdir(parents=True)
    (tmp_path / "scripts" / ".gitkeep").write_text("", encoding="utf-8")
    (tmp_path / "scripts" / "shell" / "real.sh").write_text("echo hi\n", encoding="utf-8")
    (tmp_path / "workflows").mkdir()
    (tmp_path / "workflows" / ".DS_Store").write_text("junk", encoding="utf-8")

    hub = await box.hubs.create(org_id, name="dotfiles", provider="folder",
                                folder_path=str(tmp_path))
    result = await box.hub_sync.import_hub(hub)

    assert result.ok, result.errors
    names = sorted(s.name for s in await box.scripts.list_for_org(org_id))
    assert names == ["real.sh"]
    assert result.counts().get("created") == 1

    # And it stays that way: a second import must be a no-op, not a create/delete cycle.
    again = await box.hub_sync.import_hub(hub)
    assert again.counts().get("created", 0) == 0
    assert again.counts().get("deleted", 0) == 0
