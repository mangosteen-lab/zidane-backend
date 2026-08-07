"""Import and export between a hub's git contents and the backend's records.

The rules that make this safe, all from docs/design/04-hub-sync.md:

* **Import is transactional per hub.** Every file is parsed and validated before anything
  is written; one bad file aborts the whole import rather than leaving the hub half
  applied.
* **Git owns the key set of a config-map; the backend owns its values.** Git only ever
  carries `xxx` for a secret, so a naive overwrite would wipe every credential.
* **Round-trip filenames.** A record exports back to the exact path it was imported from.
  Without this, a record whose name-slug differs from its filename spawns a duplicate on
  every export and the repo fills with garbage.
* **Secrets are masked in the serializer**, not at the call site, so no future export path
  can forget.
* **Prune removes definitions, never the scripts directory** — that holds arbitrary
  executables which may be referenced by things Zidane does not model.
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import yaml

from app.core.config_maps import ConfigEntry
from app.core.hub_providers import (
    FolderProvider,
    HubConflict,
    HubError,
    blob_sha,
    build_provider,
)
from app.core.hubs import HubRecord
from app.core.scripts import (
    SCRIPT_TYPE_NAMES,
    IOParam,
    script_type_from_path,
    script_type_name,
)
from app.core.skills import SkillParseError, parse_skill_markdown, render_skill_markdown

logger = logging.getLogger("zidane.hub_sync")

MANIFEST_PATH = ".zidane/manifest.json"
SECRET_PLACEHOLDER = "xxx"
DEFINITION_SUFFIXES = (".yaml", ".yml", ".json")


@dataclass
class Change:
    kind: str
    name: str
    action: str          # created | updated | unchanged | deleted | conflict | skipped
    path: str = ""
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "name": self.name, "action": self.action,
                "path": self.path, "detail": self.detail}


@dataclass
class SyncResult:
    changes: list[Change] = field(default_factory=list)
    errors: list[dict[str, str]] = field(default_factory=list)
    commit_sha: str = ""
    dry_run: bool = False

    @property
    def ok(self) -> bool:
        return not self.errors

    def counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for change in self.changes:
            out[change.action] = out.get(change.action, 0) + 1
        return out

    def to_dict(self) -> dict[str, Any]:
        return {"ok": self.ok, "dry_run": self.dry_run, "commit_sha": self.commit_sha,
                "counts": self.counts(), "errors": self.errors,
                "changes": [c.to_dict() for c in self.changes]}


class HubSync:
    def __init__(self, *, hubs: Any, scripts: Any, skills: Any, workflows: Any,
                 config_maps: Any, schedules: Any, provider_factory: Any = None):
        self._hubs = hubs
        self._repos = {"script": scripts, "skill": skills, "workflow": workflows,
                       "config_map": config_maps, "schedule": schedules}
        self._provider_factory = provider_factory or build_provider

    # ================================================================== import

    async def import_hub(self, hub: HubRecord, dry_run: bool = False) -> SyncResult:
        result = SyncResult(dry_run=dry_run)
        provider = self._provider_factory(hub)
        try:
            files = await provider.list_files()
        except HubError as exc:
            result.errors.append({"path": "", "message": str(exc)})
            return result

        manifest = await self._read_manifest(provider, files, result)
        parsed: list[dict[str, Any]] = []

        # ---- phase 1: parse and validate everything, writing nothing --------
        for file in files:
            kind = self._classify(hub, file.path)
            if kind is None:
                continue
            try:
                content = await provider.read_file(file.path)
                record = self._parse(kind, hub, file.path, content, manifest)
                if record is not None:
                    parsed.append({"kind": kind, "path": file.path, "sha": file.sha,
                                   **record})
            except (HubError, SkillParseError, yaml.YAMLError, ValueError,
                    KeyError) as exc:
                result.errors.append({"path": file.path, "message": str(exc)})

        if result.errors:
            # Abort before writing: a half-applied import is far harder to reason about
            # than a rejected one.
            return result

        seen_names = {(item["kind"], item["name"]) for item in parsed}

        # ---- phase 2: apply -------------------------------------------------
        for item in parsed:
            try:
                change = await self._upsert(hub, item, dry_run)
                result.changes.append(change)
            except Exception as exc:  # noqa: BLE001
                result.errors.append({"path": item["path"], "message": str(exc)})

        # ---- phase 3: prune -------------------------------------------------
        for change in await self._prune(hub, seen_names, dry_run):
            result.changes.append(change)

        if not dry_run and not result.errors:
            hub.last_commit_sha = await provider.head_sha()
            hub.last_import_at = time.time()
            hub.updated_at = time.time()
            await self._hubs.save(hub)
        result.commit_sha = hub.last_commit_sha
        return result

    async def _read_manifest(self, provider: Any, files: list[Any],
                             result: SyncResult) -> dict[str, dict[str, Any]]:
        """`.zidane/manifest.json` carries what a plain executable file cannot: stable
        ids, declared inputs/outputs and required_labels."""
        if not any(f.path.endswith(MANIFEST_PATH) for f in files):
            return {}
        path = next(f.path for f in files if f.path.endswith(MANIFEST_PATH))
        try:
            data = json.loads(await provider.read_file(path))
        except (HubError, ValueError) as exc:
            result.errors.append({"path": path, "message": f"invalid manifest: {exc}"})
            return {}
        return {entry["path"]: entry for entry in data.get("scripts", [])
                if entry.get("path")}

    def _classify(self, hub: HubRecord, path: str) -> str | None:
        if path.startswith(".zidane/") or path.endswith(MANIFEST_PATH):
            return None
        # A dotfile is repository housekeeping, not a resource. Without this, the
        # `.gitkeep` that holds an empty `scripts/` directory in git imports as a script
        # named ".gitkeep" — and because nothing ever exports it back, every import
        # recreates it and every prune deletes it again.
        if path.rsplit("/", 1)[-1].startswith("."):
            return None
        for kind in self._repos:
            directory = hub.dir_for(kind)
            if path == directory or path.startswith(f"{directory}/"):
                return kind
        return None

    def _parse(self, kind: str, hub: HubRecord, path: str, content: str,
               manifest: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
        if kind == "script":
            return self._parse_script(path, content, manifest)
        if kind == "skill":
            return self._parse_skill(path, content)
        if not path.endswith(DEFINITION_SUFFIXES):
            return None
        data = yaml.safe_load(content)
        if not isinstance(data, dict):
            raise ValueError("expected a mapping at the top level")
        name = str(data.get("name", "")).strip()
        if not name:
            raise ValueError("missing 'name'")
        if kind == "workflow":
            return {"name": name, "data": data}
        if kind == "config_map":
            return {"name": name, "data": data,
                    "entries": _parse_entries(data.get("entries"))}
        return {"name": name, "data": data}

    @staticmethod
    def _parse_script(path: str, content: str,
                      manifest: dict[str, dict[str, Any]]) -> dict[str, Any]:
        meta = manifest.get(path, {})
        return {
            "name": path.rsplit("/", 1)[-1],
            "content": content,
            "script_type": meta.get("script_type") or script_type_from_path(path),
            "inputs": [IOParam(**_io(p)) for p in meta.get("inputs", [])],
            "outputs": [IOParam(**_io(p)) for p in meta.get("outputs", [])],
            "required_labels": {str(k): str(v)
                                for k, v in (meta.get("required_labels") or {}).items()},
            "default_timeout": int(meta.get("default_timeout", 1800) or 1800),
        }

    @staticmethod
    def _parse_skill(path: str, content: str) -> dict[str, Any] | None:
        if not path.endswith("SKILL.md"):
            return None  # resources/ alongside a skill are not records themselves
        frontmatter, body = parse_skill_markdown(content)
        return {"name": frontmatter.name, "frontmatter": frontmatter, "body_md": body}

    async def _upsert(self, hub: HubRecord, item: dict[str, Any],
                      dry_run: bool) -> Change:
        kind, name, path, sha = item["kind"], item["name"], item["path"], item["sha"]
        repo = self._repos[kind]
        existing = await repo.find_one({"org_id": hub.org_id, "hub_id": hub.hub_id,
                                        "name": name})

        if existing is not None and existing.content_sha == sha and not existing.dirty:
            return Change(kind, name, "unchanged", path)

        action = "created" if existing is None else "updated"
        if dry_run:
            return Change(kind, name, action, path)

        if kind == "config_map":
            record, created = await repo.import_merge(
                hub.org_id, hub.hub_id, name, item["entries"],
                description=item["data"].get("description", ""),
                source_filename=path)
            record.content_sha = sha
            await repo.save(record)
            return Change(kind, name, "created" if created else "updated", path,
                          "keys synced from git; stored values preserved")

        if kind == "script":
            record = existing or await repo.create(
                hub.org_id, hub.hub_id, name, item["content"])
            record.content = item["content"]
            record.script_type = item["script_type"]
            record.inputs = item["inputs"]
            record.outputs = item["outputs"]
            record.required_labels = item["required_labels"]
            record.default_timeout = item["default_timeout"]
            record.path = path
        elif kind == "skill":
            record = existing or await repo.create(
                hub.org_id, hub.hub_id, name, item["frontmatter"], item["body_md"])
            record.frontmatter = item["frontmatter"]
            record.description = item["frontmatter"].description
            record.body_md = item["body_md"]
            record.path = path
        elif kind == "workflow":
            payload = {**item["data"], "org_id": hub.org_id, "hub_id": hub.hub_id}
            if existing is not None:
                payload["workflow_id"] = existing.workflow_id
                record = repo._decode(payload)  # noqa: SLF001
            else:
                record = await repo.create_from_dict(hub.org_id, hub.hub_id, item["data"])
        else:  # schedule
            record = existing or await repo.create(
                hub.org_id, hub.hub_id, name,
                str(item["data"].get("workflow", "")))
            _apply_schedule(record, item["data"])

        record.source_filename = path
        record.content_sha = sha
        record.dirty = False
        record.updated_at = time.time()
        await repo.save(record)
        return Change(kind, name, action, path)

    async def _prune(self, hub: HubRecord, seen: set[tuple[str, str]],
                     dry_run: bool) -> list[Change]:
        """Delete every hub-owned record whose source file is gone from the repo.

        Reimport is a deliberate reset to the hub's current tree. This includes UI-created
        resources assigned to the hub but not exported yet; the web UI warns about that
        destructive behavior before starting an import.
        """
        changes: list[Change] = []
        for kind, repo in self._repos.items():
            for record in await repo.find({"org_id": hub.org_id, "hub_id": hub.hub_id}):
                if (kind, record.name) in seen:
                    continue
                changes.append(Change(kind, record.name, "deleted",
                                      record.source_filename, "not present in the hub source"))
                if not dry_run:
                    await repo.delete(getattr(record, f"{_key_field(kind)}"))
        return changes

    # ================================================================== export

    async def export_hub(self, hub: HubRecord, message: str = "chore: update from zidane",
                         resource_ids: list[str] | None = None,
                         dry_run: bool = False, prune: bool = True,
                         destination_path: str = "") -> SyncResult:
        result = SyncResult(dry_run=dry_run)
        if hub.read_only and not destination_path:
            result.errors.append(
                {"path": "", "message": f"hub {hub.name!r} is read-only; "
                                        f"copy the resource into your own hub first"})
            return result

        local_export = bool(destination_path)
        provider = (FolderProvider(destination_path) if local_export
                    else self._provider_factory(hub))
        destination_shas = ({file.path: file.sha for file in await provider.list_files()}
                            if local_export else {})
        changes: dict[str, str | None] = {}
        expected: dict[str, str] = {}
        selected = set(resource_ids or [])
        exported_paths: set[str] = set()
        scripts: list[Any] = []

        for kind, repo in self._repos.items():
            for record in await repo.find({"org_id": hub.org_id, "hub_id": hub.hub_id}):
                identifier = getattr(record, _key_field(kind))
                if selected and identifier not in selected:
                    # Still count its path as live so a partial export does not prune it.
                    exported_paths.add(self._export_path(hub, kind, record))
                    if kind == "script":
                        scripts.append(record)
                    continue
                path = self._export_path(hub, kind, record)
                content = self._serialize(kind, record)
                exported_paths.add(path)
                if kind == "script":
                    scripts.append(record)
                content_sha = blob_sha(content)
                if local_export and destination_shas.get(path) == content_sha:
                    result.changes.append(Change(kind, record.name, "unchanged", path))
                    continue
                if not local_export and content_sha == record.content_sha and not record.dirty:
                    result.changes.append(Change(kind, record.name, "unchanged", path))
                    continue
                changes[path] = content
                if record.content_sha and not local_export:
                    # Send the sha we last saw so GitHub rejects the write if the file
                    # moved on. There is no force path in the UI.
                    expected[path] = record.content_sha
                result.changes.append(
                    Change(kind, record.name,
                           "updated" if ((path in destination_shas) if local_export
                                         else record.content_sha) else "created", path))

        if scripts:
            manifest_path = f"{hub.root_path.strip('/')}/{MANIFEST_PATH}".strip("/")
            manifest = render_manifest(hub, scripts)
            if not local_export or destination_shas.get(manifest_path) != blob_sha(manifest):
                changes[manifest_path] = manifest
            exported_paths.add(manifest_path)

        if prune and not selected:
            for change in await self._prune_remote(hub, provider, exported_paths):
                changes[change.path] = None
                result.changes.append(change)

        if dry_run or not changes:
            return result

        try:
            result.commit_sha = await provider.write(changes, message, expected)
        except HubConflict as exc:
            result.errors.append({"path": "", "message": str(exc)})
            return result
        except HubError as exc:
            result.errors.append({"path": "", "message": str(exc)})
            return result

        if not local_export:
            # Re-stamp content_sha only when the source itself was updated. A local
            # export is a working copy; it must not pretend the remote source changed.
            for kind, repo in self._repos.items():
                for record in await repo.find(
                        {"org_id": hub.org_id, "hub_id": hub.hub_id}):
                    path = self._export_path(hub, kind, record)
                    if path in changes and changes[path] is not None:
                        record.content_sha = blob_sha(changes[path])
                        record.source_filename = path
                        record.dirty = False
                        await repo.save(record)

        hub.last_export_at = time.time()
        hub.updated_at = time.time()
        if not local_export:
            hub.last_commit_sha = result.commit_sha
        await self._hubs.save(hub)
        return result

    async def _prune_remote(self, hub: HubRecord, provider: Any,
                            live: set[str]) -> list[Change]:
        """Delete definition files with no backing record.

        Definition directories only — the scripts directory is never pruned, because it
        holds arbitrary executables that may be referenced by things Zidane does not model.
        """
        prunable = {kind: hub.dir_for(kind)
                    for kind in ("workflow", "config_map", "schedule")}
        changes: list[Change] = []
        for file in await provider.list_files():
            if file.path in live or not file.path.endswith(DEFINITION_SUFFIXES):
                continue
            for kind, directory in prunable.items():
                if file.path.startswith(f"{directory}/"):
                    changes.append(Change(kind, file.path.rsplit("/", 1)[-1], "deleted",
                                          file.path, "no backing record"))
                    break
        return changes

    def _export_path(self, hub: HubRecord, kind: str, record: Any) -> str:
        """Round-trip to the exact source file, or a slug for UI-created records."""
        if record.source_filename:
            return record.source_filename
        directory = hub.dir_for(kind)
        if kind == "script":
            # A script's name *is* its filename — import sets it from the basename — so
            # the export path must end with exactly that name. Appending an extension to
            # a name that already has one produces `build.sh.sh`, and the next import
            # then reads it as a different script, creating a duplicate and pruning the
            # original. Round-trip stability depends on this.
            return _script_export_path(hub, record)
        if kind == "skill":
            return f"{directory}/{_slug(record.name)}/SKILL.md"
        return f"{directory}/{_slug(record.name)}.yaml"

    def _serialize(self, kind: str, record: Any) -> str:
        if kind == "script":
            return record.content
        if kind == "skill":
            return render_skill_markdown(record)
        if kind == "config_map":
            return _dump(serialize_config_map(record))
        if kind == "workflow":
            return _dump(serialize_workflow(record))
        return _dump(serialize_schedule(record))

    # ================================================================== status

    async def status(self, hub: HubRecord) -> dict[str, Any]:
        provider = self._provider_factory(hub)
        try:
            head = await provider.head_sha()
            reachable, error = True, ""
        except HubError as exc:
            head, reachable, error = "", False, str(exc)

        dirty: list[dict[str, str]] = []
        for kind, repo in self._repos.items():
            for record in await repo.find({"org_id": hub.org_id, "hub_id": hub.hub_id}):
                if record.dirty:
                    dirty.append({"kind": kind, "name": record.name})
        return {
            "hub_id": hub.hub_id, "name": hub.name, "reachable": reachable,
            "error": error, "head_sha": head, "known_sha": hub.last_commit_sha,
            "behind": bool(head and hub.last_commit_sha and head != hub.last_commit_sha),
            "dirty": dirty, "read_only": hub.read_only,
            "last_import_at": hub.last_import_at, "last_export_at": hub.last_export_at,
        }


# --------------------------------------------------------------------- serializers

def serialize_config_map(record: Any) -> dict[str, Any]:
    """Sensitive values are replaced here, in the serializer, so no export path can
    forget. `test_export_never_writes_a_secret_value` guards it."""
    entries = []
    for entry in record.entries:
        item: dict[str, Any] = {"key": entry.key}
        if entry.sensitive:
            item["sensitive"] = True
            item["value"] = SECRET_PLACEHOLDER
        else:
            item["value"] = entry.value
        entries.append(item)
    payload = {"name": record.name, "entries": entries}
    if record.description:
        payload["description"] = record.description
    return payload


def serialize_workflow(record: Any) -> dict[str, Any]:
    data = record.to_dict()
    for key in ("workflow_id", "org_id", "hub_id", "created_at", "updated_at",
                "content_sha", "dirty", "source_filename"):
        data.pop(key, None)
    for step in data.get("steps", []):
        # Drop empties so the committed YAML stays readable in review.
        for key in [k for k, v in step.items() if v in ("", [], {}, None)]:
            step.pop(key)
        step.pop("position", None)
        retry = step.get("retry")
        if retry and retry.get("max_attempts", 1) <= 1:
            step.pop("retry", None)
    if not data.get("notification"):
        data.pop("notification", None)
    concurrency = data.get("concurrency") or {}
    if not concurrency.get("group"):
        data.pop("concurrency", None)
    if not data.get("state"):
        data.pop("state", None)
    return data


def serialize_schedule(record: Any) -> dict[str, Any]:
    trigger = {"kind": record.trigger.kind}
    if record.trigger.kind == "cron":
        trigger["expr"] = record.trigger.expr
        trigger["timezone"] = record.trigger.timezone
    else:
        trigger["seconds"] = record.trigger.seconds
    payload: dict[str, Any] = {
        "name": record.name, "workflow": record.workflow_ref,
        "enabled": record.enabled, "trigger": trigger,
        "misfire_policy": record.misfire_policy,
    }
    if record.inputs:
        payload["inputs"] = record.inputs
    if record.description:
        payload["description"] = record.description
    return payload


def render_manifest(hub: HubRecord, scripts: list[Any]) -> str:
    entries = []
    for record in sorted(scripts, key=lambda s: s.name):
        path = record.source_filename or _script_export_path(hub, record)
        entries.append({
            "id": record.script_id,
            "path": path,
            "script_type": script_type_name(record.script_type),
            "required_labels": record.required_labels,
            "inputs": [_io_out(p) for p in record.inputs],
            "outputs": [_io_out(p) for p in record.outputs],
            "default_timeout": record.default_timeout,
        })
    return json.dumps({"version": 1, "scripts": entries}, indent=2, sort_keys=False) + "\n"


# ------------------------------------------------------------------------- helpers

def _dump(data: dict[str, Any]) -> str:
    return yaml.safe_dump(data, sort_keys=False, default_flow_style=False,
                          allow_unicode=True)


def _parse_entries(raw: Any) -> list[ConfigEntry]:
    entries: list[ConfigEntry] = []
    for item in raw or []:
        if not isinstance(item, dict) or not item.get("key"):
            raise ValueError("each config-map entry needs a 'key'")
        entries.append(ConfigEntry(key=str(item["key"]),
                                   value=str(item.get("value", "")),
                                   sensitive=bool(item.get("sensitive", False))))
    return entries


def _apply_schedule(record: Any, data: dict[str, Any]) -> None:
    from app.core.schedules import MISFIRE_POLICIES, TriggerSpec, compute_next

    raw = data.get("trigger") or {}
    record.workflow_ref = str(data.get("workflow", record.workflow_ref))
    record.description = str(data.get("description", ""))
    record.enabled = bool(data.get("enabled", True))
    record.trigger = TriggerSpec(
        kind=str(raw.get("kind", "cron")).lower(), expr=str(raw.get("expr", "")),
        seconds=int(raw.get("seconds", 0) or 0),
        timezone=str(raw.get("timezone", "UTC")))
    record.inputs = {str(k): str(v) for k, v in (data.get("inputs") or {}).items()}
    policy = str(data.get("misfire_policy", "fire_once"))
    record.misfire_policy = policy if policy in MISFIRE_POLICIES else "fire_once"
    # Recompute the next fire from the imported trigger, but keep last_fire_at so a
    # re-import does not make an already-fired slot look due again.
    record.next_fire_at = compute_next(record.trigger, time.time())


def _key_field(kind: str) -> str:
    return {"script": "script_id", "skill": "skill_id", "workflow": "workflow_id",
            "config_map": "config_map_id", "schedule": "schedule_id"}[kind]


_EXTENSIONS = {1: ".bat", 2: ".py", 3: ".sh", 4: ".ps1", 5: ".rb", 6: ".pl"}


def _extension_for(script_type: int) -> str:
    return _EXTENSIONS.get(int(script_type), ".sh")


def _script_export_path(hub: HubRecord, record: Any) -> str:
    directory = hub.dir_for("script")
    filename = record.name if _has_extension(record.name) else (
        f"{_slug(record.name)}{_extension_for(record.script_type)}")
    return f"{directory}/{script_type_name(record.script_type)}/{filename}"


def _has_extension(name: str) -> bool:
    lowered = name.lower()
    return any(lowered.endswith(ext) for ext in (*_EXTENSIONS.values(), ".cmd", ".bash"))


def _slug(name: str) -> str:
    cleaned = "".join(c if c.isalnum() or c in "-_." else "-" for c in name.lower())
    while "--" in cleaned:
        cleaned = cleaned.replace("--", "-")
    return cleaned.strip("-") or "unnamed"


def _io(param: Any) -> dict[str, Any]:
    if isinstance(param, str):
        return {"key": param}
    allowed = {"key", "label", "default", "required"}
    return {k: v for k, v in dict(param).items() if k in allowed}


def _io_out(param: Any) -> dict[str, Any]:
    data = {"key": param.key}
    if param.label:
        data["label"] = param.label
    if param.default:
        data["default"] = param.default
    if param.required:
        data["required"] = True
    return data


__all__ = ["Change", "HubSync", "SyncResult", "SCRIPT_TYPE_NAMES",
           "render_manifest", "serialize_config_map", "serialize_schedule",
           "serialize_workflow"]
