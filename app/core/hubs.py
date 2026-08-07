"""Hubs — git repositories holding shared scripts, skills, workflows, config-maps and
schedulers — and the resolver that turns a reference string into a concrete record.

Two rules from docs/design/04-hub-sync.md drive everything here:

* **Git owns structure, the backend owns secrets.**
* **Resolution is deterministic and, once an execution launches, frozen.** Re-prioritising
  hubs or re-importing a changed script must not retroactively alter a running or replayed
  execution.
"""
from __future__ import annotations

import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.repository import Repository

logger = logging.getLogger("zidane.hubs")

OFFICIAL_HUB_NAME = "official"
OFFICIAL_PRIORITY = 1000
DEFAULT_PRIORITY = 100

# Resource kinds a hub can carry, and the directory each lives in by default.
KIND_DIRS = {
    "script": "scripts",
    "skill": "skills",
    "workflow": "workflows",
    "config_map": "configmaps",
    "schedule": "schedulers",
}
KINDS = tuple(KIND_DIRS)


@dataclass
class HubRecord:
    hub_id: str
    org_id: str
    name: str                       # used to qualify refs: "mstr/scripts/build.py"
    kind: str = "private"           # official | private
    provider: str = "github"        # git | github | gitlab | folder
    repo: str = ""                  # git URL, or owner/repo for legacy GitHub API hubs
    branch: str = "main"
    root_path: str = ""             # subdirectory, when the hub is not at repo root
    folder_path: str = ""           # for provider == "folder"
    auth_mode: str = "public"       # token | public
    token: str = ""                 # write-only through the API
    priority: int = DEFAULT_PRIORITY  # lower wins on bare-name resolution
    read_only: bool = False
    owner: str = ""                 # empty means org-wide
    paths: dict[str, str] = field(default_factory=dict)  # kind -> directory override
    auto_import: bool = False
    webhook_secret: str = ""
    last_import_at: float = 0.0
    last_export_at: float = 0.0
    last_commit_sha: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def public_dict(self) -> dict[str, Any]:
        data = self.to_dict()
        # The access token is write-only, exactly like a config-map secret.
        data["token"] = ""
        data["has_token"] = bool(self.token)
        data["webhook_secret"] = ""
        data["has_webhook_secret"] = bool(self.webhook_secret)
        return data

    def dir_for(self, kind: str) -> str:
        """Directory for a resource kind, honouring a per-hub override so a team can
        attach an existing repo without reshaping it."""
        directory = self.paths.get(kind) or KIND_DIRS[kind]
        root = self.root_path.strip("/")
        return f"{root}/{directory}".strip("/") if root else directory


class HubRepository(Repository[HubRecord]):
    collection = "hubs"
    key_field = "hub_id"

    def _decode(self, data: dict[str, Any]) -> HubRecord:
        return HubRecord(
            hub_id=data["hub_id"], org_id=data.get("org_id", ""),
            name=data.get("name", ""), kind=data.get("kind", "private"),
            provider=data.get("provider", "github"), repo=data.get("repo", ""),
            branch=data.get("branch", "main"), root_path=data.get("root_path", ""),
            folder_path=data.get("folder_path", ""),
            auth_mode=data.get("auth_mode", "public"), token=data.get("token", ""),
            priority=int(data.get("priority", DEFAULT_PRIORITY)),
            read_only=bool(data.get("read_only", False)),
            owner=data.get("owner", ""),
            paths={str(k): str(v) for k, v in (data.get("paths") or {}).items()},
            auto_import=bool(data.get("auto_import", False)),
            webhook_secret=data.get("webhook_secret", ""),
            last_import_at=data.get("last_import_at", 0.0),
            last_export_at=data.get("last_export_at", 0.0),
            last_commit_sha=data.get("last_commit_sha", ""),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, name: str, **kwargs: Any) -> HubRecord:
        if await self.get_by_name(org_id, name):
            raise ValueError(f"hub {name!r} already exists")
        return await self.save(HubRecord(hub_id=str(uuid.uuid4()), org_id=org_id,
                                         name=name, **kwargs))

    async def get_by_name(self, org_id: str, name: str) -> HubRecord | None:
        return await self.find_one({"org_id": org_id, "name": name})

    async def list_for_org(self, org_id: str) -> list[HubRecord]:
        """Ordered by resolution priority — lowest first, so callers can walk the list."""
        return await self.find({"org_id": org_id},
                               sort_key=lambda h: (h.priority, h.name.lower()))

    async def ensure_local_hub(self, org_id: str) -> HubRecord:
        """The implicit hub that UI-created resources belong to before any git repo is
        attached. Keeps `hub_id` non-null everywhere without forcing a repo on day one."""
        existing = await self.get_by_name(org_id, "local")
        if existing is not None:
            return existing
        return await self.save(HubRecord(hub_id="local", org_id=org_id, name="local",
                                         provider="folder", priority=0))


# --------------------------------------------------------------------------- resolution

@dataclass
class ResolvedRef:
    kind: str
    name: str
    hub_id: str
    hub_name: str
    record: Any
    ambiguous_in: list[str] = field(default_factory=list)

    @property
    def qualified(self) -> str:
        return f"{self.hub_name}/{KIND_DIRS[self.kind]}/{self.name}"


class RefNotFound(LookupError):
    def __init__(self, ref: str, searched: list[str]):
        super().__init__(f"{ref!r} not found in hubs: {', '.join(searched) or 'none'}")
        self.ref = ref
        self.searched = searched


def parse_ref(ref: str, default_kind: str = "script") -> tuple[str, str, str]:
    """Split a reference into `(hub_name, kind, name)`; empty hub means "bare".

    Accepted shapes, all of which appear in real definitions:
        script:build.sh                 -> ("",     "script",   "build.sh")
        script:mstr/scripts/build.sh    -> ("mstr", "script",   "build.sh")
        skill:mstr/log-triage           -> ("mstr", "skill",    "log-triage")
        mstr/workflows/nightly          -> ("mstr", "workflow", "nightly")
        build.sh                        -> ("",     <default>,  "build.sh")
    """
    kind = default_kind
    body = ref.strip()
    if ":" in body:
        prefix, _, rest = body.partition(":")
        if prefix in KINDS:
            kind, body = prefix, rest.strip()

    parts = [p for p in body.split("/") if p]
    if not parts:
        return "", kind, ""
    if len(parts) == 1:
        return "", kind, parts[0]

    name = parts[-1]
    # A directory segment names the kind and is authoritative over the prefix, so
    # "mstr/workflows/nightly" resolves as a workflow even with no explicit prefix.
    dir_to_kind = {directory: k for k, directory in KIND_DIRS.items()}
    hub_parts = parts[:-1]
    if hub_parts and hub_parts[-1] in dir_to_kind:
        kind = dir_to_kind[hub_parts[-1]]
        hub_parts = hub_parts[:-1]
    return ("/".join(hub_parts), kind, name)


class ResourceResolver:
    """Resolves references against a user's hubs in priority order."""

    def __init__(self, hubs: HubRepository, repositories: dict[str, Any]):
        self._hubs = hubs
        self._repos = repositories  # kind -> repository exposing get_by_name/find_one

    async def resolve(self, org_id: str, ref: str,
                      default_kind: str = "script") -> ResolvedRef:
        hub_name, kind, name = parse_ref(ref, default_kind)
        if not name:
            raise RefNotFound(ref, [])
        repo = self._repos.get(kind)
        if repo is None:
            raise RefNotFound(ref, [])

        hubs = await self._hubs.list_for_org(org_id)
        if hub_name:
            hub = next((h for h in hubs if h.name == hub_name), None)
            if hub is None:
                raise RefNotFound(ref, [h.name for h in hubs])
            record = await self._lookup(repo, org_id, hub.hub_id, name)
            if record is None:
                raise RefNotFound(ref, [hub.name])
            return ResolvedRef(kind=kind, name=name, hub_id=hub.hub_id,
                               hub_name=hub.name, record=record)

        # Bare name: first hit by ascending priority wins, but every hit is reported so
        # the caller can surface an ambiguity lint instead of hiding the shadowing.
        hits: list[tuple[HubRecord, Any]] = []
        for hub in hubs:
            record = await self._lookup(repo, org_id, hub.hub_id, name)
            if record is not None:
                hits.append((hub, record))
        if not hits:
            raise RefNotFound(ref, [h.name for h in hubs])
        hub, record = hits[0]
        return ResolvedRef(kind=kind, name=name, hub_id=hub.hub_id, hub_name=hub.name,
                           record=record,
                           ambiguous_in=[h.name for h, _ in hits] if len(hits) > 1 else [])

    async def try_resolve(self, org_id: str, ref: str,
                          default_kind: str = "script") -> ResolvedRef | None:
        try:
            return await self.resolve(org_id, ref, default_kind)
        except RefNotFound:
            return None

    @staticmethod
    async def _lookup(repo: Any, org_id: str, hub_id: str, name: str) -> Any:
        record = await repo.find_one({"org_id": org_id, "hub_id": hub_id, "name": name})
        if record is not None:
            return record
        # Fall back to the repo-relative path, so a step may reference
        # "scripts/shell/build.sh" as written in the workflow YAML.
        return await repo.find_one({"org_id": org_id, "hub_id": hub_id, "path": name})
