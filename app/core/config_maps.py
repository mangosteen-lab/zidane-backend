"""Config-maps: shared key/value config, with secret values kept out of git and out of
every read API.

Two invariants, both enforced here rather than at call sites so a future code path cannot
forget them:

* `public_dict()` never returns a sensitive value — only `has_value`.
* `update()` treats a blank incoming value for an existing sensitive key as "unchanged",
  which is what lets the UI round-trip a form without wiping every credential.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.repository import Repository


@dataclass
class ConfigEntry:
    key: str
    value: str = ""
    sensitive: bool = False


@dataclass
class ConfigMapRecord:
    config_map_id: str
    org_id: str
    hub_id: str
    name: str
    description: str = ""
    entries: list[ConfigEntry] = field(default_factory=list)
    source_filename: str = ""
    content_sha: str = ""
    dirty: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def values(self) -> dict[str, str]:
        return {e.key: e.value for e in self.entries}

    def as_env(self) -> dict[str, dict[str, Any]]:
        return {e.key: {"value": e.value, "sensitive": e.sensitive} for e in self.entries}

    def public_dict(self) -> dict[str, Any]:
        return {
            "config_map_id": self.config_map_id, "org_id": self.org_id,
            "hub_id": self.hub_id, "name": self.name, "description": self.description,
            "entries": [{"key": e.key,
                         "value": "" if e.sensitive else e.value,
                         "sensitive": e.sensitive,
                         "has_value": bool(e.value)} for e in self.entries],
            "source_filename": self.source_filename,
            "created_at": self.created_at, "updated_at": self.updated_at,
        }

    def secret_values(self) -> list[str]:
        return [e.value for e in self.entries if e.sensitive and e.value]


class ConfigMapRepository(Repository[ConfigMapRecord]):
    collection = "config_maps"
    key_field = "config_map_id"

    def _decode(self, data: dict[str, Any]) -> ConfigMapRecord:
        return ConfigMapRecord(
            config_map_id=data["config_map_id"], org_id=data.get("org_id", ""),
            hub_id=data.get("hub_id", ""), name=data.get("name", ""),
            description=data.get("description", ""),
            entries=[ConfigEntry(key=e["key"], value=e.get("value", ""),
                                 sensitive=bool(e.get("sensitive", False)))
                     for e in data.get("entries", [])],
            source_filename=data.get("source_filename", ""),
            content_sha=data.get("content_sha", ""),
            dirty=bool(data.get("dirty", False)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, hub_id: str, name: str,
                     entries: list[ConfigEntry], description: str = "") -> ConfigMapRecord:
        return await self.save(ConfigMapRecord(
            config_map_id=str(uuid.uuid4()), org_id=org_id, hub_id=hub_id, name=name,
            entries=entries, description=description))

    async def get_by_name(self, org_id: str, name: str,
                          hub_id: str | None = None) -> ConfigMapRecord | None:
        query = {"org_id": org_id, "name": name}
        if hub_id is not None:
            query["hub_id"] = hub_id
        return await self.find_one(query)

    async def list_for_org(self, org_id: str) -> list[ConfigMapRecord]:
        return await self.find({"org_id": org_id}, sort_key=lambda c: c.name.lower())

    async def update(self, config_map_id: str, name: str, entries: list[ConfigEntry],
                     description: str = "") -> ConfigMapRecord | None:
        record = await self.get(config_map_id)
        if record is None:
            return None
        stored = record.values()
        for entry in entries:
            if entry.sensitive and not entry.value and entry.key in stored:
                entry.value = stored[entry.key]
        record.name = name
        record.entries = entries
        record.description = description
        record.dirty = True
        record.updated_at = time.time()
        return await self.save(record)

    async def import_merge(self, org_id: str, hub_id: str, name: str,
                           entries: list[ConfigEntry], description: str = "",
                           source_filename: str = "") -> tuple[ConfigMapRecord, bool]:
        """Git import. The file is authoritative for the **key set**; the backend stays
        authoritative for **values**, because git only ever carries `xxx` placeholders
        for secrets and a naive import would wipe every credential."""
        existing = await self.find_one(
            {"org_id": org_id, "hub_id": hub_id, "name": name})
        stored = existing.values() if existing else {}
        merged = [ConfigEntry(key=e.key, value=stored.get(e.key, e.value),
                              sensitive=e.sensitive) for e in entries]
        if existing is not None:
            existing.entries = merged
            existing.description = description
            existing.source_filename = source_filename or existing.source_filename
            existing.dirty = False
            existing.updated_at = time.time()
            return await self.save(existing), False
        record = await self.create(org_id, hub_id, name, merged, description)
        record.source_filename = source_filename
        return await self.save(record), True


def build_resolver(repo: ConfigMapRepository):
    """Adapter the engine binds config-map keys through."""

    async def resolve(org_id: str, name: str) -> dict[str, dict[str, Any]] | None:
        record = await repo.get_by_name(org_id, name)
        return record.as_env() if record is not None else None

    return resolve
