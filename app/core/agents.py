"""Durable agent records.

This is the half of an agent that survives disconnects: its id, labels, capacity and
history. Live connection state (socket, in-flight slots, resource pressure) lives in
`app.core.registry` and is rebuilt from heartbeats.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.repository import Repository


def normalize_labels(labels: Any) -> dict[str, str]:
    """Coerce arbitrary label input to a flat str->str map, dropping empty keys."""
    if not isinstance(labels, dict):
        return {}
    out: dict[str, str] = {}
    for key, value in labels.items():
        key = str(key).strip()
        if key:
            out[key] = str(value).strip()
    return out


def matches_selector(labels: dict[str, str], selector: dict[str, str]) -> bool:
    """Every key=value in `selector` must be present in `labels`, compared
    case-insensitively on both sides. An empty selector matches everything."""
    if not selector:
        return True
    lowered = {str(k).lower(): str(v).lower() for k, v in labels.items()}
    return all(lowered.get(str(k).lower()) == str(v).lower() for k, v in selector.items())


def coerce_machine_version(value: Any) -> int:
    """A user-defined YYYYMMDDXX number; anything unparseable means 'unset'."""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return 0
    return parsed if parsed > 0 else 0


@dataclass
class AgentRecord:
    agent_id: str
    org_id: str
    owner: str = ""
    name: str = ""
    hostname: str = ""
    ip: str = ""
    os: str = "unknown"
    arch: str = ""
    container: bool = False

    labels: dict[str, str] = field(default_factory=dict)
    capacity: int = 1
    disabled: bool = False

    agent_version: str = ""
    version_code: int = 0
    machine_version: int = 0
    auto_upgrade: bool = False
    upgrade_channel: str = "stable"
    commit: str = ""

    status: str = "OFFLINE"
    last_seen_at: float = 0.0
    first_registered_at: float = field(default_factory=time.time)
    last_upgrade_status: str = ""
    last_upgrade_message: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AgentRepository(Repository[AgentRecord]):
    collection = "agents"
    key_field = "agent_id"

    def _decode(self, data: dict[str, Any]) -> AgentRecord:
        return AgentRecord(
            agent_id=data["agent_id"], org_id=data.get("org_id", ""),
            owner=data.get("owner", ""), name=data.get("name", ""),
            hostname=data.get("hostname", ""), ip=data.get("ip", ""),
            os=data.get("os", "unknown"), arch=data.get("arch", ""),
            container=bool(data.get("container", False)),
            labels=normalize_labels(data.get("labels")),
            capacity=int(data.get("capacity", 1)),
            disabled=bool(data.get("disabled", False)),
            agent_version=str(data.get("agent_version", "")),
            version_code=int(data.get("version_code", 0)),
            machine_version=coerce_machine_version(data.get("machine_version")),
            auto_upgrade=bool(data.get("auto_upgrade", False)),
            upgrade_channel=data.get("upgrade_channel", "stable"),
            commit=data.get("commit", ""),
            status=data.get("status", "OFFLINE"),
            last_seen_at=data.get("last_seen_at", 0.0),
            first_registered_at=data.get("first_registered_at", time.time()),
            last_upgrade_status=data.get("last_upgrade_status", ""),
            last_upgrade_message=data.get("last_upgrade_message", ""),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, owner: str, **kwargs: Any) -> AgentRecord:
        record = AgentRecord(agent_id=str(uuid.uuid4()), org_id=org_id, owner=owner, **kwargs)
        return await self.save(record)

    async def list_for_org(self, org_id: str) -> list[AgentRecord]:
        return await self.find({"org_id": org_id}, sort_key=lambda a: a.name.lower())

    async def touch(self, agent_id: str, **fields: Any) -> AgentRecord | None:
        record = await self.get(agent_id)
        if record is None:
            return None
        for key, value in fields.items():
            if hasattr(record, key):
                setattr(record, key, value)
        record.updated_at = time.time()
        return await self.save(record)

    async def distinct_labels(self, org_id: str) -> dict[str, list[str]]:
        """Every label key and the values seen for it — powers the UI's selector picker
        and the LLM's `list_agent_labels` tool, so generated selectors match real agents."""
        out: dict[str, set[str]] = {}
        for agent in await self.list_for_org(org_id):
            for key, value in agent.labels.items():
                out.setdefault(key, set()).add(value)
        return {key: sorted(values) for key, values in sorted(out.items())}
