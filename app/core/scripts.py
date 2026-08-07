"""Scripts — executable files stored in a hub."""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.agents import normalize_labels
from app.core.repository import Repository

# Wire values, shared with the agent. Do not renumber.
SCRIPT_TYPE_BAT = 1
SCRIPT_TYPE_PYTHON = 2
SCRIPT_TYPE_SHELL = 3
SCRIPT_TYPE_POWERSHELL = 4
SCRIPT_TYPE_RUBY = 5
SCRIPT_TYPE_PERL = 6

SCRIPT_TYPE_NAMES = {
    SCRIPT_TYPE_BAT: "bat",
    SCRIPT_TYPE_PYTHON: "python",
    SCRIPT_TYPE_SHELL: "shell",
    SCRIPT_TYPE_POWERSHELL: "powershell",
    SCRIPT_TYPE_RUBY: "ruby",
    SCRIPT_TYPE_PERL: "perl",
}
SCRIPT_TYPE_BY_NAME = {name: value for value, name in SCRIPT_TYPE_NAMES.items()}

_EXTENSIONS = {
    ".bat": SCRIPT_TYPE_BAT, ".cmd": SCRIPT_TYPE_BAT,
    ".py": SCRIPT_TYPE_PYTHON,
    ".sh": SCRIPT_TYPE_SHELL, ".bash": SCRIPT_TYPE_SHELL,
    ".ps1": SCRIPT_TYPE_POWERSHELL,
    ".rb": SCRIPT_TYPE_RUBY,
    ".pl": SCRIPT_TYPE_PERL,
}


def script_type_from_path(path: str) -> int:
    lowered = (path or "").lower()
    for extension, value in _EXTENSIONS.items():
        if lowered.endswith(extension):
            return value
    return SCRIPT_TYPE_SHELL


def script_type_name(value: int) -> str:
    return SCRIPT_TYPE_NAMES.get(int(value), "shell")


def extension_for(script_type: int) -> str:
    for extension, value in _EXTENSIONS.items():
        if value == int(script_type):
            return extension
    return ".sh"


def normalize_script_name(name: str, script_type: int) -> str:
    """Give a script name the extension its type implies.

    In a hub a script's identity **is** its filename — import derives the name from the
    basename. If a UI-created script were stored as `cleanup` it would export to
    `cleanup.sh` and re-import as a *different* script, creating a duplicate and pruning
    the original. Normalizing at creation keeps name and filename equal from birth, so
    references stay stable and the git round trip converges.
    """
    name = (name or "").strip()
    if not name:
        return name
    if any(name.lower().endswith(extension) for extension in _EXTENSIONS):
        return name
    return f"{name}{extension_for(script_type)}"


def coerce_script_type(value: Any) -> int:
    """Accept either the wire integer or a friendly name, since YAML authors write
    `script_type: python` and the protocol carries `2`."""
    if isinstance(value, str):
        name = value.strip().lower()
        if name in SCRIPT_TYPE_BY_NAME:
            return SCRIPT_TYPE_BY_NAME[name]
        if name.isdigit():
            value = int(name)
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return SCRIPT_TYPE_SHELL
    return parsed if parsed in SCRIPT_TYPE_NAMES else SCRIPT_TYPE_SHELL


@dataclass
class IOParam:
    key: str
    label: str = ""
    default: str = ""
    required: bool = False


@dataclass
class ScriptRecord:
    script_id: str
    org_id: str
    hub_id: str
    name: str
    content: str = ""
    script_type: int = SCRIPT_TYPE_SHELL
    path: str = ""
    description: str = ""
    inputs: list[IOParam] = field(default_factory=list)
    outputs: list[IOParam] = field(default_factory=list)
    # Prerequisites the script declares. Merged into a step's selector at dispatch, so a
    # workflow author reusing a hub script inherits its constraints automatically.
    required_labels: dict[str, str] = field(default_factory=dict)
    default_timeout: int = 1800
    source_filename: str = ""
    content_sha: str = ""
    dirty: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class ScriptRepository(Repository[ScriptRecord]):
    collection = "scripts"
    key_field = "script_id"

    def _decode(self, data: dict[str, Any]) -> ScriptRecord:
        return ScriptRecord(
            script_id=data["script_id"], org_id=data.get("org_id", ""),
            hub_id=data.get("hub_id", ""), name=data.get("name", ""),
            content=data.get("content", ""),
            script_type=coerce_script_type(data.get("script_type")),
            path=data.get("path", ""), description=data.get("description", ""),
            inputs=[IOParam(**p) for p in data.get("inputs", [])],
            outputs=[IOParam(**p) for p in data.get("outputs", [])],
            required_labels=normalize_labels(data.get("required_labels")),
            default_timeout=int(data.get("default_timeout", 1800)),
            source_filename=data.get("source_filename", ""),
            content_sha=data.get("content_sha", ""),
            dirty=bool(data.get("dirty", False)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, hub_id: str, name: str, content: str,
                     script_type: Any = SCRIPT_TYPE_SHELL, **kwargs: Any) -> ScriptRecord:
        resolved_type = coerce_script_type(script_type)
        record = ScriptRecord(
            script_id=str(uuid.uuid4()), org_id=org_id, hub_id=hub_id,
            name=normalize_script_name(name, resolved_type),
            content=content, script_type=resolved_type, **kwargs)
        return await self.save(record)

    async def get_by_name(self, org_id: str, name: str,
                          hub_id: str | None = None) -> ScriptRecord | None:
        query: dict[str, Any] = {"org_id": org_id, "name": name}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find_one(query)

    async def list_for_org(self, org_id: str, hub_id: str | None = None) -> list[ScriptRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find(query, sort_key=lambda s: s.name.lower())
