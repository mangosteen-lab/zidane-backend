"""Skills — Markdown descriptions of a task that the compiler turns into scripts.

This module is **storage and parsing only**. The compiler and its plan cache live in
`app/core/skill_compiler.py` (docs/design/05-skills-llm.md); a skill imported from a hub
is a first-class record before any LLM is involved, which is what lets a hub round-trip
cleanly today and lets the compiler be added without touching sync.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

import yaml

from app.core.agents import normalize_labels
from app.core.repository import Repository

VALID_MODES = ("compiled", "dynamic")


@dataclass
class SkillFrontmatter:
    name: str = ""
    description: str = ""
    required_labels: dict[str, str] = field(default_factory=dict)
    mode: str = "compiled"
    inputs: list[dict[str, Any]] = field(default_factory=list)
    outputs: list[dict[str, Any]] = field(default_factory=list)
    allowed_scripts: list[str] = field(default_factory=list)
    timeout: int = 900

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SkillRecord:
    skill_id: str
    org_id: str
    hub_id: str
    name: str
    description: str = ""
    body_md: str = ""
    frontmatter: SkillFrontmatter = field(default_factory=SkillFrontmatter)
    path: str = ""
    source_filename: str = ""
    content_sha: str = ""
    dirty: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def required_labels(self) -> dict[str, str]:
        return self.frontmatter.required_labels


class SkillParseError(ValueError):
    pass


def parse_skill_markdown(text: str) -> tuple[SkillFrontmatter, str]:
    """Split a `SKILL.md` into its YAML frontmatter and Markdown body.

    Frontmatter is required: a skill with no declared inputs, outputs or required labels
    cannot be validated or scheduled, and silently accepting one would push the failure
    all the way to dispatch.
    """
    stripped = text.lstrip()
    if not stripped.startswith("---"):
        raise SkillParseError("SKILL.md must start with a YAML frontmatter block")
    parts = stripped.split("---", 2)
    if len(parts) < 3:
        raise SkillParseError("unterminated frontmatter block")
    try:
        data = yaml.safe_load(parts[1]) or {}
    except yaml.YAMLError as exc:
        raise SkillParseError(f"invalid frontmatter YAML: {exc}") from exc
    if not isinstance(data, dict):
        raise SkillParseError("frontmatter must be a mapping")

    mode = str(data.get("mode", "compiled")).lower()
    if mode not in VALID_MODES:
        raise SkillParseError(f"mode must be one of {VALID_MODES}, got {mode!r}")

    frontmatter = SkillFrontmatter(
        name=str(data.get("name", "")).strip(),
        description=str(data.get("description", "")).strip(),
        required_labels=normalize_labels(data.get("required_labels")),
        mode=mode,
        inputs=[_io(p) for p in data.get("inputs", []) or []],
        outputs=[_io(p) for p in data.get("outputs", []) or []],
        allowed_scripts=[str(s) for s in data.get("allowed_scripts", []) or []],
        timeout=int(data.get("timeout", 900) or 900))
    if not frontmatter.name:
        raise SkillParseError("frontmatter must declare a name")
    return frontmatter, parts[2].strip()


def render_skill_markdown(record: SkillRecord) -> str:
    frontmatter = {
        "name": record.frontmatter.name or record.name,
        "description": record.frontmatter.description or record.description,
        "required_labels": record.frontmatter.required_labels,
        "mode": record.frontmatter.mode,
        "inputs": record.frontmatter.inputs,
        "outputs": record.frontmatter.outputs,
        "allowed_scripts": record.frontmatter.allowed_scripts,
        "timeout": record.frontmatter.timeout,
    }
    clean = {k: v for k, v in frontmatter.items() if v not in (None, [], {}, "")}
    header = yaml.safe_dump(clean, sort_keys=False, default_flow_style=False).strip()
    return f"---\n{header}\n---\n\n{record.body_md.strip()}\n"


def _io(item: Any) -> dict[str, Any]:
    if isinstance(item, str):
        return {"key": item}
    if isinstance(item, dict):
        return {str(k): v for k, v in item.items()}
    return {"key": str(item)}


class SkillRepository(Repository[SkillRecord]):
    collection = "skills"
    key_field = "skill_id"

    def _decode(self, data: dict[str, Any]) -> SkillRecord:
        raw = data.get("frontmatter") or {}
        return SkillRecord(
            skill_id=data["skill_id"], org_id=data.get("org_id", ""),
            hub_id=data.get("hub_id", ""), name=data.get("name", ""),
            description=data.get("description", ""),
            body_md=data.get("body_md", ""),
            frontmatter=SkillFrontmatter(
                name=raw.get("name", ""), description=raw.get("description", ""),
                required_labels=normalize_labels(raw.get("required_labels")),
                mode=raw.get("mode", "compiled"),
                inputs=[dict(p) for p in raw.get("inputs", [])],
                outputs=[dict(p) for p in raw.get("outputs", [])],
                allowed_scripts=[str(s) for s in raw.get("allowed_scripts", [])],
                timeout=int(raw.get("timeout", 900) or 900)),
            path=data.get("path", ""),
            source_filename=data.get("source_filename", ""),
            content_sha=data.get("content_sha", ""),
            dirty=bool(data.get("dirty", False)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, hub_id: str, name: str,
                     frontmatter: SkillFrontmatter, body_md: str,
                     **kwargs: Any) -> SkillRecord:
        return await self.save(SkillRecord(
            skill_id=str(uuid.uuid4()), org_id=org_id, hub_id=hub_id, name=name,
            description=frontmatter.description, frontmatter=frontmatter,
            body_md=body_md, **kwargs))

    async def get_by_name(self, org_id: str, name: str,
                          hub_id: str | None = None) -> SkillRecord | None:
        query: dict[str, Any] = {"org_id": org_id, "name": name}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find_one(query)

    async def list_for_org(self, org_id: str,
                           hub_id: str | None = None) -> list[SkillRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find(query, sort_key=lambda s: s.name.lower())
