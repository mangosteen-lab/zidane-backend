"""Workflow definitions — the stored graph of steps."""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.agents import normalize_labels
from app.core.repository import Repository
from app.core.scripts import SCRIPT_TYPE_SHELL, coerce_script_type

CONCURRENCY_POLICIES = ("queue", "skip", "cancel_previous")


@dataclass
class InputParam:
    key: str
    label: str = ""
    default: str = ""
    required: bool = False


@dataclass
class TargetSpec:
    """A named pool of agents a step runs on.

    `sticky` is the pivot of design decision D1: sticky targets reserve one agent for the
    whole execution (steps share a filesystem); non-sticky targets pick any matching agent
    per task and hold the slot only while it runs.
    """
    name: str
    selector: dict[str, str] = field(default_factory=dict)
    sticky: bool = False
    count: int = 1


@dataclass
class RetrySpec:
    max_attempts: int = 1
    backoff_seconds: int = 30
    on: list[str] = field(default_factory=lambda: ["FAILED", "LOST"])


@dataclass
class ConfigMapBinding:
    name: str
    keys: dict[str, str] = field(default_factory=dict)  # config-map key -> step env name


@dataclass
class StepSpec:
    name: str
    uses: str = ""                     # "script:<ref>" | "skill:<ref>" | "inline"
    target: str = ""
    script_type: int = SCRIPT_TYPE_SHELL
    script_content: str = ""           # only for uses == "inline"
    args: list[str] = field(default_factory=list)
    timeout: int = 1800
    input_mapping: dict[str, str] = field(default_factory=dict)
    output_mapping: dict[str, str] = field(default_factory=dict)
    config_maps: list[ConfigMapBinding] = field(default_factory=list)
    depends_on: list[str] = field(default_factory=list)
    when: str = ""
    for_each: str = ""
    selector_override: dict[str, str] = field(default_factory=dict)
    retry: RetrySpec = field(default_factory=RetrySpec)
    continue_on_error: bool = False
    position: dict[str, float] = field(default_factory=dict)

    @property
    def ref_kind(self) -> str:
        if not self.uses or self.uses == "inline":
            return "inline"
        return self.uses.split(":", 1)[0]

    @property
    def ref_name(self) -> str:
        if ":" not in self.uses:
            return ""
        return self.uses.split(":", 1)[1]


@dataclass
class NotificationSpec:
    enabled: bool = False
    on_events: list[str] = field(default_factory=lambda: ["COMPLETED", "FAILED", "TERMINATED"])
    email_enabled: bool = False
    webhook_url: str = ""
    script_ref: str = ""
    target: str = ""
    timeout: int = 300
    input_mapping: dict[str, str] = field(default_factory=dict)
    config_maps: list[ConfigMapBinding] = field(default_factory=list)


@dataclass
class ConcurrencySpec:
    group: str = ""
    policy: str = "queue"


@dataclass
class WorkflowRecord:
    workflow_id: str
    org_id: str
    hub_id: str
    name: str
    description: str = ""
    inputs: list[InputParam] = field(default_factory=list)
    state: dict[str, str] = field(default_factory=dict)
    targets: list[TargetSpec] = field(default_factory=list)
    steps: list[StepSpec] = field(default_factory=list)
    notification: NotificationSpec | None = None
    concurrency: ConcurrencySpec = field(default_factory=ConcurrencySpec)
    source_filename: str = ""
    content_sha: str = ""
    dirty: bool = False
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def target(self, name: str) -> TargetSpec | None:
        for spec in self.targets:
            if spec.name == name:
                return spec
        # An unnamed target is legal and means "any agent" — it keeps a one-step
        # workflow from needing boilerplate.
        return None

    def step(self, name: str) -> StepSpec | None:
        for spec in self.steps:
            if spec.name == name:
                return spec
        return None


# --------------------------------------------------------------------------- decoding

def decode_target(data: dict[str, Any]) -> TargetSpec:
    return TargetSpec(
        name=data.get("name", ""),
        selector=normalize_labels(data.get("selector")),
        sticky=bool(data.get("sticky", False)),
        count=max(1, int(data.get("count", 1) or 1)))


def decode_retry(data: Any) -> RetrySpec:
    if not isinstance(data, dict):
        return RetrySpec()
    return RetrySpec(
        max_attempts=max(1, int(data.get("max_attempts", 1) or 1)),
        backoff_seconds=max(0, int(data.get("backoff_seconds", 30) or 0)),
        on=[str(s).upper() for s in data.get("on", ["FAILED", "LOST"])])


def decode_config_maps(items: Any) -> list[ConfigMapBinding]:
    if not isinstance(items, list):
        return []
    return [ConfigMapBinding(name=item.get("name", ""),
                             keys={str(k): str(v) for k, v in (item.get("keys") or {}).items()})
            for item in items if isinstance(item, dict)]


def decode_step(data: dict[str, Any]) -> StepSpec:
    return StepSpec(
        name=data.get("name", ""),
        uses=data.get("uses", ""),
        target=data.get("target", ""),
        script_type=coerce_script_type(data.get("script_type")),
        script_content=data.get("script_content", ""),
        args=[str(a) for a in data.get("args", [])],
        timeout=int(data.get("timeout", 1800) or 1800),
        input_mapping={str(k): str(v) for k, v in (data.get("input_mapping") or {}).items()},
        output_mapping={str(k): str(v) for k, v in (data.get("output_mapping") or {}).items()},
        config_maps=decode_config_maps(data.get("config_maps")),
        depends_on=[str(d) for d in data.get("depends_on", [])],
        when=data.get("when", "") or data.get("condition", ""),
        for_each=data.get("for_each", ""),
        selector_override=normalize_labels(data.get("selector_override")),
        retry=decode_retry(data.get("retry")),
        continue_on_error=bool(data.get("continue_on_error", False)),
        position={str(k): float(v) for k, v in (data.get("position") or {}).items()})


def decode_notification(data: Any) -> NotificationSpec | None:
    if not isinstance(data, dict) or not data:
        return None
    return NotificationSpec(
        enabled=bool(data.get("enabled", False)),
        on_events=[str(e).upper() for e in
                   data.get("on_events", ["COMPLETED", "FAILED", "TERMINATED"])],
        email_enabled=bool(data.get("email_enabled", False)),
        webhook_url=data.get("webhook_url", ""),
        script_ref=data.get("script_ref", ""),
        target=data.get("target", ""),
        timeout=int(data.get("timeout", 300) or 300),
        input_mapping={str(k): str(v) for k, v in (data.get("input_mapping") or {}).items()},
        config_maps=decode_config_maps(data.get("config_maps")))


def decode_concurrency(data: Any) -> ConcurrencySpec:
    if not isinstance(data, dict):
        return ConcurrencySpec()
    policy = str(data.get("policy", "queue")).lower()
    return ConcurrencySpec(group=data.get("group", ""),
                           policy=policy if policy in CONCURRENCY_POLICIES else "queue")


class WorkflowRepository(Repository[WorkflowRecord]):
    collection = "workflows"
    key_field = "workflow_id"

    def _decode(self, data: dict[str, Any]) -> WorkflowRecord:
        return WorkflowRecord(
            workflow_id=data["workflow_id"], org_id=data.get("org_id", ""),
            hub_id=data.get("hub_id", ""), name=data.get("name", ""),
            description=data.get("description", ""),
            inputs=[InputParam(**p) for p in data.get("inputs", [])],
            state={str(k): str(v) for k, v in (data.get("state") or {}).items()},
            targets=[decode_target(t) for t in data.get("targets", [])],
            steps=[decode_step(s) for s in data.get("steps", [])],
            notification=decode_notification(data.get("notification")),
            concurrency=decode_concurrency(data.get("concurrency")),
            source_filename=data.get("source_filename", ""),
            content_sha=data.get("content_sha", ""),
            dirty=bool(data.get("dirty", False)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create_from_dict(self, org_id: str, hub_id: str,
                               data: dict[str, Any]) -> WorkflowRecord:
        payload = {**data, "workflow_id": str(uuid.uuid4()), "org_id": org_id,
                   "hub_id": hub_id}
        record = self._decode(payload)
        return await self.save(record)

    async def update_from_dict(self, workflow_id: str,
                               data: dict[str, Any]) -> WorkflowRecord | None:
        existing = await self.get(workflow_id)
        if existing is None:
            return None
        payload = {**existing.to_dict(), **data,
                   "workflow_id": workflow_id, "org_id": existing.org_id,
                   "updated_at": time.time(), "dirty": True}
        return await self.save(self._decode(payload))

    async def get_by_name(self, org_id: str, name: str,
                          hub_id: str | None = None) -> WorkflowRecord | None:
        query: dict[str, Any] = {"org_id": org_id, "name": name}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find_one(query)

    async def list_for_org(self, org_id: str,
                           hub_id: str | None = None) -> list[WorkflowRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if hub_id:
            query["hub_id"] = hub_id
        return await self.find(query, sort_key=lambda w: w.name.lower())
