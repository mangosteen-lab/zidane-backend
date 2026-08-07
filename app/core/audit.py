"""Append-only audit log.

Every state change gets a record: who did it, to what, from where, and — where the target
has content — the before/after hashes so a diff can be proven without storing the content
twice.

Three rules that make it worth having:

* **Never blocks the action.** A failure to write an audit row is logged and swallowed.
  An audit system that can take the service down gets turned off.
* **Never stores secret values.** Payloads pass through a redactor that drops known
  sensitive fields, so the audit log cannot become the one place credentials leak.
* **LLM actions are recorded identically to human ones**, with the initiating user still
  attributed. `full_access` changes whether a human approves, never whether it is logged.
"""
from __future__ import annotations

import hashlib
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.repository import Repository

logger = logging.getLogger("zidane.audit")

ACTOR_USER = "user"
ACTOR_LLM = "llm"
ACTOR_AGENT = "agent"
ACTOR_SYSTEM = "system"
ACTOR_SCHEDULE = "schedule"

# Field names whose values never enter the audit log, at any nesting depth.
SENSITIVE_KEYS = {
    "password", "api_key", "token", "secret", "authorization", "refresh_token",
    "access_token", "webhook_secret", "private_key", "credential", "value_enc",
    "api_key_enc", "password_hash", "token_hash",
}
MAX_PAYLOAD_CHARS = 4000


@dataclass
class AuditRecord:
    audit_id: str
    org_id: str
    action: str                      # "workflow.update", "agent.drain", …
    actor_kind: str = ACTOR_USER     # user | llm | agent | system | schedule
    actor_id: str = ""               # user id, agent id, or schedule id
    actor_label: str = ""            # email or agent name, for reading without a join
    target_kind: str = ""            # "workflow", "agent", …
    target_id: str = ""
    target_name: str = ""
    outcome: str = "ok"              # ok | denied | error
    detail: str = ""
    payload: dict[str, Any] = field(default_factory=dict)
    before_sha: str = ""
    after_sha: str = ""
    source_ip: str = ""
    user_agent: str = ""
    at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AuditRepository(Repository[AuditRecord]):
    collection = "audit_log"
    key_field = "audit_id"

    def _decode(self, data: dict[str, Any]) -> AuditRecord:
        return AuditRecord(
            audit_id=data["audit_id"], org_id=data.get("org_id", ""),
            action=data.get("action", ""),
            actor_kind=data.get("actor_kind", ACTOR_USER),
            actor_id=data.get("actor_id", ""),
            actor_label=data.get("actor_label", ""),
            target_kind=data.get("target_kind", ""),
            target_id=data.get("target_id", ""),
            target_name=data.get("target_name", ""),
            outcome=data.get("outcome", "ok"),
            detail=data.get("detail", ""),
            payload=dict(data.get("payload", {})),
            before_sha=data.get("before_sha", ""),
            after_sha=data.get("after_sha", ""),
            source_ip=data.get("source_ip", ""),
            user_agent=data.get("user_agent", ""),
            at=data.get("at", time.time()))

    async def list_for_org(self, org_id: str, *, action: str | None = None,
                           actor_id: str | None = None, target_id: str | None = None,
                           since: float | None = None,
                           limit: int = 100) -> list[AuditRecord]:
        query: dict[str, Any] = {"org_id": org_id}
        if action:
            query["action"] = action
        if actor_id:
            query["actor_id"] = actor_id
        if target_id:
            query["target_id"] = target_id
        if since:
            query["at"] = {"$gte": since}
        return await self.find(query, sort_key=lambda r: r.at, reverse=True, limit=limit)


class AuditLog:
    """Thin writer used by the API and the chat agent."""

    def __init__(self, repo: AuditRepository | None = None, enabled: bool = True):
        self._repo = repo
        self._enabled = enabled

    async def record(self, *, org_id: str, action: str,
                     actor_kind: str = ACTOR_USER, actor_id: str = "",
                     actor_label: str = "", target_kind: str = "",
                     target_id: str = "", target_name: str = "",
                     outcome: str = "ok", detail: str = "",
                     payload: Any = None, before: Any = None, after: Any = None,
                     source_ip: str = "", user_agent: str = "") -> AuditRecord | None:
        if not self._enabled or self._repo is None:
            return None
        record = AuditRecord(
            audit_id=str(uuid.uuid4()), org_id=org_id, action=action,
            actor_kind=actor_kind, actor_id=actor_id, actor_label=actor_label,
            target_kind=target_kind, target_id=target_id, target_name=target_name,
            outcome=outcome, detail=detail[:500],
            payload=redact(payload) if payload is not None else {},
            before_sha=content_sha(before), after_sha=content_sha(after),
            source_ip=source_ip, user_agent=user_agent[:200])
        try:
            return await self._repo.save(record)
        except Exception:  # noqa: BLE001 - auditing must never break the action
            logger.exception("failed to write an audit record for %s", action)
            return None


def content_sha(value: Any) -> str:
    """Stable hash of a record's content, so a diff can be proven without storing it."""
    if value is None:
        return ""
    import json

    if hasattr(value, "to_dict"):
        value = value.to_dict()
    if isinstance(value, dict):
        value = {k: v for k, v in value.items()
                 if k not in {"created_at", "updated_at", "content_sha", "dirty"}}
    try:
        rendered = json.dumps(value, sort_keys=True, default=str)
    except (TypeError, ValueError):
        rendered = str(value)
    return "sha256:" + hashlib.sha256(rendered.encode()).hexdigest()[:32]


def redact(value: Any, depth: int = 0) -> Any:
    """Drop sensitive values at any depth, and cap the size.

    The audit log is read by more people than the resources it describes, so it must not
    become the one place a credential is readable.
    """
    if depth > 6:
        return "…"
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if any(marker in str(key).lower() for marker in SENSITIVE_KEYS):
                out[key] = "***"
            else:
                out[key] = redact(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [redact(item, depth + 1) for item in value[:50]]
    if isinstance(value, str):
        return value if len(value) <= MAX_PAYLOAD_CHARS else value[:MAX_PAYLOAD_CHARS] + "…"
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    if hasattr(value, "to_dict"):
        return redact(value.to_dict(), depth + 1)
    return str(value)[:MAX_PAYLOAD_CHARS]
