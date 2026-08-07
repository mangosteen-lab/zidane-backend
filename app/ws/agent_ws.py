"""The `/ws/agent` gateway — backend side of docs/design/02-agent-protocol.md.

Any change here lands in `zidane-agent/app/client.py` in the same commit and bumps
PROTOCOL_VERSION.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from typing import Any, Protocol

from app.core.accounts import UserTokenRepository
from app.core.agents import AgentRecord, AgentRepository, coerce_machine_version, normalize_labels
from app.core.auth import TokenError, TokenService
from app.core.registry import AgentRegistry, AgentSession, AgentStatus
from app.ws.utils import send_ws_json

logger = logging.getLogger("zidane.agent_ws")

PROTOCOL_VERSION = 1
MIN_AGENT_PROTOCOL = 1

_UPGRADE_STATUSES = {
    "UPGRADE_DEFERRED", "UPGRADE_PENDING", "UPGRADE_STARTED",
    "UPGRADE_RESTARTING", "UPGRADE_FAILED", "UPGRADE_SKIPPED",
}
_DRAINING_UPGRADE = {"UPGRADE_DEFERRED", "UPGRADE_PENDING",
                     "UPGRADE_STARTED", "UPGRADE_RESTARTING"}


class LogSink(Protocol):
    async def handle_log_chunk(self, msg: dict[str, Any]) -> None: ...
    async def handle_agent_offline(self, agent_id: str) -> None: ...


class AgentGateway:
    """Owns every agent WebSocket on this replica."""

    def __init__(self, token_svc: TokenService, token_repo: UserTokenRepository,
                 agent_repo: AgentRepository, registry: AgentRegistry,
                 heartbeat_interval: int = 15, sink: LogSink | None = None):
        self._token_svc = token_svc
        self._token_repo = token_repo
        self._agent_repo = agent_repo
        self._registry = registry
        self._heartbeat_interval = heartbeat_interval
        self._sink = sink
        self._heartbeat_task: asyncio.Task | None = None

    def set_sink(self, sink: LogSink) -> None:
        self._sink = sink

    # ------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        if self._heartbeat_task is None:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None

    async def _heartbeat_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self._heartbeat_interval)
                for session in self._registry.all():
                    await send_ws_json(session.ws, {"type": "PING", "ts": time.time()})
                for session in self._registry.sweep():
                    logger.warning("agent went offline (missed heartbeats)",
                                   extra={"agent_id": session.agent_id})
                    await self._agent_repo.touch(session.agent_id, status="OFFLINE")
                    if self._sink is not None:
                        await self._sink.handle_agent_offline(session.agent_id)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - the loop must never die
                logger.exception("heartbeat loop error")

    # ------------------------------------------------------- connection loop
    async def handle_connection(self, ws: Any) -> None:
        agent_id: str | None = None
        try:
            async for raw in ws.iter_text():
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    await send_ws_json(ws, {"type": "ERROR", "message": "malformed JSON"})
                    continue

                msg_type = msg.get("type")
                if msg_type == "REGISTER":
                    agent_id = await self._handle_register(ws, msg)
                    if agent_id is None:
                        break
                elif agent_id is None:
                    await send_ws_json(ws, {"type": "ERROR", "message": "REGISTER first"})
                    break
                elif msg_type == "RESUME":
                    await self._handle_resume(ws, agent_id, msg)
                elif msg_type == "PONG":
                    await self._handle_pong(agent_id, msg)
                elif msg_type == "LOG_CHUNK":
                    await self._handle_log_chunk(msg)
                elif msg_type in {"COMMAND_DONE", "COMMAND_REJECTED"}:
                    await self._handle_command_result(agent_id, msg_type, msg)
                elif msg_type == "COMMAND_ACCEPTED":
                    pass  # informational: the agent has the work but has not started it
                elif msg_type == "COMMAND_STARTED":
                    await self._handle_command_started(msg)
                elif msg_type in _UPGRADE_STATUSES:
                    self._handle_upgrade_status(agent_id, msg_type, msg)
                elif msg_type in {"CONFIG_UPDATED", "CONFIG_REJECTED", "AGENT_RESTARTING"}:
                    self._handle_config_ack(agent_id, msg_type, msg)
                elif msg_type in {"MACHINE_VERSION_UPDATED", "MACHINE_VERSION_REJECTED"}:
                    await self._handle_machine_version_ack(agent_id, msg_type, msg)
                elif msg_type == "AGENT_LOG":
                    self._handle_agent_log(agent_id, msg)
                elif msg_type == "DEREGISTER":
                    session = self._registry.get(agent_id)
                    if session is not None:
                        session.status = AgentStatus.DRAINING
                    break
                elif msg_type == "ERROR":
                    self._handle_error(agent_id, msg)
                else:
                    logger.debug("unknown message type %s", msg_type,
                                 extra={"agent_id": agent_id})
        except Exception:  # noqa: BLE001 - a dropped socket is routine
            logger.debug("agent connection closed", extra={"agent_id": agent_id})
        finally:
            if agent_id:
                session = self._registry.get(agent_id)
                if session is not None:
                    # Keep in-flight futures alive so a reconnecting agent can still
                    # deliver their results rather than failing tasks that succeeded.
                    self._registry.orphan_session(session)
                removed = self._registry.deregister(agent_id)
                if removed is not None and hasattr(self._registry, "retire_session"):
                    await self._registry.retire_session(agent_id, removed.org_id)
                await self._agent_repo.touch(agent_id, status="OFFLINE",
                                             last_seen_at=time.time())
                if self._sink is not None:
                    await self._sink.handle_agent_offline(agent_id)

    # ---------------------------------------------------------- register
    async def _handle_register(self, ws: Any, msg: dict[str, Any]) -> str | None:
        if int(msg.get("protocol_version", 0)) < MIN_AGENT_PROTOCOL:
            await send_ws_json(ws, {"type": "UPGRADE_REQUIRED",
                                    "min_protocol_version": MIN_AGENT_PROTOCOL})
            return None

        claimed_labels = normalize_labels(msg.get("labels"))
        agent_id: str | None = None
        org_id = ""
        owner = ""
        constraints: dict[str, str] = {}

        session_token = msg.get("session_token", "")
        if session_token:
            try:
                claims = self._token_svc.verify_session_token(session_token)
                agent_id = claims["agent_id"]
                org_id = claims.get("org", "")
                owner = claims.get("owner", "")
            except TokenError:
                agent_id = None  # fall through to the api_key path

        if agent_id is None:
            api_key = msg.get("api_key", "")
            token = await self._token_repo.verify(api_key)
            if token is None:
                await send_ws_json(ws, {"type": "ERROR",
                                        "message": "invalid or expired api_key"})
                return None
            if "agent:register" not in token.scopes:
                await send_ws_json(ws, {"type": "ERROR",
                                        "message": "token lacks agent:register scope"})
                return None
            org_id, owner = token.org_id, token.owner
            constraints = token.label_constraints
            agent_id = await self._resolve_agent_id(org_id, msg)

        # A token may pin the labels an agent is allowed to claim, so a leaked key cannot
        # register a fake high-value agent to capture that work.
        if constraints:
            conflicting = {k: claimed_labels.get(k) for k, v in constraints.items()
                           if claimed_labels.get(k) not in (None, v)}
            if conflicting:
                await send_ws_json(ws, {
                    "type": "ERROR",
                    "message": f"labels conflict with token constraints: {conflicting}"})
                return None
            claimed_labels = {**claimed_labels, **constraints}

        record = await self._upsert_agent_record(agent_id, org_id, owner, msg, claimed_labels)

        session = AgentSession(
            agent_id=record.agent_id, org_id=record.org_id, ws=ws, owner=record.owner,
            name=record.name, hostname=record.hostname, ip=record.ip, os=record.os,
            arch=record.arch, container=record.container,
            capacity=record.capacity, labels=dict(record.labels),
            agent_version=record.agent_version, version_code=record.version_code,
            machine_version=record.machine_version, auto_upgrade=record.auto_upgrade,
            upgrade_channel=record.upgrade_channel, commit=record.commit,
            cpu_percent=_as_float(msg.get("cpu_percent")),
            memory_percent=_as_float(msg.get("memory_percent")),
            disk_percent=_as_float(msg.get("disk_percent")),
        )
        self._registry.register(session)
        # Cluster registries mirror the session so peer replicas can schedule onto it.
        if hasattr(self._registry, "publish_session"):
            await self._registry.publish_session(session)

        await send_ws_json(ws, {
            "type": "REGISTERED",
            "agent_id": record.agent_id,
            "session_token": self._token_svc.create_session_token(
                record.agent_id, record.org_id, record.owner),
            "heartbeat_interval": self._heartbeat_interval,
            "protocol_version": PROTOCOL_VERSION,
            "server_time": time.time(),
            "effective_labels": dict(record.labels),
            "effective_capacity": record.capacity,
        })
        logger.info("agent registered: %s (%s) capacity=%d labels=%s",
                    record.name, record.agent_id, record.capacity, record.labels,
                    extra={"agent_id": record.agent_id, "org_id": record.org_id})

        # Any task we believe is running on this agent but that it does not report is
        # already dead — surface it now rather than waiting out the heartbeat window.
        reported = set(msg.get("in_flight") or [])
        stale = {cid for cid in session.slots if cid not in reported}
        for command_id in stale:
            await self._registry.release_slot(record.agent_id, command_id)
            self._registry.resolve_anywhere(record.agent_id, command_id, {
                "type": "COMMAND_DONE", "command_id": command_id,
                "status": "LOST", "exit_code": -1,
                "error": "agent reconnected without this command in flight"})
        return record.agent_id

    async def _resolve_agent_id(self, org_id: str, msg: dict[str, Any]) -> str:
        """Reuse an existing record when the same host re-registers with a fresh api_key,
        so an agent reinstall does not orphan its history and labels."""
        hostname = msg.get("hostname", "")
        name = msg.get("name", "") or hostname
        if hostname:
            existing = await self._agent_repo.find_one({"org_id": org_id, "hostname": hostname,
                                                        "name": name})
            if existing is not None:
                return existing.agent_id
        return str(uuid.uuid4())

    async def _upsert_agent_record(self, agent_id: str, org_id: str, owner: str,
                                   msg: dict[str, Any],
                                   labels: dict[str, str]) -> AgentRecord:
        record = await self._agent_repo.get(agent_id)
        if record is None:
            record = AgentRecord(agent_id=agent_id, org_id=org_id, owner=owner)
        record.org_id = org_id or record.org_id
        record.owner = owner or record.owner
        record.name = msg.get("name") or msg.get("hostname") or record.name or "unknown"
        record.hostname = msg.get("hostname", record.hostname)
        record.ip = msg.get("ip", record.ip)
        record.os = msg.get("os", record.os)
        record.arch = msg.get("arch", record.arch)
        record.container = bool(msg.get("container", record.container))
        record.labels = labels
        record.capacity = max(1, int(msg.get("capacity", record.capacity) or 1))
        record.agent_version = str(msg.get("agent_version", record.agent_version))
        record.version_code = int(msg.get("version_code", record.version_code) or 0)
        record.machine_version = coerce_machine_version(msg.get("machine_version"))
        record.auto_upgrade = bool(msg.get("auto_upgrade", record.auto_upgrade))
        record.upgrade_channel = msg.get("upgrade_channel", record.upgrade_channel)
        record.commit = msg.get("commit", record.commit)
        record.status = "ONLINE"
        record.last_seen_at = time.time()
        record.updated_at = time.time()
        return await self._agent_repo.save(record)

    # ---------------------------------------------------------- messages
    async def _handle_resume(self, ws: Any, agent_id: str, msg: dict[str, Any]) -> None:
        """Durable-journal replay: results the agent produced while we were unreachable."""
        acked: list[str] = []
        for entry in msg.get("unacked") or []:
            result = entry.get("result") or {}
            command_id = entry.get("command_id") or result.get("command_id")
            if not command_id:
                continue
            await self._registry.release_slot(agent_id, command_id)
            self._registry.resolve_anywhere(agent_id, command_id, result)
            acked.append(command_id)
        if acked:
            logger.info("replayed %d journalled result(s)", len(acked),
                        extra={"agent_id": agent_id})
            await send_ws_json(ws, {"type": "ACK", "command_ids": acked})

    async def _handle_pong(self, agent_id: str, msg: dict[str, Any]) -> None:
        session = self._registry.get(agent_id)
        if session is None:
            return
        session.record_pong()
        for field_name in ("cpu_percent", "memory_percent", "disk_percent"):
            value = _as_float(msg.get(field_name))
            if value is not None:
                setattr(session, field_name, value)
        if msg.get("machine_version") is not None:
            session.machine_version = coerce_machine_version(msg["machine_version"])
        if msg.get("in_flight") is not None:
            await self._registry.reconcile_capacity(agent_id, int(msg["in_flight"]))
        elif hasattr(self._registry, "touch_session"):
            await self._registry.touch_session(session)
        await self._agent_repo.touch(agent_id, status="ONLINE", last_seen_at=time.time())

    async def _handle_log_chunk(self, msg: dict[str, Any]) -> None:
        if self._sink is not None:
            await self._sink.handle_log_chunk(msg)

    async def _handle_command_started(self, msg: dict[str, Any]) -> None:
        logger.debug("command started pid=%s", msg.get("pid"),
                     extra={"agent_id": msg.get("agent_id")})

    async def _handle_command_result(self, agent_id: str, msg_type: str,
                                     msg: dict[str, Any]) -> None:
        command_id = msg.get("command_id")
        if not command_id:
            return
        await self._registry.release_slot(agent_id, command_id)
        if msg_type == "COMMAND_REJECTED":
            msg = {**msg, "status": "REJECTED",
                   "error": msg.get("reason", "command rejected")}
        resolved = self._registry.resolve_anywhere(agent_id, command_id, msg)
        if not resolved:
            # Nobody is waiting: the scheduler already timed the task out, or this is a
            # duplicate replay. Both are benign by design (delivery is at-least-once).
            logger.debug("unmatched result for %s", command_id, extra={"agent_id": agent_id})
        await send_ws_json_if_open(self._registry.get(agent_id),
                                   {"type": "ACK", "command_ids": [command_id]})

    def _handle_upgrade_status(self, agent_id: str, msg_type: str,
                               msg: dict[str, Any]) -> None:
        session = self._registry.get(agent_id)
        if session is None:
            return
        session.last_upgrade_status = msg_type.removeprefix("UPGRADE_")
        if msg_type in _DRAINING_UPGRADE:
            session.status = AgentStatus.DRAINING
            session.last_upgrade_message = ""
        else:
            session.status = AgentStatus.ONLINE
            session.last_upgrade_message = msg.get("reason", "")
            if msg_type == "UPGRADE_FAILED":
                logger.warning("agent upgrade failed: %s", msg.get("reason"),
                               extra={"agent_id": agent_id})

    def _handle_config_ack(self, agent_id: str, msg_type: str, msg: dict[str, Any]) -> None:
        session = self._registry.get(agent_id)
        if msg_type == "CONFIG_REJECTED":
            logger.warning("agent rejected config edit: %s", msg.get("reason"),
                           extra={"agent_id": agent_id})
        elif msg_type == "AGENT_RESTARTING" and session is not None:
            session.status = AgentStatus.DRAINING

    async def _handle_machine_version_ack(self, agent_id: str, msg_type: str,
                                          msg: dict[str, Any]) -> None:
        if msg_type == "MACHINE_VERSION_REJECTED":
            logger.warning("agent rejected machine_version: %s", msg.get("reason"),
                           extra={"agent_id": agent_id})
            return
        value = coerce_machine_version(msg.get("machine_version"))
        session = self._registry.get(agent_id)
        if session is not None:
            session.machine_version = value
        await self._agent_repo.touch(agent_id, machine_version=value)

    def _handle_agent_log(self, agent_id: str, msg: dict[str, Any]) -> None:
        request_id = msg.get("request_id")
        session = self._registry.get(agent_id)
        if session is not None and request_id and session.has_pending(request_id):
            session.resolve_pending(request_id, msg)

    def _handle_error(self, agent_id: str, msg: dict[str, Any]) -> None:
        command_id = msg.get("command_id")
        session = self._registry.get(agent_id)
        if session is not None and command_id:
            session.fail_pending(command_id, RuntimeError(msg.get("message", "agent error")))

    # ---------------------------------------------------------- outbound
    async def send_execute(self, agent_id: str, payload: dict[str, Any]) -> asyncio.Future:
        """Send EXECUTE and return a future resolved by COMMAND_DONE/REJECTED."""
        session = self._registry.get(agent_id)
        if session is None:
            raise RuntimeError(f"no session for agent {agent_id}")
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        session.add_pending(payload["command_id"], future)
        if not await send_ws_json(session.ws, {"type": "EXECUTE", **payload}):
            session.fail_pending(payload["command_id"],
                                 RuntimeError("agent socket closed during dispatch"))
        return future

    async def send_kill(self, agent_id: str, command_id: str, grace_seconds: int = 10) -> None:
        session = self._registry.get(agent_id)
        if session is not None:
            await send_ws_json(session.ws, {"type": "KILL", "command_id": command_id,
                                            "grace_seconds": grace_seconds})

    async def push(self, agent_id: str, msg_type: str, **fields: Any) -> bool:
        session = self._registry.get(agent_id)
        if session is None:
            return False
        return await send_ws_json(session.ws, {"type": msg_type, **fields})

    async def request(self, agent_id: str, msg_type: str, timeout: float = 20.0,
                      **fields: Any) -> dict[str, Any] | None:
        """Round-trip request keyed by request_id, sharing the pending-future map."""
        session = self._registry.get(agent_id)
        if session is None:
            return None
        request_id = str(uuid.uuid4())
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        session.add_pending(request_id, future)
        await send_ws_json(session.ws, {"type": msg_type, "request_id": request_id, **fields})
        try:
            return await asyncio.wait_for(future, timeout)
        except (asyncio.TimeoutError, Exception):  # noqa: BLE001
            session.fail_pending(request_id, RuntimeError("request timed out"))
            return None


async def send_ws_json_if_open(session: AgentSession | None, payload: dict[str, Any]) -> None:
    if session is not None:
        await send_ws_json(session.ws, payload)


def _as_float(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
