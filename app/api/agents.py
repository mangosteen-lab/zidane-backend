from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_admin,
)
from app.core.agents import matches_selector, normalize_labels
from app.dependencies import Container

router = APIRouter(tags=["agents"])

# The agent repo is public so these run unauthenticated on any machine.
AGENT_SCRIPTS = ("https://raw.githubusercontent.com/mangosteen-lab/zidane-agent/main/scripts")


class PatchAgentRequest(BaseModel):
    name: str | None = None
    capacity: int | None = None
    labels: dict[str, str] | None = None
    disabled: bool | None = None


class MachineVersionRequest(BaseModel):
    machine_version: int


class ExecRequest(BaseModel):
    script_type: str | int = "shell"
    content: str
    args: list[str] = []
    timeout: int = 300


def _merge(record: Any, session: Any) -> dict[str, Any]:
    """The durable record plus whatever the live session knows.

    The record survives disconnects; the session has in_flight, pressure and the real
    status. Neither alone is the answer the UI wants.
    """
    data = record.to_dict()
    if session is not None:
        data.update(session.public_dict())
    else:
        data["status"] = "OFFLINE"
        data["in_flight"] = 0
        data["free_slots"] = 0
    return data


@router.get("/agents")
async def list_agents(principal: Principal = Depends(current_principal),
                      box: Container = Depends(container),
                      status: str | None = Query(default=None),
                      label: list[str] | None = Query(default=None),
                      q: str | None = Query(default=None)) -> dict[str, Any]:
    selector = normalize_labels(
        dict(pair.split("=", 1) for pair in (label or []) if "=" in pair))
    items = []
    for record in await box.agents.list_for_org(principal.org_id):
        merged = _merge(record, box.registry.get(record.agent_id))
        if status and merged.get("status") != status.upper():
            continue
        if selector and not matches_selector(merged.get("labels", {}), selector):
            continue
        if q and q.lower() not in f"{merged.get('name','')} {merged.get('hostname','')}".lower():
            continue
        items.append(merged)
    return {"items": items}


@router.get("/agents/labels")
async def agent_labels(principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)) -> dict[str, Any]:
    """Every label key/value in the fleet. Powers the selector picker in the UI and the
    chat agent's `list_agent_labels` tool, so a generated selector matches real agents."""
    return {"labels": await box.agents.distinct_labels(principal.org_id)}


@router.get("/agents/install")
async def install_instructions(token_id: str | None = None,
                               principal: Principal = Depends(current_principal),
                               box: Container = Depends(container)) -> dict[str, Any]:
    """One-liner install commands with the connection details filled in.

    The registration token is never echoed back — it is shown once at creation. The
    snippets carry a placeholder so a user pastes their own.
    """
    public = box.settings.public_url.rstrip("/")
    scheme = "wss" if public.startswith("https") else "ws"
    host = public.split("://", 1)[-1]
    wss_url = f"{scheme}://{host}/ws/agent"
    prefix = ""
    if token_id:
        token = await box.user_tokens.get(token_id)
        if token is None or token.org_id != principal.org_id:
            raise api_error(404, "token.not_found", "token not found")
        prefix = token.prefix
    return {
        "wss_url": wss_url,
        "token_prefix": prefix,
        # Served from the public agent repo, not from this backend — nothing here
        # answers /install.sh, and a one-liner that 404s is worse than no one-liner.
        "linux": (f"curl -fsSL {AGENT_SCRIPTS}/install.sh | sudo bash -s -- "
                  f"--url {wss_url} --token <YOUR_TOKEN>"),
        "windows": (f"irm {AGENT_SCRIPTS}/install.ps1 | iex   "
                    f"# then supply {wss_url} and your token"),
        "uninstall": f"curl -fsSL {AGENT_SCRIPTS}/uninstall.sh | sudo bash",
        "upgrade": f"curl -fsSL {AGENT_SCRIPTS}/upgrade.sh | sudo bash",
        "container": (f"docker run -d --name zidane-agent "
                      f"-e ZIDANE_BACKEND_WSS_URL={wss_url} "
                      f"-e ZIDANE_BACKEND_API_KEY=<YOUR_TOKEN> "
                      f"ghcr.io/mangosteen-lab/zidane-agent:latest"),
        "note": "The token is shown only once, when you create it under User tokens.",
    }


@router.get("/agents/{agent_id}")
async def get_agent(agent_id: str, principal: Principal = Depends(current_principal),
                    box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    merged = _merge(record, box.registry.get(agent_id))
    merged["tasks"] = [t.to_dict() for t in
                       await box.tasks.list_for_agent(agent_id, ["RUNNING", "SCHEDULED"])]
    return merged


@router.patch("/agents/{agent_id}")
async def patch_agent(agent_id: str, body: PatchAgentRequest,
                      principal: Principal = Depends(require_admin),
                      box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")

    fields: dict[str, Any] = {}
    if body.name is not None:
        fields["name"] = body.name
    if body.capacity is not None:
        if body.capacity < 1:
            raise api_error(400, "agent.bad_capacity", "capacity must be at least 1")
        fields["capacity"] = body.capacity
    if body.labels is not None:
        fields["labels"] = normalize_labels(body.labels)
    if body.disabled is not None:
        fields["disabled"] = body.disabled
        await box.registry.set_drain(agent_id, body.disabled)

    record = await box.agents.touch(agent_id, **fields)
    session = box.registry.get(agent_id)
    if session is not None:
        # Update the live session too, so the change takes effect for the very next
        # placement rather than only after the agent restarts.
        if "capacity" in fields:
            session.capacity = fields["capacity"]
        if "labels" in fields:
            session.labels = fields["labels"]
        if "name" in fields:
            session.name = fields["name"]
        if "capacity" in fields:
            await box.gateway.push(agent_id, "SET_CAPACITY", capacity=fields["capacity"])
        if "labels" in fields:
            await box.gateway.push(agent_id, "SET_LABELS", labels=fields["labels"])
        if body.disabled is not None:
            await box.gateway.push(agent_id, "DRAIN", drain=body.disabled)
    return _merge(record, session)


@router.post("/agents/{agent_id}/drain")
async def drain_agent(agent_id: str, drain: bool = True,
                      principal: Principal = Depends(require_admin),
                      box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    await box.registry.set_drain(agent_id, drain)
    await box.agents.touch(agent_id, disabled=drain)
    await box.gateway.push(agent_id, "DRAIN", drain=drain)
    return {"agent_id": agent_id, "disabled": drain}


@router.post("/agents/{agent_id}/machine-version")
async def set_machine_version(agent_id: str, body: MachineVersionRequest,
                              principal: Principal = Depends(require_admin),
                              box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    # The agent owns the value; this is a request, and the ack reconciles it.
    sent = await box.gateway.push(agent_id, "SET_MACHINE_VERSION",
                                  machine_version=body.machine_version)
    if not sent:
        raise api_error(409, "agent.offline", "agent is not connected")
    return {"requested": body.machine_version}


@router.post("/agents/{agent_id}/upgrade")
async def upgrade_agent(agent_id: str, principal: Principal = Depends(require_admin),
                        box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    if record.container:
        raise api_error(
            400, "agent.container",
            "containers upgrade by rolling the image, not the in-app upgrade button")
    sent = await box.gateway.push(agent_id, "UPGRADE_AVAILABLE", forced=True,
                                  channel=record.upgrade_channel)
    if not sent:
        raise api_error(409, "agent.offline", "agent is not connected")
    return {"requested": True}


@router.delete("/agents/{agent_id}")
async def delete_agent(agent_id: str, force: bool = False,
                       principal: Principal = Depends(require_admin),
                       box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    in_flight = await box.tasks.list_for_agent(agent_id, ["RUNNING", "SCHEDULED"])
    if in_flight and not force:
        raise api_error(409, "agent.busy",
                        f"agent has {len(in_flight)} task(s) in flight; pass force=true "
                        f"to remove it anyway", in_flight=len(in_flight))
    box.registry.deregister(agent_id)
    await box.agents.delete(agent_id)
    return {"deleted": True}


@router.post("/agents/{agent_id}/exec", status_code=202)
async def exec_on_agent(agent_id: str, body: ExecRequest,
                        principal: Principal = Depends(require_admin),
                        box: Container = Depends(container)) -> dict[str, Any]:
    """Run an ad-hoc command on one agent.

    Deliberately routed through the normal execution machinery rather than a side
    channel: it creates a real execution and task, so the command is logged, streamable,
    attributable and visible in history like any other work. An unlogged remote shell on
    a fleet is exactly what an orchestrator should not offer.
    """
    from app.core.scripts import coerce_script_type
    from app.core.workflows import WorkflowRecord, decode_step

    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    session = box.registry.get(agent_id)
    if session is None:
        raise api_error(409, "agent.offline", "agent is not connected")

    workflow = WorkflowRecord(
        workflow_id=f"adhoc:{agent_id}", org_id=principal.org_id, hub_id="local",
        name=f"ad-hoc on {record.name}",
        targets=[], steps=[decode_step({
            "name": "command", "uses": "inline",
            "script_type": coerce_script_type(body.script_type),
            "script_content": body.content, "args": body.args,
            "timeout": body.timeout,
            # Pin it to this agent by its unique labels rather than a target pool.
            "selector_override": {"__agent_id": agent_id}})])

    # The agent does not carry an __agent_id label, so inject it for the lifetime of
    # this dispatch; it is the narrowest way to say "this box and no other".
    session.labels = {**session.labels, "__agent_id": agent_id}
    try:
        execution = await box.engine.launch(
            workflow, {}, owner=principal.user.user_id,
            trigger={"kind": "api", "by": principal.user.user_id, "agent_id": agent_id},
            validate=False)
    except Exception as exc:  # noqa: BLE001
        raise api_error(400, "agent.exec_failed", str(exc)) from exc
    return {"execution_id": execution.execution_id}


@router.get("/agents/{agent_id}/logs")
async def agent_logs(agent_id: str, name: str = "agent",
                     principal: Principal = Depends(require_admin),
                     box: Container = Depends(container)) -> dict[str, Any]:
    """Pull the agent's *own* log (not a task log) over the WebSocket."""
    record = await box.agents.get(agent_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "agent.not_found", "agent not found")
    if name not in {"agent", "upgrade"}:
        raise api_error(400, "agent.bad_log", "name must be 'agent' or 'upgrade'")
    reply = await box.gateway.request(agent_id, "GET_AGENT_LOG", name=name)
    if reply is None:
        raise api_error(504, "agent.no_reply",
                        "the agent did not return its log in time")
    return {"agent_id": agent_id, "name": name, "content": reply.get("content", "")}
