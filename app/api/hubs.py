from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_operator,
    require_owner,
)
from app.core.hub_providers import HubError
from app.core.hubs import DEFAULT_PRIORITY
from app.dependencies import Container

router = APIRouter(tags=["hubs"])


class HubRequest(BaseModel):
    name: str
    provider: str = "github"
    repo: str = ""
    branch: str = "main"
    root_path: str = ""
    folder_path: str = ""
    token: str = ""
    priority: int = DEFAULT_PRIORITY
    read_only: bool = False
    auto_import: bool = False
    webhook_secret: str = ""
    paths: dict[str, str] = Field(default_factory=dict)


class HubPatch(BaseModel):
    name: str | None = None
    provider: str | None = None
    repo: str | None = None
    branch: str | None = None
    root_path: str | None = None
    folder_path: str | None = None
    token: str | None = None
    priority: int | None = None
    read_only: bool | None = None
    auto_import: bool | None = None
    webhook_secret: str | None = None
    paths: dict[str, str] | None = None


class ExportRequest(BaseModel):
    message: str = "chore: update from zidane"
    resource_ids: list[str] = Field(default_factory=list)
    prune: bool = True
    folder_path: str = ""


def _validate_hub(provider: str, repo: str, folder_path: str, name: str) -> None:
    if not name.strip():
        raise api_error(400, "hub.no_name", "hub name cannot be empty")
    if provider not in {"git", "github", "gitlab", "folder"}:
        raise api_error(
            400, "hub.bad_provider",
            "provider must be git, github, gitlab or folder")
    if provider in {"git", "github", "gitlab"} and not repo.strip():
        raise api_error(400, "hub.no_repo", "a git hub needs a repository URL")
    if provider == "folder" and not folder_path.strip():
        raise api_error(400, "hub.no_folder", "a folder hub needs folder_path")


async def _load(box: Container, hub_id: str, principal: Principal):
    hub = await box.hubs.get(hub_id)
    if hub is None or hub.org_id != principal.org_id:
        raise api_error(404, "hub.not_found", "hub not found")
    return hub


@router.get("/hubs")
async def list_hubs(principal: Principal = Depends(current_principal),
                    box: Container = Depends(container)) -> dict[str, Any]:
    hubs = await box.hubs.list_for_org(principal.org_id)
    # Ordered by resolution priority, which is the order a bare name is searched in.
    return {"items": [h.public_dict() for h in hubs]}


@router.post("/hubs", status_code=201)
async def create_hub(body: HubRequest, principal: Principal = Depends(require_owner),
                     box: Container = Depends(container)) -> dict[str, Any]:
    _validate_hub(body.provider, body.repo, body.folder_path, body.name)
    try:
        hub = await box.hubs.create(
            principal.org_id, body.name.strip(), provider=body.provider, repo=body.repo,
            branch=body.branch, root_path=body.root_path, folder_path=body.folder_path,
            token=body.token, auth_mode="token" if body.token else "public",
            priority=body.priority, read_only=body.read_only,
            auto_import=body.auto_import, webhook_secret=body.webhook_secret,
            paths=body.paths)
    except ValueError as exc:
        raise api_error(409, "hub.exists", str(exc)) from exc
    return hub.public_dict()


@router.post("/hubs/webhook/{hub_id}", status_code=202)
async def hub_webhook(hub_id: str, request: Request,
                      box: Container = Depends(container)) -> dict[str, Any]:
    """GitHub push webhook -> import.

    Unauthenticated by URL alone: the HMAC signature over the raw body is what proves the
    call came from GitHub, so a hub with no secret configured refuses rather than letting
    anyone trigger imports.
    """
    import hashlib
    import hmac

    hub = await box.hubs.get(hub_id)
    if hub is None:
        raise api_error(404, "hub.not_found", "hub not found")
    if not hub.webhook_secret:
        raise api_error(400, "hub.no_webhook_secret",
                        "this hub has no webhook secret configured")
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")
    expected = "sha256=" + hmac.new(hub.webhook_secret.encode(), body,
                                    hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, expected):
        raise api_error(401, "hub.bad_signature", "webhook signature did not verify")

    result = await box.hub_sync.import_hub(hub)
    return {"ok": result.ok, "counts": result.counts(), "errors": result.errors}


@router.get("/hubs/resolve")
async def resolve_ref(ref: str, kind: str = "script",
                      principal: Principal = Depends(current_principal),
                      box: Container = Depends(container)) -> dict[str, Any]:
    """Show how a reference resolves, including which hubs shadow it.

    The UI uses this to lint a workflow before saving; the same call answers "why did my
    step run the wrong script?"
    """
    resolved = await box.resolver.try_resolve(principal.org_id, ref, default_kind=kind)
    if resolved is None:
        hubs = await box.hubs.list_for_org(principal.org_id)
        raise api_error(404, "ref.not_found", f"{ref!r} did not resolve",
                        searched=[h.name for h in hubs])
    return {"ref": ref, "kind": resolved.kind, "name": resolved.name,
            "hub": resolved.hub_name, "hub_id": resolved.hub_id,
            "qualified": resolved.qualified, "ambiguous_in": resolved.ambiguous_in}


@router.get("/hubs/{hub_id}")
async def get_hub(hub_id: str, principal: Principal = Depends(current_principal),
                  box: Container = Depends(container)) -> dict[str, Any]:
    return (await _load(box, hub_id, principal)).public_dict()


@router.patch("/hubs/{hub_id}")
async def patch_hub(hub_id: str, body: HubPatch,
                    principal: Principal = Depends(require_owner),
                    box: Container = Depends(container)) -> dict[str, Any]:
    hub = await _load(box, hub_id, principal)
    if hub.hub_id == "local":
        raise api_error(400, "hub.protected", "the built-in local hub cannot be edited")
    updates = body.model_dump(exclude_none=True)
    next_name = str(updates.get("name", hub.name)).strip()
    next_provider = str(updates.get("provider", hub.provider))
    next_repo = str(updates.get("repo", hub.repo))
    next_folder_path = str(updates.get("folder_path", hub.folder_path))
    _validate_hub(next_provider, next_repo, next_folder_path, next_name)
    if next_name != hub.name:
        existing = await box.hubs.get_by_name(principal.org_id, next_name)
        if existing is not None and existing.hub_id != hub.hub_id:
            raise api_error(409, "hub.exists", f"hub {next_name!r} already exists")
        updates["name"] = next_name
    for field_name, value in updates.items():
        setattr(hub, field_name, value)
    if body.token is not None:
        hub.auth_mode = "token" if body.token else "public"
    return (await box.hubs.save(hub)).public_dict()


@router.delete("/hubs/{hub_id}")
async def delete_hub(hub_id: str, principal: Principal = Depends(require_owner),
                     box: Container = Depends(container)) -> dict[str, Any]:
    hub = await _load(box, hub_id, principal)
    if hub.hub_id == "local":
        raise api_error(400, "hub.protected",
                        "the local hub holds UI-created resources and cannot be detached")
    # Detaching a hub leaves its imported records behind rather than cascading a delete:
    # losing every script because a repo URL was mistyped is not a recoverable mistake.
    await box.hubs.delete(hub_id)
    return {"deleted": True, "note": "imported resources were kept"}


@router.get("/hubs/{hub_id}/status")
async def hub_status(hub_id: str, principal: Principal = Depends(current_principal),
                     box: Container = Depends(container)) -> dict[str, Any]:
    hub = await _load(box, hub_id, principal)
    return await box.hub_sync.status(hub)


@router.post("/hubs/{hub_id}/import")
async def import_hub(hub_id: str, dry_run: bool = False,
                     principal: Principal = Depends(require_operator),
                     box: Container = Depends(container)) -> dict[str, Any]:
    hub = await _load(box, hub_id, principal)
    try:
        result = await box.hub_sync.import_hub(hub, dry_run=dry_run)
    except HubError as exc:
        raise api_error(502, "hub.unreachable", str(exc)) from exc
    if not result.ok:
        # Import is transactional: nothing was written, so this is a 422 rather than a
        # partial success the caller has to reconcile.
        raise api_error(422, "hub.import_failed",
                        f"{len(result.errors)} file(s) could not be imported",
                        errors=result.errors)
    return result.to_dict()


@router.post("/hubs/{hub_id}/export")
async def export_hub(hub_id: str, body: ExportRequest, dry_run: bool = False,
                     principal: Principal = Depends(require_operator),
                     box: Container = Depends(container)) -> dict[str, Any]:
    hub = await _load(box, hub_id, principal)
    try:
        result = await box.hub_sync.export_hub(
            hub, message=body.message, resource_ids=body.resource_ids or None,
            dry_run=dry_run, prune=body.prune,
            destination_path=body.folder_path.strip())
    except HubError as exc:
        raise api_error(502, "hub.unreachable", str(exc)) from exc
    if not result.ok:
        raise api_error(409, "hub.export_failed", result.errors[0]["message"],
                        errors=result.errors)
    return result.to_dict()


class AdoptRequest(BaseModel):
    kind: str
    resource_ids: list[str] = Field(default_factory=list)
    duplicate: bool = False


@router.post("/hubs/{hub_id}/adopt")
async def adopt_resources(hub_id: str, body: AdoptRequest,
                          principal: Principal = Depends(require_operator),
                          box: Container = Depends(container)) -> dict[str, Any]:
    """Move (or copy) resources into this hub so they can be exported to git.

    `duplicate: true` is the "fork from the official hub" action — the copy lands in a
    lower-priority hub, where it shadows the original by name.
    """
    hub = await _load(box, hub_id, principal)
    if hub.read_only:
        raise api_error(400, "hub.read_only", f"hub {hub.name!r} is read-only")
    repos = {"script": box.scripts, "skill": box.skills, "workflow": box.workflows,
             "config_map": box.config_maps, "schedule": box.schedules}
    repo = repos.get(body.kind)
    if repo is None:
        raise api_error(400, "hub.bad_kind", f"kind must be one of {sorted(repos)}")

    key_field = {"script": "script_id", "skill": "skill_id", "workflow": "workflow_id",
                 "config_map": "config_map_id", "schedule": "schedule_id"}[body.kind]
    moved: list[str] = []
    for resource_id in body.resource_ids:
        record = await repo.get(resource_id)
        if record is None or record.org_id != principal.org_id:
            continue
        if body.duplicate:
            import uuid as _uuid

            setattr(record, key_field, str(_uuid.uuid4()))
            # A copy is a new file in the target repo, not the source's path.
            record.source_filename = ""
            record.content_sha = ""
        record.hub_id = hub_id
        record.dirty = True
        await repo.save(record)
        moved.append(getattr(record, key_field))
    return {"hub_id": hub_id, "kind": body.kind,
            "copied" if body.duplicate else "moved": moved}
