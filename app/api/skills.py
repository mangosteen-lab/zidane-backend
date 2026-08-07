from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_admin,
    require_operator,
    writable_hub,
)
from app.core.llm.provider import LLMError
from app.core.skill_compiler import CompileError
from app.core.skills import (
    SkillParseError,
    parse_skill_markdown,
    render_skill_markdown,
)
from app.dependencies import DEFAULT_HUB_ID, Container

router = APIRouter(tags=["skills"])


class SkillRequest(BaseModel):
    """A skill is authored as one Markdown document, exactly as it lives in a hub.

    Editing frontmatter and body as separate fields would let the stored record drift
    from the file that git round-trips.
    """
    markdown: str


def _public(record: Any) -> dict[str, Any]:
    data = record.to_dict()
    data["markdown"] = render_skill_markdown(record)
    return data


@router.get("/skills")
async def list_skills(principal: Principal = Depends(current_principal),
                      box: Container = Depends(container),
                      hub_id: str | None = None) -> dict[str, Any]:
    records = await box.skills.list_for_org(principal.org_id, hub_id)
    return {"items": [r.to_dict() for r in records]}


@router.post("/skills", status_code=201)
async def create_skill(body: SkillRequest,
                       principal: Principal = Depends(require_operator),
                       box: Container = Depends(container),
                       hub_id: str = DEFAULT_HUB_ID) -> dict[str, Any]:
    await writable_hub(box, principal, hub_id)
    try:
        frontmatter, markdown_body = parse_skill_markdown(body.markdown)
    except SkillParseError as exc:
        raise api_error(400, "skill.invalid", str(exc)) from exc
    if await box.skills.get_by_name(principal.org_id, frontmatter.name, hub_id):
        raise api_error(409, "skill.exists",
                        f"skill {frontmatter.name!r} already exists")
    record = await box.skills.create(principal.org_id, hub_id, frontmatter.name,
                                     frontmatter, markdown_body, dirty=True)
    return _public(record)


@router.get("/skills/{skill_id}")
async def get_skill(skill_id: str, principal: Principal = Depends(current_principal),
                    box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.skills.get(skill_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "skill.not_found", "skill not found")
    return _public(record)


@router.put("/skills/{skill_id}")
async def update_skill(skill_id: str, body: SkillRequest,
                       principal: Principal = Depends(require_operator),
                       box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.skills.get(skill_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "skill.not_found", "skill not found")
    try:
        frontmatter, markdown_body = parse_skill_markdown(body.markdown)
    except SkillParseError as exc:
        raise api_error(400, "skill.invalid", str(exc)) from exc
    record.frontmatter = frontmatter
    record.name = frontmatter.name
    record.description = frontmatter.description
    record.body_md = markdown_body
    record.dirty = True
    return _public(await box.skills.save(record))


@router.delete("/skills/{skill_id}")
async def delete_skill(skill_id: str, principal: Principal = Depends(require_operator),
                       box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.skills.get(skill_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "skill.not_found", "skill not found")
    await box.skills.delete(skill_id)
    return {"deleted": True}


@router.post("/skills/{skill_id}/compile", status_code=201)
async def compile_skill(skill_id: str, force: bool = False,
                        principal: Principal = Depends(require_operator),
                        box: Container = Depends(container)) -> dict[str, Any]:
    """Compile a skill into a reviewable plan.

    The LLM runs here — at build time — not on every execution, which is what makes a
    nightly job reproducible and its behaviour approvable (design decision D5).
    """
    record = await box.skills.get(skill_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "skill.not_found", "skill not found")
    try:
        provider = await box.llm_service.provider_for(principal.org_id,
                                                      principal.user.user_id)
    except LookupError as exc:
        raise api_error(400, "llm.not_configured", str(exc)) from exc
    fingerprint = await box.llm_service.fingerprint(principal.org_id,
                                                    principal.user.user_id)
    previous = await box.plans.latest_for_skill(skill_id)
    try:
        plan, cached = await box.compiler.compile(
            record, provider, model_fingerprint=fingerprint, force=force)
    except CompileError as exc:
        raise api_error(422, "skill.compile_failed", str(exc),
                        problems=exc.problems) from exc
    except LLMError as exc:
        raise api_error(502, "llm.error", str(exc)) from exc

    syntax = box.compiler.syntax_check(plan.steps)
    return {
        "plan": plan.to_dict(), "from_cache": cached,
        "requires_approval": box.compiler.requires_approval(plan),
        "policy": box.compiler.policy,
        "syntax_problems": syntax,
        "diff": box.compiler.diff(previous if previous and previous.plan_id != plan.plan_id
                                  else None, plan),
    }


@router.get("/skills/{skill_id}/plan")
async def get_plan(skill_id: str, principal: Principal = Depends(current_principal),
                   box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.skills.get(skill_id)
    if record is None or record.org_id != principal.org_id:
        raise api_error(404, "skill.not_found", "skill not found")
    plan = await box.plans.latest_for_skill(skill_id)
    if plan is None:
        return {"compiled": False, "policy": box.compiler.policy}
    return {"compiled": True, "policy": box.compiler.policy,
            "requires_approval": box.compiler.requires_approval(plan),
            "plan": plan.to_dict()}


class ApprovalRequest(BaseModel):
    plan_id: str
    approve: bool = True


@router.post("/skills/{skill_id}/plan/approve")
async def approve_plan(skill_id: str, body: ApprovalRequest,
                       principal: Principal = Depends(require_admin),
                       box: Container = Depends(container)) -> dict[str, Any]:
    """Approving is an admin action and is recorded on the plan itself."""
    plan = await box.plans.get(body.plan_id)
    if plan is None or plan.org_id != principal.org_id or plan.skill_id != skill_id:
        raise api_error(404, "plan.not_found", "compiled plan not found")
    updated = await box.compiler.approve(plan, principal.user.user_id, body.approve)
    return updated.to_dict()


@router.post("/skills/validate")
async def validate_skill(body: SkillRequest,
                         _: Principal = Depends(current_principal)) -> dict[str, Any]:
    try:
        frontmatter, _body = parse_skill_markdown(body.markdown)
    except SkillParseError as exc:
        return {"valid": False, "error": str(exc)}
    return {"valid": True, "frontmatter": frontmatter.to_dict()}
