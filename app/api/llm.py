from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from app.api.deps import Principal, api_error, container, current_principal
from app.core.llm.provider import LLMError
from app.core.llm_config import PROVIDERS
from app.dependencies import Container

router = APIRouter(tags=["llm"])


class LLMConfigRequest(BaseModel):
    provider: str = "anthropic"
    model: str = ""
    api_key: str = ""           # write-only; blank on update means "unchanged"
    base_url: str = ""
    max_tokens: int = 8192
    temperature: float = 0.0
    org_default: bool = False   # owners can set one config for the whole org


@router.get("/llm-config")
async def get_llm_config(principal: Principal = Depends(current_principal),
                         box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.llm_configs.for_user(principal.org_id, principal.user.user_id)
    if record is None:
        return {"configured": False, "providers": list(PROVIDERS)}
    return {"configured": True, "providers": list(PROVIDERS), **record.public_dict()}


@router.put("/llm-config")
async def put_llm_config(body: LLMConfigRequest,
                         principal: Principal = Depends(current_principal),
                         box: Container = Depends(container)) -> dict[str, Any]:
    if body.org_default and principal.role != "owner":
        raise api_error(403, "auth.forbidden",
                        "only an owner can set the org-wide LLM configuration")
    owner = "" if body.org_default else principal.user.user_id
    try:
        record = await box.llm_configs.upsert(
            principal.org_id, owner, box.vault, provider=body.provider,
            model=body.model, api_key=body.api_key, base_url=body.base_url,
            max_tokens=body.max_tokens, temperature=body.temperature)
    except ValueError as exc:
        raise api_error(400, "llm.invalid", str(exc)) from exc
    return record.public_dict()


@router.post("/llm-config/test")
async def test_llm_config(principal: Principal = Depends(current_principal),
                          box: Container = Depends(container)) -> dict[str, Any]:
    """Validate the stored key with one tiny call, so a typo surfaces here rather than
    in the middle of compiling a skill."""
    try:
        provider = await box.llm_service.provider_for(principal.org_id,
                                                      principal.user.user_id)
    except LookupError as exc:
        raise api_error(400, "llm.not_configured", str(exc)) from exc
    try:
        result = await provider.complete(
            system="Reply with the single word OK.",
            messages=[{"role": "user", "content": "ping"}],
            max_tokens=8)
    except LLMError as exc:
        return {"ok": False, "provider": provider.name, "error": str(exc)}
    return {"ok": True, "provider": provider.name,
            "reply": (result.text or "").strip()[:80],
            "input_tokens": result.input_tokens,
            "output_tokens": result.output_tokens}


@router.delete("/llm-config")
async def delete_llm_config(principal: Principal = Depends(current_principal),
                            box: Container = Depends(container)) -> dict[str, Any]:
    record = await box.llm_configs.find_one({"org_id": principal.org_id,
                                             "owner": principal.user.user_id})
    if record is None:
        raise api_error(404, "llm.not_found", "no personal LLM configuration")
    await box.llm_configs.delete(record.llm_config_id)
    return {"deleted": True}
