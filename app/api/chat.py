from __future__ import annotations

from typing import Any, AsyncIterator

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from app.api.deps import Principal, api_error, container, current_principal, sse
from app.core.chat import ChatAgent
from app.dependencies import Container

router = APIRouter(tags=["chat"])


class CreateChatRequest(BaseModel):
    title: str = ""
    context: dict[str, Any] = Field(default_factory=dict)


class MessageRequest(BaseModel):
    text: str


class ApproveRequest(BaseModel):
    tool_call_id: str = ""
    approve: bool = True


async def _load(box: Container, chat_id: str, principal: Principal):
    chat = await box.chats.get(chat_id)
    if chat is None or chat.org_id != principal.org_id:
        raise api_error(404, "chat.not_found", "chat not found")
    if chat.owner != principal.user.user_id:
        # Chats carry the user's own resource view; they are not shared.
        raise api_error(404, "chat.not_found", "chat not found")
    return chat


async def _agent(box: Container, principal: Principal) -> ChatAgent:
    try:
        provider = await box.llm_service.provider_for(principal.org_id,
                                                      principal.user.user_id)
    except LookupError as exc:
        raise api_error(400, "llm.not_configured", str(exc)) from exc
    config = await box.llm_service.config_for(principal.org_id, principal.user.user_id)
    return ChatAgent(provider, box,
                     full_access=principal.role in {"admin", "owner"}
                     and box.settings.chat_full_access,
                     max_tokens=config.max_tokens if config else 8192)


@router.get("/chats")
async def list_chats(principal: Principal = Depends(current_principal),
                     box: Container = Depends(container)) -> dict[str, Any]:
    chats = await box.chats.list_for_user(principal.org_id, principal.user.user_id)
    return {"items": [c.summary() for c in chats]}


@router.post("/chats", status_code=201)
async def create_chat(body: CreateChatRequest,
                      principal: Principal = Depends(current_principal),
                      box: Container = Depends(container)) -> dict[str, Any]:
    chat = await box.chats.create(principal.org_id, principal.user.user_id,
                                  title=body.title, context=body.context)
    return chat.to_dict()


@router.get("/chats/{chat_id}")
async def get_chat(chat_id: str, principal: Principal = Depends(current_principal),
                   box: Container = Depends(container)) -> dict[str, Any]:
    return (await _load(box, chat_id, principal)).to_dict()


@router.delete("/chats/{chat_id}")
async def delete_chat(chat_id: str, principal: Principal = Depends(current_principal),
                      box: Container = Depends(container)) -> dict[str, Any]:
    await _load(box, chat_id, principal)
    await box.chats.delete(chat_id)
    return {"deleted": True}


@router.post("/chats/{chat_id}/messages")
async def post_message(chat_id: str, body: MessageRequest,
                       principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)):
    """Stream one turn as SSE.

    The record is persisted after the turn — including any `pending_approval` — so the
    loop survives the request ending, and the user can approve later or from another tab.
    """
    chat = await _load(box, chat_id, principal)
    agent = await _agent(box, principal)

    async def source() -> AsyncIterator[dict[str, Any]]:
        events: list[dict[str, Any]] = []

        async def collect(event: dict[str, Any]) -> None:
            events.append(event)

        try:
            await agent.run_turn(chat, body.text, collect)
        except Exception as exc:  # noqa: BLE001 - reported in-band
            events.append({"type": "error", "message": str(exc)})
        finally:
            await box.chats.save(chat)
        for event in events:
            yield event

    return sse(source())


@router.post("/chats/{chat_id}/approve")
async def approve(chat_id: str, body: ApproveRequest,
                  principal: Principal = Depends(current_principal),
                  box: Container = Depends(container)):
    chat = await _load(box, chat_id, principal)
    if not chat.pending_approval:
        raise api_error(409, "chat.nothing_pending",
                        "this chat has no action awaiting approval")
    if body.tool_call_id and body.tool_call_id != chat.pending_approval["tool_call_id"]:
        # Guards a stale tab approving a different action than the one on screen.
        raise api_error(409, "chat.stale_approval",
                        "that action is no longer the pending one")
    agent = await _agent(box, principal)

    async def source() -> AsyncIterator[dict[str, Any]]:
        events: list[dict[str, Any]] = []

        async def collect(event: dict[str, Any]) -> None:
            events.append(event)

        try:
            await agent.resume(chat, body.approve, collect)
        except Exception as exc:  # noqa: BLE001
            events.append({"type": "error", "message": str(exc)})
        finally:
            await box.chats.save(chat)
        for event in events:
            yield event

    return sse(source())
