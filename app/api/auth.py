from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, EmailStr, Field

from app.api.deps import (
    Principal,
    api_error,
    container,
    current_principal,
    require_owner,
)
from app.core.auth import TokenError
from app.dependencies import Container

router = APIRouter(tags=["auth"])


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class CreateUserRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=8)
    role: str = "operator"
    display_name: str = ""


class RefreshRequest(BaseModel):
    refresh_token: str


class PatchUserRequest(BaseModel):
    role: str | None = None
    display_name: str | None = None
    disabled: bool | None = None
    password: str | None = Field(default=None, min_length=8)


class CreateTokenRequest(BaseModel):
    name: str
    label_constraints: dict[str, str] = Field(default_factory=dict)
    expires_at: float = 0.0


@router.post("/auth/login")
async def login(body: LoginRequest, box: Container = Depends(container)) -> dict[str, Any]:
    user = await box.users.authenticate(body.email, body.password)
    if user is None:
        # One message for both "no such user" and "wrong password" — distinguishing them
        # turns the login form into a user-enumeration oracle.
        raise api_error(401, "auth.invalid_credentials", "invalid email or password")
    refresh, refresh_hash = box.token_service.create_refresh_token(
        user.user_id, user.org_id)
    await box.refresh_tokens.issue(user.user_id, user.org_id, refresh_hash,
                                   box.settings.refresh_token_ttl)
    return {
        "access_token": box.token_service.create_access_token(
            user.user_id, user.org_id, user.role),
        "refresh_token": refresh,
        "token_type": "bearer",
        "expires_in": box.settings.access_token_ttl,
        "user": user.public_dict(),
    }


@router.post("/auth/refresh")
async def refresh(body: RefreshRequest,
                  box: Container = Depends(container)) -> dict[str, Any]:
    """Rotating refresh tokens: redeeming one revokes it and issues a replacement.

    Redemption is deliberately not idempotent — replay of a spent token is the usual
    signal that one has been stolen.
    """
    try:
        box.token_service.verify_refresh_token(body.refresh_token)
    except TokenError as exc:
        raise api_error(401, "auth.invalid_token", str(exc)) from exc
    record = await box.refresh_tokens.consume(body.refresh_token)
    if record is None:
        raise api_error(401, "auth.invalid_token",
                        "refresh token is unknown, expired or already used")
    user = await box.users.get(record.user_id)
    if user is None or user.disabled:
        raise api_error(401, "auth.unknown_user", "user no longer exists")
    plaintext, token_hash = box.token_service.create_refresh_token(
        user.user_id, user.org_id)
    await box.refresh_tokens.issue(user.user_id, user.org_id, token_hash,
                                   box.settings.refresh_token_ttl)
    return {
        "access_token": box.token_service.create_access_token(
            user.user_id, user.org_id, user.role),
        "refresh_token": plaintext,
        "token_type": "bearer",
        "expires_in": box.settings.access_token_ttl,
    }


@router.post("/auth/logout")
async def logout(principal: Principal = Depends(current_principal),
                 box: Container = Depends(container)) -> dict[str, Any]:
    revoked = await box.refresh_tokens.revoke_all_for(principal.user.user_id)
    return {"revoked_sessions": revoked}


@router.get("/users/me")
async def me(principal: Principal = Depends(current_principal)) -> dict[str, Any]:
    return principal.user.public_dict()


@router.get("/users")
async def list_users(principal: Principal = Depends(require_owner),
                     box: Container = Depends(container)) -> dict[str, Any]:
    users = await box.users.find({"org_id": principal.org_id})
    return {"items": [u.public_dict() for u in users]}


@router.post("/users", status_code=201)
async def create_user(body: CreateUserRequest,
                      principal: Principal = Depends(require_owner),
                      box: Container = Depends(container)) -> dict[str, Any]:
    try:
        user = await box.users.create(principal.org_id, body.email, body.password,
                                      role=body.role, display_name=body.display_name)
    except ValueError as exc:
        raise api_error(400, "user.invalid", str(exc)) from exc
    return user.public_dict()


@router.get("/user-tokens")
async def list_tokens(principal: Principal = Depends(current_principal),
                      box: Container = Depends(container)) -> dict[str, Any]:
    tokens = await box.user_tokens.find({"org_id": principal.org_id})
    return {"items": [t.public_dict() for t in tokens]}


@router.post("/user-tokens", status_code=201)
async def create_token(body: CreateTokenRequest,
                       principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)) -> dict[str, Any]:
    record, plaintext = await box.user_tokens.create(
        principal.org_id, principal.user.user_id, body.name,
        label_constraints=body.label_constraints, expires_at=body.expires_at)
    # The only time the plaintext is ever returned.
    return {**record.public_dict(), "token": plaintext}


@router.delete("/user-tokens/{token_id}")
async def revoke_token(token_id: str, principal: Principal = Depends(current_principal),
                       box: Container = Depends(container)) -> dict[str, Any]:
    token = await box.user_tokens.get(token_id)
    if token is None or token.org_id != principal.org_id:
        raise api_error(404, "token.not_found", "token not found")
    await box.user_tokens.revoke(token_id)
    return {"revoked": True}


@router.patch("/users/{user_id}")
async def patch_user(user_id: str, body: PatchUserRequest,
                     principal: Principal = Depends(require_owner),
                     box: Container = Depends(container)) -> dict[str, Any]:
    from app.core.accounts import ROLES
    from app.core.auth import hash_password

    user = await box.users.get(user_id)
    if user is None or user.org_id != principal.org_id:
        raise api_error(404, "user.not_found", "user not found")
    if body.role is not None:
        if body.role not in ROLES:
            raise api_error(400, "user.bad_role", f"role must be one of {ROLES}")
        if user.user_id == principal.user.user_id and body.role != "owner":
            # Losing the last owner locks everyone out of user management.
            owners = [u for u in await box.users.find({"org_id": principal.org_id})
                      if u.role == "owner" and not u.disabled]
            if len(owners) <= 1:
                raise api_error(400, "user.last_owner",
                                "cannot demote the only owner in the org")
        user.role = body.role
    if body.display_name is not None:
        user.display_name = body.display_name
    if body.disabled is not None:
        user.disabled = body.disabled
        if body.disabled:
            # A disabled account must not keep a live session via its refresh token.
            await box.refresh_tokens.revoke_all_for(user_id)
    if body.password:
        user.password_hash = hash_password(body.password)
        await box.refresh_tokens.revoke_all_for(user_id)
    return (await box.users.save(user)).public_dict()


@router.delete("/users/{user_id}")
async def delete_user(user_id: str, principal: Principal = Depends(require_owner),
                      box: Container = Depends(container)) -> dict[str, Any]:
    user = await box.users.get(user_id)
    if user is None or user.org_id != principal.org_id:
        raise api_error(404, "user.not_found", "user not found")
    if user.user_id == principal.user.user_id:
        raise api_error(400, "user.self_delete", "you cannot delete your own account")
    await box.refresh_tokens.revoke_all_for(user_id)
    await box.users.delete(user_id)
    return {"deleted": True}
