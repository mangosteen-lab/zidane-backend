"""Orgs, users and agent-registration tokens."""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.auth import (
    generate_user_token,
    hash_password,
    hash_token,
    verify_password,
)
from app.core.repository import Repository

ROLES = ("viewer", "operator", "admin", "owner")
_ROLE_RANK = {role: rank for rank, role in enumerate(ROLES)}


def role_at_least(role: str, minimum: str) -> bool:
    return _ROLE_RANK.get(role, -1) >= _ROLE_RANK.get(minimum, 99)


@dataclass
class Org:
    org_id: str
    name: str
    settings: dict[str, Any] = field(default_factory=lambda: {
        "log_retention_days": 30,
        "default_task_timeout": 3600,
        "max_concurrent_executions": 200,
    })
    created_at: float = field(default_factory=time.time)


@dataclass
class User:
    user_id: str
    org_id: str
    email: str
    password_hash: str
    display_name: str = ""
    role: str = "operator"
    disabled: bool = False
    last_login_at: float = 0.0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def public_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data.pop("password_hash", None)
        return data


@dataclass
class UserToken:
    token_id: str
    org_id: str
    owner: str
    name: str
    token_hash: str
    prefix: str
    scopes: list[str] = field(default_factory=lambda: ["agent:register"])
    label_constraints: dict[str, str] = field(default_factory=dict)
    expires_at: float = 0.0
    last_used_at: float = 0.0
    revoked: bool = False
    created_at: float = field(default_factory=time.time)

    @property
    def expired(self) -> bool:
        return bool(self.expires_at) and self.expires_at < time.time()

    def public_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data.pop("token_hash", None)
        return data


class OrgRepository(Repository[Org]):
    collection = "orgs"
    key_field = "org_id"

    def _decode(self, data: dict[str, Any]) -> Org:
        return Org(org_id=data["org_id"], name=data.get("name", ""),
                   settings=dict(data.get("settings", {})),
                   created_at=data.get("created_at", time.time()))

    async def create(self, name: str) -> Org:
        return await self.save(Org(org_id=str(uuid.uuid4()), name=name))


class UserRepository(Repository[User]):
    collection = "users"
    key_field = "user_id"

    def _decode(self, data: dict[str, Any]) -> User:
        return User(
            user_id=data["user_id"], org_id=data.get("org_id", ""),
            email=data.get("email", ""), password_hash=data.get("password_hash", ""),
            display_name=data.get("display_name", ""), role=data.get("role", "operator"),
            disabled=bool(data.get("disabled", False)),
            last_login_at=data.get("last_login_at", 0.0),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, email: str, password: str,
                     role: str = "operator", display_name: str = "") -> User:
        if role not in ROLES:
            raise ValueError(f"unknown role {role!r}")
        if await self.find_by_email(org_id, email):
            raise ValueError(f"user {email!r} already exists")
        return await self.save(User(
            user_id=str(uuid.uuid4()), org_id=org_id, email=email.strip().lower(),
            password_hash=hash_password(password), role=role,
            display_name=display_name or email.split("@")[0]))

    async def find_by_email(self, org_id: str, email: str) -> User | None:
        return await self.find_one({"org_id": org_id, "email": email.strip().lower()})

    async def find_by_email_anywhere(self, email: str) -> User | None:
        """Look an address up across every org.

        Sign-in takes an email and no org, so an address has to identify exactly one
        account globally — signup uses this to refuse a duplicate rather than create a
        second account that could never be signed into.
        """
        return await self.find_one({"email": email.strip().lower()})

    async def authenticate(self, email: str, password: str,
                           org_id: str | None = None) -> User | None:
        query: dict[str, Any] = {"email": email.strip().lower()}
        if org_id:
            query["org_id"] = org_id
        user = await self.find_one(query)
        if user is None or user.disabled:
            return None
        if not verify_password(password, user.password_hash):
            return None
        user.last_login_at = time.time()
        await self.save(user)
        return user


class UserTokenRepository(Repository[UserToken]):
    collection = "user_tokens"
    key_field = "token_id"

    def _decode(self, data: dict[str, Any]) -> UserToken:
        return UserToken(
            token_id=data["token_id"], org_id=data.get("org_id", ""),
            owner=data.get("owner", ""), name=data.get("name", ""),
            token_hash=data.get("token_hash", ""), prefix=data.get("prefix", ""),
            scopes=list(data.get("scopes", ["agent:register"])),
            label_constraints=dict(data.get("label_constraints", {})),
            expires_at=data.get("expires_at", 0.0),
            last_used_at=data.get("last_used_at", 0.0),
            revoked=bool(data.get("revoked", False)),
            created_at=data.get("created_at", time.time()))

    async def create(self, org_id: str, owner: str, name: str,
                     label_constraints: dict[str, str] | None = None,
                     expires_at: float = 0.0) -> tuple[UserToken, str]:
        """Returns (record, plaintext). The plaintext is never stored or retrievable again."""
        plaintext, token_hash, prefix = generate_user_token()
        record = UserToken(
            token_id=str(uuid.uuid4()), org_id=org_id, owner=owner, name=name,
            token_hash=token_hash, prefix=prefix,
            label_constraints=dict(label_constraints or {}), expires_at=expires_at)
        await self.save(record)
        return record, plaintext

    async def verify(self, plaintext: str) -> UserToken | None:
        """Resolve a presented token. Returns None for unknown, revoked or expired tokens."""
        if not plaintext:
            return None
        record = await self.find_one({"token_hash": hash_token(plaintext)})
        if record is None or record.revoked or record.expired:
            return None
        record.last_used_at = time.time()
        await self.save(record)
        return record

    async def revoke(self, token_id: str) -> bool:
        record = await self.get(token_id)
        if record is None:
            return False
        record.revoked = True
        await self.save(record)
        return True


@dataclass
class RefreshToken:
    token_id: str
    user_id: str
    org_id: str
    token_hash: str
    expires_at: float
    revoked: bool = False
    created_at: float = field(default_factory=time.time)


class RefreshTokenRepository(Repository[RefreshToken]):
    collection = "refresh_tokens"
    key_field = "token_id"

    def _decode(self, data: dict[str, Any]) -> RefreshToken:
        return RefreshToken(
            token_id=data["token_id"], user_id=data.get("user_id", ""),
            org_id=data.get("org_id", ""), token_hash=data.get("token_hash", ""),
            expires_at=data.get("expires_at", 0.0),
            revoked=bool(data.get("revoked", False)),
            created_at=data.get("created_at", time.time()))

    async def issue(self, user_id: str, org_id: str, token_hash: str,
                    ttl: int) -> RefreshToken:
        return await self.save(RefreshToken(
            token_id=str(uuid.uuid4()), user_id=user_id, org_id=org_id,
            token_hash=token_hash, expires_at=time.time() + ttl))

    async def consume(self, plaintext: str) -> RefreshToken | None:
        """Single-use: a valid token is revoked as it is redeemed.

        Replay of an already-used token is how a stolen refresh token is normally
        detected, so redemption must not be idempotent.
        """
        record = await self.find_one({"token_hash": hash_token(plaintext)})
        if record is None or record.revoked or record.expires_at < time.time():
            return None
        record.revoked = True
        await self.save(record)
        return record

    async def revoke_all_for(self, user_id: str) -> int:
        count = 0
        for record in await self.find({"user_id": user_id, "revoked": False}):
            record.revoked = True
            await self.save(record)
            count += 1
        return count
