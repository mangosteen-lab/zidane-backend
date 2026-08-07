"""Per-user LLM configuration. The API key is write-only and encrypted at rest."""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.crypto import Vault
from app.core.llm.provider import LLMProvider, build_provider
from app.core.repository import Repository

PROVIDERS = ("anthropic", "openai", "azure-openai", "deepseek", "stub")

DEFAULT_MODELS = {
    "anthropic": "claude-opus-5",
    "openai": "gpt-4o",
    "azure-openai": "gpt-4o",
    # deepseek-reasoner cannot do tool calls, which the compiler and assistant need.
    "deepseek": "deepseek-chat",
    "stub": "stub",
}


@dataclass
class LLMConfigRecord:
    llm_config_id: str
    org_id: str
    owner: str = ""                       # empty means the org default
    provider: str = "anthropic"
    model: str = "claude-opus-5"
    api_key_enc: dict[str, Any] = field(default_factory=dict)
    base_url: str = ""
    max_tokens: int = 8192
    temperature: float = 0.0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def public_dict(self) -> dict[str, Any]:
        data = self.to_dict()
        # Never return the key, encrypted or not — only whether one is set.
        data.pop("api_key_enc", None)
        data["has_api_key"] = bool(self.api_key_enc.get("ct"))
        return data


class LLMConfigRepository(Repository[LLMConfigRecord]):
    collection = "llm_configs"
    key_field = "llm_config_id"

    def _decode(self, data: dict[str, Any]) -> LLMConfigRecord:
        return LLMConfigRecord(
            llm_config_id=data["llm_config_id"], org_id=data.get("org_id", ""),
            owner=data.get("owner", ""),
            provider=data.get("provider", "anthropic"),
            model=data.get("model", "claude-opus-5"),
            api_key_enc=dict(data.get("api_key_enc") or {}),
            base_url=data.get("base_url", ""),
            max_tokens=int(data.get("max_tokens", 8192)),
            temperature=float(data.get("temperature", 0.0)),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def for_user(self, org_id: str, user_id: str) -> LLMConfigRecord | None:
        """The user's own config, falling back to the org default.

        A per-user key is the point of the feature, but an org that provisions one
        shared key should not force every user to paste it.
        """
        own = await self.find_one({"org_id": org_id, "owner": user_id})
        if own is not None:
            return own
        return await self.find_one({"org_id": org_id, "owner": ""})

    async def upsert(self, org_id: str, owner: str, vault: Vault, *, provider: str,
                     model: str = "", api_key: str = "", base_url: str = "",
                     max_tokens: int = 8192,
                     temperature: float = 0.0) -> LLMConfigRecord:
        if provider not in PROVIDERS:
            raise ValueError(f"provider must be one of {PROVIDERS}")
        record = await self.find_one({"org_id": org_id, "owner": owner})
        if record is None:
            record = LLMConfigRecord(llm_config_id=str(uuid.uuid4()), org_id=org_id,
                                     owner=owner)
        record.provider = provider
        record.model = model or DEFAULT_MODELS.get(provider, "")
        record.base_url = base_url
        record.max_tokens = max_tokens
        record.temperature = temperature
        if api_key:
            record.api_key_enc = await vault.encrypt(org_id, api_key)
        # A blank key on update means "unchanged" — the same rule as a sensitive
        # config-map value, so a settings form can round-trip without wiping it.
        record.updated_at = time.time()
        return await self.save(record)


class LLMService:
    """Builds a provider for a user, decrypting their key in the request path only."""

    def __init__(self, repo: LLMConfigRepository, vault: Vault):
        self._repo = repo
        self._vault = vault
        self._override: LLMProvider | None = None

    def set_override(self, provider: LLMProvider | None) -> None:
        """Test / offline hook: force every caller onto one provider instance."""
        self._override = provider

    async def config_for(self, org_id: str, user_id: str) -> LLMConfigRecord | None:
        return await self._repo.for_user(org_id, user_id)

    async def provider_for(self, org_id: str, user_id: str) -> LLMProvider:
        if self._override is not None:
            return self._override
        record = await self._repo.for_user(org_id, user_id)
        if record is None:
            raise LookupError(
                "no LLM configuration for this user or org; set one under Settings → LLM")
        api_key = await self._vault.decrypt(org_id, record.api_key_enc)
        if not api_key and record.provider != "stub":
            raise LookupError(f"LLM configuration for {record.provider} has no API key")
        return build_provider(record.provider, api_key, record.model, record.base_url)

    async def fingerprint(self, org_id: str, user_id: str) -> str:
        """Provider+model identity, which is part of the compiled-plan cache key."""
        if self._override is not None:
            return f"{self._override.name}:override"
        record = await self._repo.for_user(org_id, user_id)
        return f"{record.provider}:{record.model}" if record else "none:none"
