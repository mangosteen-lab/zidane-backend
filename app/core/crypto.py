"""Envelope encryption for secrets at rest (design D7 / docs/design/07 §5).

Two layers, so key rotation is a re-wrap of a handful of DEKs rather than a re-encryption
of every stored value:

* a per-org **DEK** (AES-256-GCM) encrypts the values,
* a process-wide **KEK**, derived from `ZIDANE_MASTER_KEY`, wraps each DEK.

Ciphertext is stored as `{v, dek_id, ct, nonce}`. `v` is the scheme version, so a stored
value always says how to read it.

**When no master key is configured** the vault runs in `plaintext` mode: values are stored
as-is under `v: 0` and every write logs a warning. That keeps development and the test
suite working without ceremony, and — critically — makes the weaker state *visible in the
data* rather than an invisible property of the deployment.
"""
from __future__ import annotations

import base64
import hashlib
import logging
import os
import secrets
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger("zidane.crypto")

SCHEME_PLAINTEXT = 0
SCHEME_AESGCM = 1

try:  # pragma: no cover - depends on the install
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    _HAVE_AESGCM = True
except ImportError:  # pragma: no cover
    AESGCM = None  # type: ignore[assignment]
    _HAVE_AESGCM = False


class VaultError(RuntimeError):
    pass


@dataclass
class WrappedDEK:
    dek_id: str
    org_id: str
    wrapped: str      # base64 of the KEK-encrypted DEK
    nonce: str
    created_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"dek_id": self.dek_id, "org_id": self.org_id,
                "wrapped": self.wrapped, "nonce": self.nonce,
                "created_at": self.created_at}


def derive_kek(master_key: str) -> bytes:
    """32 bytes from whatever the operator supplied.

    Accepts a base64 32-byte key directly; anything else is hashed, so a passphrase in
    `ZIDANE_MASTER_KEY` still yields a valid key rather than an obscure length error.
    """
    if not master_key:
        raise VaultError("no master key")
    try:
        raw = base64.b64decode(master_key, validate=True)
        if len(raw) == 32:
            return raw
    except (ValueError, TypeError):
        pass
    return hashlib.sha256(master_key.encode()).digest()


class Vault:
    """Encrypts and decrypts secret values, one DEK per org."""

    def __init__(self, master_key: str = "", dek_store: Any = None):
        self._master_key = master_key
        self._dek_store = dek_store          # optional repository for persistence
        self._deks: dict[str, bytes] = {}    # dek_id -> plaintext DEK
        self._org_dek: dict[str, str] = {}   # org_id -> dek_id
        self._kek: bytes | None = None
        if master_key:
            if not _HAVE_AESGCM:
                raise VaultError(
                    "ZIDANE_MASTER_KEY is set but the `cryptography` package is not "
                    "installed; refusing to start with secrets unprotected")
            self._kek = derive_kek(master_key)

    @property
    def enabled(self) -> bool:
        return self._kek is not None

    @property
    def mode(self) -> str:
        return "aes-256-gcm" if self.enabled else "plaintext"

    # ------------------------------------------------------------------ keys
    async def _dek_for(self, org_id: str) -> tuple[str, bytes]:
        dek_id = self._org_dek.get(org_id)
        if dek_id is not None:
            return dek_id, self._deks[dek_id]

        if self._dek_store is not None:
            stored = await self._dek_store.find_one({"org_id": org_id})
            if stored is not None:
                dek = self._unwrap(stored)
                self._deks[stored.dek_id] = dek
                self._org_dek[org_id] = stored.dek_id
                return stored.dek_id, dek

        dek = AESGCM.generate_key(bit_length=256) if self.enabled else secrets.token_bytes(32)
        dek_id = secrets.token_hex(8)
        self._deks[dek_id] = dek
        self._org_dek[org_id] = dek_id
        if self._dek_store is not None and self.enabled:
            await self._dek_store.save(self._wrap(dek_id, org_id, dek))
        return dek_id, dek

    def _wrap(self, dek_id: str, org_id: str, dek: bytes) -> WrappedDEK:
        import time

        nonce = os.urandom(12)
        wrapped = AESGCM(self._kek).encrypt(nonce, dek, dek_id.encode())
        return WrappedDEK(dek_id=dek_id, org_id=org_id,
                          wrapped=base64.b64encode(wrapped).decode(),
                          nonce=base64.b64encode(nonce).decode(),
                          created_at=time.time())

    def _unwrap(self, stored: WrappedDEK) -> bytes:
        if not self.enabled:
            raise VaultError("a wrapped DEK exists but no master key is configured; "
                             "set ZIDANE_MASTER_KEY to read existing secrets")
        return AESGCM(self._kek).decrypt(
            base64.b64decode(stored.nonce), base64.b64decode(stored.wrapped),
            stored.dek_id.encode())

    # --------------------------------------------------------------- values
    async def encrypt(self, org_id: str, plaintext: str) -> dict[str, Any]:
        if plaintext == "":
            return {"v": SCHEME_PLAINTEXT, "ct": ""}
        if not self.enabled:
            logger.warning(
                "storing a secret unencrypted: ZIDANE_MASTER_KEY is not set "
                "(org %s)", org_id, extra={"org_id": org_id})
            return {"v": SCHEME_PLAINTEXT, "ct": plaintext}
        dek_id, dek = await self._dek_for(org_id)
        nonce = os.urandom(12)
        ciphertext = AESGCM(dek).encrypt(nonce, plaintext.encode(), org_id.encode())
        return {"v": SCHEME_AESGCM, "dek_id": dek_id,
                "ct": base64.b64encode(ciphertext).decode(),
                "nonce": base64.b64encode(nonce).decode()}

    async def decrypt(self, org_id: str, blob: Any) -> str:
        if not blob:
            return ""
        if isinstance(blob, str):
            return blob  # legacy plain value written before the vault existed
        version = int(blob.get("v", SCHEME_PLAINTEXT))
        if version == SCHEME_PLAINTEXT:
            return str(blob.get("ct", ""))
        if not self.enabled:
            raise VaultError(
                "this value is encrypted but ZIDANE_MASTER_KEY is not set")
        dek_id = blob.get("dek_id", "")
        dek = self._deks.get(dek_id)
        if dek is None:
            _, dek = await self._dek_for(org_id)
            if dek_id and dek_id not in self._deks:
                raise VaultError(f"unknown DEK {dek_id!r} for org {org_id}")
        return AESGCM(dek).decrypt(
            base64.b64decode(blob["nonce"]), base64.b64decode(blob["ct"]),
            org_id.encode()).decode()

    async def rotate(self, org_id: str) -> str:
        """Mint a fresh DEK for an org. Existing values stay readable via their own
        `dek_id`, so rotation does not require a rewrite pass."""
        self._org_dek.pop(org_id, None)
        dek_id, _ = await self._dek_for(org_id)
        return dek_id


class DEKRepositoryMixin:
    """Marker for the repository shape `Vault` expects: `find_one` and `save`."""
