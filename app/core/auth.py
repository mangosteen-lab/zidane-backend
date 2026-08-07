"""Password hashing and token minting.

JWT is implemented against stdlib `hmac` rather than pulling in python-jose: HS256 is
~40 lines, and the dependency has a poor CVE history for what it buys us.

Password hashing prefers argon2id and falls back to PBKDF2-HMAC-SHA256 at 600k iterations
when argon2-cffi is absent. The algorithm is encoded in the stored string, so verification
dispatches correctly and a later argon2 install upgrades new hashes without a migration.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any

_PBKDF2_ITERATIONS = 600_000

try:  # pragma: no cover - depends on the install
    from argon2 import PasswordHasher
    from argon2.exceptions import VerifyMismatchError

    _hasher: Any | None = PasswordHasher()
except ImportError:  # pragma: no cover
    _hasher = None
    VerifyMismatchError = Exception  # type: ignore[assignment,misc]


# --------------------------------------------------------------------------- passwords

def hash_password(password: str) -> str:
    if _hasher is not None:
        return _hasher.hash(password)
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${_PBKDF2_ITERATIONS}${_b64(salt)}${_b64(dk)}"


def verify_password(password: str, stored: str) -> bool:
    if not stored:
        return False
    if stored.startswith("pbkdf2_sha256$"):
        try:
            _, iterations, salt_b64, digest_b64 = stored.split("$", 3)
            dk = hashlib.pbkdf2_hmac(
                "sha256", password.encode(), _unb64(salt_b64), int(iterations))
        except (ValueError, TypeError):
            return False
        return hmac.compare_digest(dk, _unb64(digest_b64))
    if _hasher is None:  # pragma: no cover - argon2 hash but no argon2 installed
        return False
    try:
        return bool(_hasher.verify(stored, password))
    except VerifyMismatchError:
        return False
    except Exception:  # noqa: BLE001 - malformed hash
        return False


# --------------------------------------------------------------------------- api tokens

TOKEN_PREFIX = "zdn"


def generate_user_token() -> tuple[str, str, str]:
    """Return (plaintext, sha256 hash, display prefix). The plaintext is shown once."""
    raw = secrets.token_urlsafe(32)
    plaintext = f"{TOKEN_PREFIX}_{raw}"
    return plaintext, hash_token(plaintext), plaintext[:12]


def hash_token(plaintext: str) -> str:
    return "sha256:" + hashlib.sha256(plaintext.encode()).hexdigest()


# --------------------------------------------------------------------------- jwt (HS256)

class TokenError(ValueError):
    pass


def encode_jwt(claims: dict[str, Any], secret: str, ttl_seconds: int) -> str:
    now = int(time.time())
    body = {**claims, "iat": now, "exp": now + ttl_seconds}
    header = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = _b64(json.dumps(body, separators=(",", ":"), default=str).encode())
    signing_input = f"{header}.{payload}".encode()
    signature = _b64(hmac.new(secret.encode(), signing_input, hashlib.sha256).digest())
    return f"{header}.{payload}.{signature}"


def decode_jwt(token: str, secret: str) -> dict[str, Any]:
    try:
        header_b64, payload_b64, signature_b64 = token.split(".")
    except ValueError as exc:
        raise TokenError("malformed token") from exc

    expected = hmac.new(
        secret.encode(), f"{header_b64}.{payload_b64}".encode(), hashlib.sha256).digest()
    if not hmac.compare_digest(_unb64(signature_b64), expected):
        raise TokenError("bad signature")

    try:
        claims = json.loads(_unb64(payload_b64))
    except (ValueError, TypeError) as exc:
        raise TokenError("malformed payload") from exc

    if int(claims.get("exp", 0)) < int(time.time()):
        raise TokenError("token expired")
    return claims


class TokenService:
    """Mints the two JWT flavours: web access tokens and agent session tokens."""

    def __init__(self, secret: str, access_ttl: int = 3600, session_ttl: int = 86400,
                 refresh_ttl: int = 2592000):
        self._secret = secret
        self._access_ttl = access_ttl
        self._session_ttl = session_ttl
        self._refresh_ttl = refresh_ttl

    def create_access_token(self, user_id: str, org_id: str, role: str) -> str:
        return encode_jwt({"sub": user_id, "org": org_id, "role": role, "kind": "access"},
                          self._secret, self._access_ttl)

    def verify_access_token(self, token: str) -> dict[str, Any]:
        claims = decode_jwt(token, self._secret)
        if claims.get("kind") != "access":
            raise TokenError("wrong token kind")
        return claims

    def create_refresh_token(self, user_id: str, org_id: str) -> tuple[str, str]:
        """Returns (plaintext, hash). Refresh tokens rotate on every use, and only the
        hash is stored, so a database read cannot mint a session."""
        token = encode_jwt({"sub": user_id, "org": org_id, "kind": "refresh",
                            "jti": secrets.token_urlsafe(16)},
                           self._secret, self._refresh_ttl)
        return token, hash_token(token)

    def verify_refresh_token(self, token: str) -> dict[str, Any]:
        claims = decode_jwt(token, self._secret)
        if claims.get("kind") != "refresh":
            raise TokenError("wrong token kind")
        return claims

    def create_session_token(self, agent_id: str, org_id: str, owner: str) -> str:
        return encode_jwt({"agent_id": agent_id, "org": org_id, "owner": owner,
                           "kind": "agent_session"}, self._secret, self._session_ttl)

    def verify_session_token(self, token: str) -> dict[str, Any]:
        claims = decode_jwt(token, self._secret)
        if claims.get("kind") != "agent_session":
            raise TokenError("wrong token kind")
        if not claims.get("agent_id"):
            raise TokenError("missing agent_id")
        return claims


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _unb64(data: str) -> bytes:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


def random_id() -> str:
    return os.urandom(16).hex()
