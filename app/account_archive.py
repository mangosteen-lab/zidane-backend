"""Build and read the portable account archive.

Account skills, config maps, and secrets live in MongoDB, so the control plane writes
this archive itself — no agent is involved, unlike the per-agent portable archive.

Secret values are the one thing that may not travel in the clear. They are re-encrypted
under a key derived from a passphrase the caller supplies per export; the server never
stores that passphrase, so an archive that leaks is inert without it.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import tarfile
import time
from typing import Any

from cryptography.fernet import Fernet, InvalidToken

FORMAT_VERSION = 1
KINDS = ("skills", "config_maps", "secrets")
DIRECTORIES = {"skills": "skills", "config_maps": "config-maps", "secrets": "secrets"}
# The importing side only ever trusts manifest paths that match this exactly.
ARCHIVE_PATH = re.compile(r"(skills|config-maps|secrets)/[A-Za-z0-9._-]{1,140}\.json")
MAX_ARCHIVE_BYTES = 100 * 1024 * 1024
MAX_FILE_BYTES = 50 * 1024 * 1024
MAX_MEMBERS = 5_000
SCRYPT = {"n": 1 << 15, "r": 8, "p": 1}
SCRYPT_MAXMEM = 96 * 1024 * 1024
# Encrypted at export so a wrong passphrase fails loudly instead of yielding garbage.
CHECK_PLAINTEXT = b"zidane-account-archive"


class ArchiveError(Exception):
    """Carries the HTTP shape the route layer answers with."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _slug(name: str) -> str:
    """A file name is always generated: a resource name may contain anything."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-.")[:60]
    return cleaned or "item"


def _derive(passphrase: str, salt: bytes, parameters: dict[str, int]) -> Fernet:
    raw = hashlib.scrypt(
        passphrase.encode(),
        salt=salt,
        dklen=32,
        maxmem=SCRYPT_MAXMEM,
        **parameters,
    )
    return Fernet(base64.urlsafe_b64encode(raw))


def _scope(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "visibility": row.get("visibility", "all"),
        "agent_names": list(row.get("agent_names") or []),
    }


def _document(kind: str, row: dict[str, Any], cipher: Fernet | None) -> dict[str, Any]:
    if kind == "skills":
        return {"name": row["name"], "content": row["content"], **_scope(row)}
    if kind == "config_maps":
        return {"name": row["name"], "values": row.get("values") or {}, **_scope(row)}
    entries = row.get("entries") or {}
    if not cipher:
        raise ArchiveError(500, "archive.failed", "secrets need an export passphrase")
    return {
        "name": row["name"],
        "entries": {
            key: cipher.encrypt(value.encode()).decode()
            for key, value in entries.items()
        },
        **_scope(row),
    }


def build(resources: dict[str, list[dict[str, Any]]], passphrase: str) -> bytes:
    """Serialize account resources to gzipped tar bytes.

    Secret rows must already carry plaintext `entries`; visibility is exported by agent
    *name*, since agent IDs mean nothing in the account an archive is restored into.
    """
    cipher, secrets_manifest = None, None
    if resources.get("secrets"):
        if not passphrase:
            raise ArchiveError(
                400,
                "archive.passphrase_required",
                "exporting secrets needs a passphrase to encrypt their values",
            )
        salt = os.urandom(16)
        cipher = _derive(passphrase, salt, SCRYPT)
        secrets_manifest = {
            "encryption": "scrypt-fernet",
            "salt": base64.b64encode(salt).decode(),
            **SCRYPT,
            "check": cipher.encrypt(CHECK_PLAINTEXT).decode(),
        }

    exported_at = time.time()
    files: list[tuple[str, bytes]] = []
    for kind in KINDS:
        for index, row in enumerate(resources.get(kind) or [], start=1):
            body = json.dumps(
                _document(kind, row, cipher), indent=2, sort_keys=True
            ).encode()
            files.append(
                (f"{DIRECTORIES[kind]}/{index:04d}-{_slug(row['name'])}.json", body)
            )

    manifest = json.dumps(
        {
            "format_version": FORMAT_VERSION,
            "kind": "account",
            "exported_at": exported_at,
            "secrets": secrets_manifest,
            "files": [
                {
                    "path": path,
                    "sha256": hashlib.sha256(body).hexdigest(),
                    "size": len(body),
                }
                for path, body in files
            ],
        },
        indent=2,
    ).encode()

    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for path, body in [("manifest.json", manifest), *files]:
            info = tarfile.TarInfo(path)
            info.size, info.mode, info.mtime = len(body), 0o600, int(exported_at)
            archive.addfile(info, io.BytesIO(body))
    raw = buffer.getvalue()
    if len(raw) > MAX_ARCHIVE_BYTES:
        raise ArchiveError(413, "archive.too_large", "archive exceeds 100 MiB")
    return raw


def _members(raw: bytes) -> dict[str, bytes]:
    try:
        archive = tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz")
    except tarfile.TarError:
        raise ArchiveError(
            400, "archive.unreadable", "archive is not a readable .tar.gz"
        ) from None
    contents: dict[str, bytes] = {}
    with archive:
        for index, member in enumerate(archive):
            if index >= MAX_MEMBERS:
                raise ArchiveError(
                    400, "archive.too_many_files", "archive has too many entries"
                )
            if member.isdir():
                continue
            if not member.isfile():
                raise ArchiveError(
                    400,
                    "archive.unsafe_entry",
                    f"unsupported archive entry: {member.name}",
                )
            name = member.name.removeprefix("./")
            if name.startswith("/") or ".." in name.split("/"):
                raise ArchiveError(
                    400, "archive.unsafe_entry", f"unsafe archive path: {member.name}"
                )
            if member.size > MAX_FILE_BYTES:
                raise ArchiveError(413, "archive.too_large", f"{name} exceeds 50 MiB")
            handle = archive.extractfile(member)
            contents[name] = handle.read() if handle else b""
    return contents


def _json_document(path: str, body: bytes) -> dict[str, Any]:
    try:
        document = json.loads(body)
    except ValueError:
        raise ArchiveError(
            400, "archive.invalid_json", f"{path} is not valid JSON"
        ) from None
    if not isinstance(document, dict):
        raise ArchiveError(400, "archive.invalid_json", f"{path} is not an object")
    return document


def read(raw: bytes, passphrase: str) -> dict[str, Any]:
    """Verify an archive and return its resources, with secret values decrypted."""
    if not raw or len(raw) > MAX_ARCHIVE_BYTES:
        raise ArchiveError(413, "archive.too_large", "archive exceeds 100 MiB")
    contents = _members(raw)
    if "manifest.json" not in contents:
        raise ArchiveError(400, "archive.no_manifest", "archive has no manifest.json")
    manifest = _json_document("manifest.json", contents["manifest.json"])
    if manifest.get("format_version") != FORMAT_VERSION:
        raise ArchiveError(
            400,
            "archive.unsupported_version",
            f"unsupported archive format version: {manifest.get('format_version')}",
        )
    if manifest.get("kind") != "account":
        raise ArchiveError(400, "archive.wrong_kind", "this is not an account archive")

    cipher = None
    settings = manifest.get("secrets")
    if isinstance(settings, dict):
        if settings.get("encryption") != "scrypt-fernet":
            raise ArchiveError(
                400, "archive.unsupported_encryption", "unsupported secret encryption"
            )
        if not passphrase:
            raise ArchiveError(
                400,
                "archive.passphrase_required",
                "this archive's secrets need the passphrase used at export",
            )
        try:
            salt = base64.b64decode(settings.get("salt", ""), validate=True)
            parameters = {key: int(settings[key]) for key in SCRYPT}
        except (ValueError, KeyError, TypeError):
            raise ArchiveError(
                400, "archive.invalid_manifest", "malformed secret settings"
            ) from None
        # Bound the work a hostile manifest can ask for before deriving anything.
        if (
            len(salt) < 8
            or parameters["n"] > SCRYPT["n"]
            or parameters["r"] > 16
            or parameters["p"] > 4
        ):
            raise ArchiveError(
                400, "archive.invalid_manifest", "malformed secret settings"
            )
        cipher = _derive(passphrase, salt, parameters)
        try:
            if (
                cipher.decrypt(str(settings.get("check", "")).encode())
                != CHECK_PLAINTEXT
            ):
                raise InvalidToken
        except (InvalidToken, TypeError):
            raise ArchiveError(
                400,
                "archive.wrong_passphrase",
                "that passphrase does not open this archive",
            ) from None

    resources: dict[str, list[dict[str, Any]]] = {kind: [] for kind in KINDS}
    by_directory = {directory: kind for kind, directory in DIRECTORIES.items()}
    listed = manifest.get("files")
    if not isinstance(listed, list):
        raise ArchiveError(400, "archive.invalid_manifest", "manifest has no file list")
    for record in listed:
        if not isinstance(record, dict) or not isinstance(record.get("path"), str):
            raise ArchiveError(
                400, "archive.invalid_manifest", "malformed manifest entry"
            )
        path = record["path"]
        if not ARCHIVE_PATH.fullmatch(path):
            raise ArchiveError(
                400, "archive.unsafe_entry", f"unexpected archive path: {path}"
            )
        if path not in contents:
            raise ArchiveError(
                400, "archive.missing_file", f"{path} is listed but absent"
            )
        body = contents[path]
        if hashlib.sha256(body).hexdigest() != record.get("sha256"):
            raise ArchiveError(
                400, "archive.checksum_mismatch", f"{path} failed its checksum"
            )
        resources[by_directory[path.split("/")[0]]].append(
            _resource(path, _json_document(path, body), cipher)
        )
    return {
        "format_version": FORMAT_VERSION,
        "exported_at": manifest.get("exported_at"),
        "secrets_encrypted": cipher is not None,
        "resources": resources,
    }


def _resource(
    path: str, document: dict[str, Any], cipher: Fernet | None
) -> dict[str, Any]:
    name = document.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ArchiveError(400, "archive.invalid_resource", f"{path} has no name")
    visibility = document.get("visibility", "all")
    if visibility not in {"all", "selected", "none"}:
        raise ArchiveError(
            400, "archive.invalid_resource", f"{path} has an unknown visibility"
        )
    agent_names = document.get("agent_names") or []
    if not isinstance(agent_names, list) or any(
        not isinstance(n, str) for n in agent_names
    ):
        raise ArchiveError(
            400, "archive.invalid_resource", f"{path} has a malformed agent list"
        )
    common = {
        "name": name.strip(),
        "visibility": visibility,
        "agent_names": agent_names,
    }

    if path.startswith("skills/"):
        content = document.get("content")
        if not isinstance(content, str) or not content:
            raise ArchiveError(
                400, "archive.invalid_resource", f"{path} has no content"
            )
        return {**common, "content": content}
    if path.startswith("config-maps/"):
        values = document.get("values") or {}
        if not isinstance(values, dict) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in values.items()
        ):
            raise ArchiveError(
                400, "archive.invalid_resource", f"{path} has malformed values"
            )
        return {**common, "values": values}

    entries = document.get("entries")
    if not isinstance(entries, dict) or not entries:
        raise ArchiveError(400, "archive.invalid_resource", f"{path} has no entries")
    if not cipher:
        raise ArchiveError(
            400,
            "archive.passphrase_required",
            "this archive's secrets need a passphrase",
        )
    decrypted = {}
    for key, value in entries.items():
        if not isinstance(value, str):
            raise ArchiveError(
                400, "archive.invalid_resource", f"{path} has a malformed entry"
            )
        try:
            decrypted[key] = cipher.decrypt(value.encode()).decode()
        except (InvalidToken, UnicodeDecodeError):
            raise ArchiveError(
                400, "archive.wrong_passphrase", f"{path} could not be decrypted"
            ) from None
    return {**common, "entries": decrypted}
