"""Read a `.env` file into the process environment.

Deliberately not pydantic-settings' own `.env` support: `Settings` is a plain dataclass
reading `os.environ`, and every other consumer here (the E2E harness, docker compose,
`ZIDANE_*` overrides on the command line) already speaks environment variables. This keeps
one source of truth and adds a file in front of it.

Precedence, matching what vite does on the web side: **the real environment wins.** A
value exported in the shell overrides the file, so a one-off
`ZIDANE_MONGO_URI=... make run` behaves the way anyone would expect.

Set `ZIDANE_ENV_FILE` to point at a different file, or to an empty string to skip loading
entirely — which is what the test suite and the E2E harness do, so a developer's local
`.env` can never change what they assert.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path

logger = logging.getLogger("zidane.env")

_LOADED = False


def load_env_file(path: str | os.PathLike[str] | None = None, *,
                  force: bool = False) -> dict[str, str]:
    """Populate `os.environ` from a dotenv file. Returns what it applied.

    Runs once per process unless `force` is set; `get_settings()` is called from more
    than one place and re-reading the file each time would let a mid-flight edit apply
    to half a process.
    """
    global _LOADED
    if _LOADED and not force:
        return {}

    configured = os.environ.get("ZIDANE_ENV_FILE")
    if configured is not None and not configured.strip():
        # Applies to an explicit path too: the flag means "no dotenv", not "no default".
        _LOADED = True
        return {}
    if path is None:
        path = configured or ".env"

    _LOADED = True
    target = Path(path)
    if not target.is_file():
        return {}

    applied: dict[str, str] = {}
    for raw in target.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, separator, value = line.partition("=")
        if not separator:
            continue
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if not key or key in os.environ:
            continue                        # the real environment wins
        os.environ[key] = value
        applied[key] = value

    if applied:
        logger.info("loaded %d setting(s) from %s", len(applied), target)
    return applied
