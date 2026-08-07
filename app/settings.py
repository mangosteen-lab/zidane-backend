"""Process configuration, read from the environment.

Every backing service is optional: with no Mongo the repositories keep state in memory,
which is what lets the unit suite run with zero infrastructure (the convention modric uses).
"""
from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field

from app.env_file import load_env_file


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name, "")
    if not raw:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class Settings:
    # --- identity -------------------------------------------------------
    replica_id: str = field(
        default_factory=lambda: _env("ZIDANE_REPLICA_ID") or socket.gethostname())
    public_url: str = field(default_factory=lambda: _env("ZIDANE_PUBLIC_URL", "http://localhost:17001"))

    # --- storage --------------------------------------------------------
    mongo_uri: str = field(default_factory=lambda: _env("ZIDANE_MONGO_URI"))
    mongo_db: str = field(default_factory=lambda: _env("ZIDANE_MONGO_DB", "zidane"))
    mongo_username: str = field(default_factory=lambda: _env("ZIDANE_MONGO_USERNAME"))
    mongo_password: str = field(default_factory=lambda: _env("ZIDANE_MONGO_PASSWORD"))
    mongo_auth_source: str = field(default_factory=lambda: _env("ZIDANE_MONGO_AUTH_SOURCE"))

    redis_url: str = field(default_factory=lambda: _env("ZIDANE_REDIS_URL"))
    redis_username: str = field(default_factory=lambda: _env("ZIDANE_REDIS_USERNAME"))
    redis_password: str = field(default_factory=lambda: _env("ZIDANE_REDIS_PASSWORD"))

    # --- logs -----------------------------------------------------------
    log_store: str = field(default_factory=lambda: _env("ZIDANE_LOG_STORE", "disk"))
    log_dir: str = field(default_factory=lambda: _env("ZIDANE_LOG_DIR", "task_logs"))
    log_bucket: str = field(default_factory=lambda: _env("ZIDANE_LOG_BUCKET"))
    log_prefix: str = field(default_factory=lambda: _env("ZIDANE_LOG_PREFIX", "zidane"))
    log_region: str = field(default_factory=lambda: _env("ZIDANE_LOG_REGION"))
    log_endpoint_url: str = field(default_factory=lambda: _env("ZIDANE_LOG_ENDPOINT_URL"))
    log_connection_string: str = field(
        default_factory=lambda: _env("ZIDANE_LOG_CONNECTION_STRING"))
    log_retention_days: int = field(
        default_factory=lambda: _env_int("ZIDANE_LOG_RETENTION_DAYS", 30))
    log_tail_bytes: int = field(
        default_factory=lambda: _env_int("ZIDANE_LOG_TAIL_BYTES", 65536))

    # --- this process's own log ------------------------------------------
    # Distinct from the settings above, which govern *task* logs. The service always
    # writes to stdout; app_log_file adds a rotating copy on disk. Empty disables it.
    app_log_file: str = field(
        default_factory=lambda: _env("ZIDANE_LOG_FILE", "logs/backend.log"))
    # Empty means "DEBUG when ZIDANE_DEBUG is set, INFO otherwise".
    app_log_level: str = field(default_factory=lambda: _env("ZIDANE_LOG_LEVEL"))
    app_log_max_mb: int = field(default_factory=lambda: _env_int("ZIDANE_LOG_MAX_MB", 50))
    # Total files kept, current one included: 5 x 50MB caps the log at 250MB.
    app_log_file_count: int = field(
        default_factory=lambda: _env_int("ZIDANE_LOG_FILE_COUNT", 5))

    # --- auth -----------------------------------------------------------
    jwt_secret: str = field(
        default_factory=lambda: _env("ZIDANE_JWT_SECRET", "dev-insecure-secret"))
    jwt_algorithm: str = "HS256"
    access_token_ttl: int = field(
        default_factory=lambda: _env_int("ZIDANE_ACCESS_TOKEN_TTL", 3600))
    session_token_ttl: int = field(
        default_factory=lambda: _env_int("ZIDANE_SESSION_TOKEN_TTL", 86400))
    refresh_token_ttl: int = field(
        default_factory=lambda: _env_int("ZIDANE_REFRESH_TOKEN_TTL", 2592000))
    master_key: str = field(default_factory=lambda: _env("ZIDANE_MASTER_KEY"))
    # Public sign-up. Each account created this way gets its own org, which is the
    # isolation boundary for every resource — see docs/design/01-data-model.md §1.
    allow_signup: bool = field(
        default_factory=lambda: _env_bool("ZIDANE_ALLOW_SIGNUP", True))

    # Refuse to start rather than fall back to in-memory when Mongo is configured but
    # unreachable. Off by default (degrading is deliberate — see Infrastructure), on for
    # `make run`, where silently losing every account on restart is the worse outcome.
    require_mongo: bool = field(
        default_factory=lambda: _env_bool("ZIDANE_REQUIRE_MONGO", False))

    # --- scheduling -----------------------------------------------------
    heartbeat_interval: int = field(
        default_factory=lambda: _env_int("ZIDANE_HEARTBEAT_INTERVAL", 15))
    heartbeat_miss_limit: int = field(
        default_factory=lambda: _env_int("ZIDANE_HEARTBEAT_MISS_LIMIT", 3))
    unschedulable_timeout: int = field(
        default_factory=lambda: _env_int("ZIDANE_UNSCHEDULABLE_TIMEOUT", 1800))
    placement_poll_interval: float = field(
        default_factory=lambda: float(_env_int("ZIDANE_PLACEMENT_POLL_MS", 1000)) / 1000.0)
    dispatch_grace_seconds: int = field(
        default_factory=lambda: _env_int("ZIDANE_DISPATCH_GRACE", 60))
    max_concurrent_executions: int = field(
        default_factory=lambda: _env_int("ZIDANE_MAX_CONCURRENT_EXECUTIONS", 200))

    # --- skills -----------------------------------------------------------
    # strict: a compiled plan must be approved before it can run.
    # review: first run needs approval, later cache hits run freely.
    # trusted: compiled plans run immediately (still audited).
    skill_policy: str = field(default_factory=lambda: _env("ZIDANE_SKILL_POLICY", "review"))
    # When true, admins/owners skip the chat approval gate. Off by default: approving
    # is cheap, and an ungated agent editing production resources is not.
    chat_full_access: bool = field(
        default_factory=lambda: _env_bool("ZIDANE_CHAT_FULL_ACCESS", False))

    # --- audit -----------------------------------------------------------
    audit_enabled: bool = field(
        default_factory=lambda: _env_bool("ZIDANE_AUDIT_ENABLED", True))
    audit_retention_days: int = field(
        default_factory=lambda: _env_int("ZIDANE_AUDIT_RETENTION_DAYS", 90))

    # --- notifications ---------------------------------------------------
    smtp_host: str = field(default_factory=lambda: _env("ZIDANE_SMTP_HOST"))
    smtp_port: int = field(default_factory=lambda: _env_int("ZIDANE_SMTP_PORT", 587))
    smtp_username: str = field(default_factory=lambda: _env("ZIDANE_SMTP_USERNAME"))
    smtp_password: str = field(default_factory=lambda: _env("ZIDANE_SMTP_PASSWORD"))
    smtp_from: str = field(default_factory=lambda: _env("ZIDANE_SMTP_FROM"))
    smtp_tls: bool = field(default_factory=lambda: _env_bool("ZIDANE_SMTP_TLS", True))

    # --- agent releases ---------------------------------------------------
    agent_release_url: str = field(default_factory=lambda: _env("ZIDANE_AGENT_RELEASE_URL"))
    agent_release_version: str = field(
        default_factory=lambda: _env("ZIDANE_AGENT_RELEASE_VERSION"))
    agent_release_sha256: str = field(
        default_factory=lambda: _env("ZIDANE_AGENT_RELEASE_SHA256"))

    # --- misc -----------------------------------------------------------
    bootstrap_email: str = field(default_factory=lambda: _env("ZIDANE_BOOTSTRAP_EMAIL"))
    bootstrap_password: str = field(default_factory=lambda: _env("ZIDANE_BOOTSTRAP_PASSWORD"))
    debug: bool = field(default_factory=lambda: _env_bool("ZIDANE_DEBUG"))


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        # Before the fields read os.environ, not after — a dataclass default_factory
        # runs at construction time.
        load_env_file()
        _settings = Settings()
    return _settings


def reset_settings() -> None:
    """Test hook — force a re-read of the environment."""
    global _settings
    _settings = None
