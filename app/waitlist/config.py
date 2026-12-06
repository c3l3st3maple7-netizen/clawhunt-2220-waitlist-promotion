"""Configuration read from the environment only.

Nothing here has a production default that could point at the wrong place: the
database URL and the Redis URL have to be given, and a value that is present but
unusable stops the process at start-up instead of being silently replaced.
"""

from __future__ import annotations

import os
import uuid

DEFAULT_CUTOFF_MINUTES = 60
DEFAULT_SCAN_INTERVAL_SECONDS = 300
DEFAULT_MAX_ATTEMPTS = 5
DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 60
DEFAULT_LOCK_TIMEOUT_SECONDS = 5
DEFAULT_DB_RETRY_ATTEMPTS = 3
DEFAULT_ISOLATION_LEVEL = "READ COMMITTED"
ISOLATION_LEVELS = ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE")


class ConfigError(RuntimeError):
    """An environment value is missing or unusable."""


def _int_from_env(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if not minimum <= value <= maximum:
        raise ConfigError(f"{name} must be between {minimum} and {maximum}, got {value}")
    return value


def _text_from_env(name: str, default: str | None = None) -> str | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip()


def database_url(*, required: bool = True) -> str:
    """``DATABASE_URL`` — the only way a command finds its database.

    There is no default: a missing value raises, and every runtime entry point
    therefore stops with exit code 2 instead of pretending to work against an
    invisible in-memory database. ``required=False`` exists only for tests that
    build their own engine and never reaches a command.
    """
    raw = _text_from_env("DATABASE_URL")
    if raw:
        return raw
    if required:
        raise ConfigError("DATABASE_URL is not set; refusing to run against an implicit database")
    return "sqlite+pysqlite:///:memory:"


def cutoff_minutes() -> int:
    """``WAITLIST_PROMOTE_CUTOFF_MINUTES`` — how long before the start promotion stops."""
    return _int_from_env("WAITLIST_PROMOTE_CUTOFF_MINUTES", DEFAULT_CUTOFF_MINUTES, minimum=0, maximum=10_080)


def scan_interval_seconds() -> int:
    """``WAITLIST_SCAN_INTERVAL_SECONDS`` — the fallback sweep, 5 minutes by default."""
    return _int_from_env("WAITLIST_SCAN_INTERVAL_SECONDS", DEFAULT_SCAN_INTERVAL_SECONDS, minimum=30, maximum=86_400)


def max_attempts() -> int:
    """``WAITLIST_MAX_ATTEMPTS`` — deliveries before a message goes to the dead-letter stream."""
    return _int_from_env("WAITLIST_MAX_ATTEMPTS", DEFAULT_MAX_ATTEMPTS, minimum=1, maximum=100)


def visibility_timeout_seconds() -> int:
    """``WAITLIST_VISIBILITY_TIMEOUT_SECONDS`` — idle time before a pending message is claimed again."""
    return _int_from_env(
        "WAITLIST_VISIBILITY_TIMEOUT_SECONDS", DEFAULT_VISIBILITY_TIMEOUT_SECONDS, minimum=5, maximum=86_400
    )


def lock_timeout_seconds() -> int:
    """``WAITLIST_LOCK_TIMEOUT_SECONDS`` — how long a worker waits for the event row lock."""
    return _int_from_env(
        "WAITLIST_LOCK_TIMEOUT_SECONDS", DEFAULT_LOCK_TIMEOUT_SECONDS, minimum=1, maximum=300
    )


def db_retry_attempts() -> int:
    """``WAITLIST_DB_RETRY_ATTEMPTS`` — tries for one message when the database asks to retry."""
    return _int_from_env(
        "WAITLIST_DB_RETRY_ATTEMPTS", DEFAULT_DB_RETRY_ATTEMPTS, minimum=1, maximum=10
    )


def isolation_level() -> str:
    """``DATABASE_ISOLATION_LEVEL`` — the PostgreSQL transaction level, explicit by default.

    ``READ COMMITTED`` plus ``SELECT … FOR UPDATE`` is enough for this workload (see
    README "并发控制与隔离级别"). A buyer that insists on a stricter level can set it, and
    serialization failures are retried like deadlocks.
    """
    raw = (_text_from_env("DATABASE_ISOLATION_LEVEL", DEFAULT_ISOLATION_LEVEL) or DEFAULT_ISOLATION_LEVEL).upper()
    if raw not in ISOLATION_LEVELS:
        raise ConfigError(f"DATABASE_ISOLATION_LEVEL must be one of {ISOLATION_LEVELS}, got {raw!r}")
    return raw


def redis_url(*, required: bool = False) -> str | None:
    raw = _text_from_env("REDIS_URL")
    if raw:
        return raw
    if required:
        raise ConfigError("REDIS_URL is not set; the consumer needs a Redis stream")
    return None


def waitlist_org_id(*, required: bool = False) -> str | None:
    """``WAITLIST_ORG_ID`` — the stream is per organisation, so the consumer needs one."""
    raw = _text_from_env("WAITLIST_ORG_ID")
    if not raw:
        if required:
            raise ConfigError("WAITLIST_ORG_ID is not set; one stream serves one organisation")
        return None
    try:
        uuid.UUID(raw)
    except ValueError as exc:
        raise ConfigError(f"WAITLIST_ORG_ID must be a uuid, got {raw!r}") from exc
    return raw


def consumer_name() -> str:
    """``WAITLIST_CONSUMER_NAME`` — unique per worker process inside the consumer group."""
    return _text_from_env("WAITLIST_CONSUMER_NAME", "worker-1") or "worker-1"
