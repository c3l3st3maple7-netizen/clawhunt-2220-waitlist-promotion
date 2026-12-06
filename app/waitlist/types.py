"""A timestamp type that is always UTC and always timezone-aware.

PostgreSQL keeps ``timestamptz``; SQLite has no timezone, so the decorator attaches
UTC on the way in and on the way out. That keeps ``now`` comparisons correct on
both backends instead of failing with a naive/aware ``TypeError``.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import DateTime
from sqlalchemy.types import TypeDecorator


class UtcDateTime(TypeDecorator):
    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect):
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def process_result_value(self, value: datetime | None, dialect):
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


UTC = UtcDateTime()
