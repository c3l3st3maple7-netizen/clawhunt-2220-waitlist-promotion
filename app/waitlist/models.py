"""Models for the waitlist promotion worker.

Business tables carry the platform conventions: ``id`` UUID, ``org_id`` (NOT NULL),
``site_id``, ``created_at``, ``created_by``, ``updated_at``, ``deleted_at``; money
would be integer cents (this ticket moves none). ``waitlist_seq`` is the queue
position inside one event and is unique per event.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    JSON,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from .types import UTC

JSON_TYPE = JSON().with_variant(postgresql.JSONB(astext_type=Text()), "postgresql")

#: Native UUID on PostgreSQL, CHAR(32) with automatic conversion on SQLite.
UUID_TYPE = Uuid(as_uuid=True)

SIGNUP_STATUSES = ("confirmed", "waitlisted", "cancelled")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(UTC, nullable=False, default=utcnow)
    created_by: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    updated_at: Mapped[datetime] = mapped_column(UTC, nullable=False, default=utcnow, onupdate=utcnow)
    deleted_at: Mapped[datetime | None] = mapped_column(UTC)


class Event(Base, TimestampMixin):
    """A member event with a fixed capacity and a start time."""

    __tablename__ = "mini_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, nullable=False)
    site_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    capacity: Mapped[int] = mapped_column(Integer, nullable=False)
    starts_at: Mapped[datetime] = mapped_column(UTC, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="open")

    __table_args__ = (
        CheckConstraint("capacity >= 0", name="ck_mini_events_capacity"),
        CheckConstraint("status in ('open', 'closed', 'cancelled')", name="ck_mini_events_status"),
        Index("ix_mini_events_org_starts", "org_id", "starts_at"),
    )


class Signup(Base, TimestampMixin):
    """One registration. ``waitlist_seq`` orders the waiting list of its event."""

    __tablename__ = "mini_signups"

    id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, nullable=False)
    site_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID_TYPE, ForeignKey("mini_events.id", ondelete="CASCADE"), nullable=False
    )
    member_id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="confirmed")
    waitlist_seq: Mapped[int | None] = mapped_column(Integer)
    promoted_at: Mapped[datetime | None] = mapped_column(UTC)
    cancelled_at: Mapped[datetime | None] = mapped_column(UTC)
    expired_notified_at: Mapped[datetime | None] = mapped_column(UTC)

    __table_args__ = (
        CheckConstraint("status in ('confirmed', 'waitlisted', 'cancelled')", name="ck_mini_signups_status"),
        UniqueConstraint("event_id", "waitlist_seq", name="uq_mini_signups_event_waitlist_seq"),
        Index("ix_mini_signups_event_status", "event_id", "status"),
        # The cutoff sweep looks for waiting rows that have not been told yet.
        Index("ix_mini_signups_event_expired", "event_id", "expired_notified_at"),
    )


class Ticket(Base, TimestampMixin):
    """The e-ticket issued in the same transaction as the promotion."""

    __tablename__ = "mini_tickets"

    id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, nullable=False)
    site_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID_TYPE, ForeignKey("mini_events.id", ondelete="CASCADE"), nullable=False
    )
    signup_id: Mapped[uuid.UUID] = mapped_column(
        UUID_TYPE, ForeignKey("mini_signups.id", ondelete="CASCADE"), nullable=False
    )
    code: Mapped[str] = mapped_column(String(32), nullable=False)
    issued_at: Mapped[datetime] = mapped_column(UTC, nullable=False, default=utcnow)

    __table_args__ = (
        UniqueConstraint("signup_id", name="uq_mini_tickets_signup"),
        UniqueConstraint("code", name="uq_mini_tickets_code"),
        Index("ix_mini_tickets_event", "event_id"),
    )


class ProcessedMessage(Base, TimestampMixin):
    """Message-level idempotency: one row per delivered message that was handled."""

    __tablename__ = "queue_processed_messages"

    id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    site_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    consumer: Mapped[str] = mapped_column(String(64), nullable=False)
    message_id: Mapped[str] = mapped_column(String(120), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)

    __table_args__ = (UniqueConstraint("consumer", "message_id", name="uq_queue_processed_messages_consumer_message"),)


class OutboxEvent(Base, TimestampMixin):
    """Events this worker emits (``signup.promoted``, ``waitlist.expired``).

    They are written in the promoting transaction, so a rolled back promotion
    cannot leave a notification behind. A dispatcher publishes them later.
    """

    __tablename__ = "outbox_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(UUID_TYPE, nullable=False)
    site_id: Mapped[uuid.UUID | None] = mapped_column(UUID_TYPE)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON_TYPE, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(UTC)

    __table_args__ = (Index("ix_outbox_events_unpublished", "published_at", "created_at"),)
