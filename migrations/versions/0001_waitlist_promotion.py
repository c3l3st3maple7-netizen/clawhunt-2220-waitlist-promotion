"""mini_events, mini_signups, mini_tickets, queue_processed_messages, outbox_events

Revision ID: 0001_waitlist_promotion
Revises:
Create Date: 2026-12-01
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_waitlist_promotion"
down_revision = None
branch_labels = None
depends_on = None

UUID = sa.Uuid(as_uuid=True)
TS = sa.DateTime(timezone=True)
JSONB = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")

UNIFIED = [
    sa.Column("id", UUID, primary_key=True),
    sa.Column("org_id", UUID),
    sa.Column("site_id", UUID),
    sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
    sa.Column("created_by", UUID),
    sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
    sa.Column("deleted_at", TS),
]


def _unified(org_nullable: bool = False) -> list:
    columns = []
    for column in UNIFIED:
        if column.name == "org_id":
            columns.append(sa.Column("org_id", UUID, nullable=org_nullable))
        else:
            columns.append(column.copy())
    return columns


def upgrade() -> None:
    op.create_table(
        "mini_events",
        *_unified(),
        sa.Column("title", sa.String(200), nullable=False),
        sa.Column("capacity", sa.Integer(), nullable=False),
        sa.Column("starts_at", TS, nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="open"),
        sa.CheckConstraint("capacity >= 0", name="ck_mini_events_capacity"),
        sa.CheckConstraint("status in ('open', 'closed', 'cancelled')", name="ck_mini_events_status"),
    )
    op.create_index("ix_mini_events_org_starts", "mini_events", ["org_id", "starts_at"])

    op.create_table(
        "mini_signups",
        *_unified(),
        sa.Column("event_id", UUID, sa.ForeignKey("mini_events.id", ondelete="CASCADE"), nullable=False),
        sa.Column("member_id", UUID, nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="confirmed"),
        sa.Column("waitlist_seq", sa.Integer()),
        sa.Column("promoted_at", TS),
        sa.Column("cancelled_at", TS),
        sa.Column("expired_notified_at", TS),
        sa.CheckConstraint("status in ('confirmed', 'waitlisted', 'cancelled')", name="ck_mini_signups_status"),
        sa.UniqueConstraint("event_id", "waitlist_seq", name="uq_mini_signups_event_waitlist_seq"),
    )
    op.create_index("ix_mini_signups_event_status", "mini_signups", ["event_id", "status"])
    op.create_index("ix_mini_signups_event_expired", "mini_signups", ["event_id", "expired_notified_at"])

    op.create_table(
        "mini_tickets",
        *_unified(),
        sa.Column("event_id", UUID, sa.ForeignKey("mini_events.id", ondelete="CASCADE"), nullable=False),
        sa.Column("signup_id", UUID, sa.ForeignKey("mini_signups.id", ondelete="CASCADE"), nullable=False),
        sa.Column("code", sa.String(32), nullable=False),
        sa.Column("issued_at", TS, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("signup_id", name="uq_mini_tickets_signup"),
        sa.UniqueConstraint("code", name="uq_mini_tickets_code"),
    )
    op.create_index("ix_mini_tickets_event", "mini_tickets", ["event_id"])

    op.create_table(
        "queue_processed_messages",
        *_unified(org_nullable=True),
        sa.Column("consumer", sa.String(64), nullable=False),
        sa.Column("message_id", sa.String(120), nullable=False),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.UniqueConstraint("consumer", "message_id", name="uq_queue_processed_messages_consumer_message"),
    )

    op.create_table(
        "outbox_events",
        *_unified(),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("published_at", TS),
    )
    op.create_index("ix_outbox_events_unpublished", "outbox_events", ["published_at", "created_at"])


def downgrade() -> None:
    op.drop_index("ix_outbox_events_unpublished", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_table("queue_processed_messages")
    op.drop_index("ix_mini_tickets_event", table_name="mini_tickets")
    op.drop_table("mini_tickets")
    op.drop_index("ix_mini_signups_event_expired", table_name="mini_signups")
    op.drop_index("ix_mini_signups_event_status", table_name="mini_signups")
    op.drop_table("mini_signups")
    op.drop_index("ix_mini_events_org_starts", table_name="mini_events")
    op.drop_table("mini_events")
