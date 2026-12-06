"""Schema conventions and the migration that ships with them."""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from sqlalchemy import Uuid, inspect, select
from sqlalchemy.exc import IntegrityError

from app.waitlist.models import Base, Signup

from .conftest import add_signups, make_event

ROOT = Path(__file__).resolve().parents[1]


def test_every_business_table_has_the_unified_columns():
    required = {"id", "org_id", "site_id", "created_at", "created_by", "updated_at", "deleted_at"}
    for table in Base.metadata.sorted_tables:
        assert required <= {column.name for column in table.columns}, table.name


def test_primary_keys_are_uuid_and_org_is_not_nullable():
    for table in Base.metadata.sorted_tables:
        assert table.c.id.primary_key is True
        assert isinstance(table.c.id.type, Uuid), table.name
        if table.name in {"mini_events", "mini_signups", "mini_tickets", "outbox_events"}:
            assert table.c.org_id.nullable is False


def test_a_ticket_references_the_event_and_the_signup_it_was_issued_for():
    tables = {fk.column.table.name for fk in Base.metadata.tables["mini_tickets"].foreign_keys}
    assert tables == {"mini_events", "mini_signups"}


def test_signup_status_is_constrained(session, event):
    seated, _ = add_signups(session, event, confirmed=1)
    seated[0].status = "maybe"
    with pytest.raises(IntegrityError):
        session.flush()
    session.rollback()


def test_waitlist_sequence_is_unique_inside_one_event(session, event):
    add_signups(session, event, waitlisted=1, start_seq=1)
    session.add(Signup(org_id=event.org_id, event_id=event.id, member_id=uuid.uuid4(), status="waitlisted", waitlist_seq=1))
    with pytest.raises(IntegrityError):
        session.flush()
    session.rollback()


def test_two_signups_may_share_a_sequence_across_events(session):
    a = make_event(session, capacity=3)
    b = make_event(session, capacity=3)
    session.add_all(
        [
            Signup(org_id=a.org_id, event_id=a.id, member_id=uuid.uuid4(), status="waitlisted", waitlist_seq=1),
            Signup(org_id=b.org_id, event_id=b.id, member_id=uuid.uuid4(), status="waitlisted", waitlist_seq=1),
        ]
    )
    session.flush()          # no error: the queue is per event


def test_capacity_cannot_be_negative(session):
    with pytest.raises(IntegrityError):
        make_event(session, capacity=-1)


def test_deleting_an_event_removes_its_signups(session, event):
    add_signups(session, event, confirmed=2, waitlisted=1)
    session.delete(event)
    session.flush()
    assert list(session.scalars(select(Signup).where(Signup.event_id == event.id))) == []


def test_hot_path_indexes_exist(engine):
    inspector = inspect(engine)
    assert "ix_mini_signups_event_status" in {index["name"] for index in inspector.get_indexes("mini_signups")}
    assert "ix_mini_events_org_starts" in {index["name"] for index in inspector.get_indexes("mini_events")}
    assert "ix_outbox_events_unpublished" in {index["name"] for index in inspector.get_indexes("outbox_events")}
    assert "ix_mini_tickets_event" in {index["name"] for index in inspector.get_indexes("mini_tickets")}
    assert "ix_mini_signups_event_expired" in {index["name"] for index in inspector.get_indexes("mini_signups")}


def _alembic(database_url: str, *args: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "DATABASE_URL": database_url, "PYTHONPATH": str(ROOT)}
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


@pytest.fixture()
def database_url(tmp_path) -> str:
    return f"sqlite+pysqlite:///{tmp_path / 'migration.db'}"


def test_migration_upgrade_creates_every_table(database_url):
    result = _alembic(database_url, "upgrade", "head")
    assert result.returncode == 0, result.stderr
    from sqlalchemy import create_engine

    engine = create_engine(database_url)
    inspected = inspect(engine)
    tables = set(inspected.get_table_names())
    assert {"mini_events", "mini_signups", "mini_tickets", "queue_processed_messages", "outbox_events"} <= tables
    ticket_fks = {fk["referred_table"] for fk in inspected.get_foreign_keys("mini_tickets")}
    assert ticket_fks == {"mini_events", "mini_signups"}
    ticket_indexes = {index["name"] for index in inspected.get_indexes("mini_tickets")}
    assert "ix_mini_tickets_event" in ticket_indexes
    engine.dispose()


def test_migration_downgrade_removes_them_and_upgrade_repeats(database_url):
    assert _alembic(database_url, "upgrade", "head").returncode == 0
    assert _alembic(database_url, "downgrade", "base").returncode == 0
    assert _alembic(database_url, "upgrade", "head").returncode == 0
