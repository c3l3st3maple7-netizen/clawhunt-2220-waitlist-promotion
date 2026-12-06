"""Fixtures: an in-memory database, one open event, and a signup builder."""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy import event as sa_event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.waitlist.models import Base, Event, Signup

START = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)

# When a server URL is given, the same suite runs against PostgreSQL 16 — the database the
# order names — so the ``SELECT ... FOR UPDATE`` path is exercised instead of its SQLite
# stand-in. ``scripts/verify_postgres.sh`` sets it and wraps the run in a throwaway cluster.
PG_URL = os.environ.get("PG_TEST_URL", "").strip()


@pytest.fixture()
def engine():
    if PG_URL:
        pg = create_engine(PG_URL, future=True)
        Base.metadata.drop_all(pg)
        Base.metadata.create_all(pg)
        yield pg
        pg.dispose()
        return
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False, "timeout": 30},
        poolclass=StaticPool,
    )

    @sa_event.listens_for(engine, "connect")
    def _fk_on(dbapi_connection, _record):  # pragma: no cover - driver level
        dbapi_connection.execute("PRAGMA foreign_keys=ON")

    Base.metadata.create_all(engine)
    yield engine
    engine.dispose()


@pytest.fixture(autouse=True)
def clean_tables(engine):
    """PostgreSQL tables are shared between tests; empty them before each one."""
    if not PG_URL:
        yield
        return
    names = ", ".join(table.name for table in reversed(Base.metadata.sorted_tables))
    with engine.begin() as connection:
        connection.execute(text(f"TRUNCATE {names} RESTART IDENTITY CASCADE"))
    yield


@pytest.fixture()
def session_factory(engine):
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


@pytest.fixture()
def session(session_factory) -> Session:
    with session_factory() as db:
        yield db
        db.rollback()


@pytest.fixture()
def org_id() -> uuid.UUID:
    return uuid.UUID("11111111-1111-4111-8111-111111111111")


@pytest.fixture()
def site_id() -> uuid.UUID:
    return uuid.UUID("22222222-2222-4222-8222-222222222222")


def make_event(session: Session, *, capacity: int = 10, starts_at: datetime = START, org_id=None, site_id=None, status="open") -> Event:
    row = Event(
        org_id=org_id or uuid.UUID("11111111-1111-4111-8111-111111111111"),
        site_id=site_id,
        title="会员对接会",
        capacity=capacity,
        starts_at=starts_at,
        status=status,
    )
    session.add(row)
    session.commit()
    return row


def add_signups(session: Session, event: Event, *, confirmed: int = 0, waitlisted: int = 0, start_seq: int = 1):
    """Create ``confirmed`` seated signups and ``waitlisted`` queued ones."""
    seated = [
        Signup(org_id=event.org_id, site_id=event.site_id, event_id=event.id, member_id=uuid.uuid4(), status="confirmed")
        for _ in range(confirmed)
    ]
    queued = [
        Signup(
            org_id=event.org_id,
            site_id=event.site_id,
            event_id=event.id,
            member_id=uuid.uuid4(),
            status="waitlisted",
            waitlist_seq=start_seq + index,
        )
        for index in range(waitlisted)
    ]
    session.add_all(seated + queued)
    session.commit()
    return seated, queued


@pytest.fixture()
def event(session, org_id, site_id) -> Event:
    return make_event(session, capacity=10, org_id=org_id, site_id=site_id)


@pytest.fixture()
def now() -> datetime:
    """A frozen clock well before the cutoff (event starts in 10 days)."""
    return START - timedelta(days=10)
