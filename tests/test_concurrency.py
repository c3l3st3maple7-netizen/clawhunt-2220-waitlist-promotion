"""AC4: two workers on the same event never confirm more than the capacity.

Each worker opens its own connection (a file-backed SQLite database in a temporary
directory), so the transactions really are concurrent. On PostgreSQL the same code
takes a row lock with ``SELECT ... FOR UPDATE``; on SQLite, which has no row locks,
``locked_event`` takes a process lock keyed by the event id. Both make the read of
the confirmed count and the promotion one uninterrupted critical section.
"""

from __future__ import annotations

import threading
import time
import uuid

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import sessionmaker

from app.waitlist.locking import _lock_for, locked_event, locked_event_select
from app.waitlist.models import Base, Event, Signup, Ticket
from app.waitlist.promotion import confirmed_count, promote_for_event

from .conftest import PG_URL, START, add_signups


@pytest.fixture()
def file_factory(tmp_path):
    url = f"sqlite+pysqlite:///{tmp_path / 'concurrency.db'}"
    engine = create_engine(url, future=True, connect_args={"check_same_thread": False, "timeout": 30})
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    yield factory
    engine.dispose()


def _run_concurrently(factory, event_id, now, workers: int = 2):
    barrier = threading.Barrier(workers)
    errors: list[BaseException] = []
    results: list = []

    def work() -> None:
        session = factory()
        try:
            barrier.wait(timeout=10)
            results.append(promote_for_event(session, event_id, now=now, source="worker"))
            session.commit()
        except BaseException as exc:
            errors.append(exc)
            session.rollback()
        finally:
            session.close()

    threads = [threading.Thread(target=work) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == []
    return results


def test_two_workers_never_exceed_the_capacity(file_factory, now):
    setup = file_factory()
    event = Event(org_id=uuid.uuid4(), title="并发活动", capacity=10, starts_at=START)
    setup.add(event)
    setup.commit()
    seated, queued = add_signups(setup, event, confirmed=10, waitlisted=20)
    for row in seated[:4]:
        row.status = "cancelled"
        row.cancelled_at = now
    setup.commit()
    event_id = event.id
    setup.close()

    results = _run_concurrently(file_factory, event_id, now, workers=4)

    check = file_factory()
    assert confirmed_count(check, event_id) == 10                       # never above capacity
    assert sum(result.promoted for result in results) == 4              # exactly the freed seats
    confirmed = list(
        check.scalars(select(Signup).where(Signup.event_id == event_id, Signup.status == "confirmed"))
    )
    assert len(confirmed) == 10
    assert len(list(check.scalars(select(Ticket).where(Ticket.event_id == event_id)))) == 4
    per_signup = [ticket.signup_id for ticket in check.scalars(select(Ticket)) if ticket.event_id == event_id]
    assert len(per_signup) == len(set(per_signup))                      # no signup got two tickets
    check.close()


def test_two_workers_with_one_free_seat_promote_one(file_factory, now):
    setup = file_factory()
    event = Event(org_id=uuid.uuid4(), title="仅剩一个名额", capacity=10, starts_at=START)
    setup.add(event)
    setup.commit()
    seated, queued = add_signups(setup, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    setup.commit()
    event_id = event.id
    setup.close()

    results = _run_concurrently(file_factory, event_id, now, workers=2)

    assert sum(result.promoted for result in results) == 1
    check = file_factory()
    assert confirmed_count(check, event_id) == 10
    assert len(list(check.scalars(select(Ticket)))) == 1
    check.close()


def test_the_lock_lets_one_worker_into_the_critical_section(event):
    """The lock itself: two threads cannot be inside ``locked_event`` at once."""
    inside = 0
    peak = 0
    guard = threading.Lock()
    errors: list[BaseException] = []

    def work(session_factory):
        nonlocal inside, peak
        session = session_factory()
        try:
            with locked_event(session, event.id):
                with guard:
                    inside += 1
                    peak = max(peak, inside)
                time.sleep(0.05)
                with guard:
                    inside -= 1
        except BaseException as exc:
            errors.append(exc)
        finally:
            session.close()

    from sqlalchemy import create_engine as _create
    from sqlalchemy.pool import StaticPool

    engine = _create(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    seed = factory()
    seed.add(Event(id=event.id, org_id=event.org_id, title="lock", capacity=1, starts_at=START))
    seed.commit()
    seed.close()

    threads = [threading.Thread(target=work, args=(factory,)) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert errors == []
    assert peak == 1
    engine.dispose()


def test_postgres_uses_a_row_lock():
    """The statement the PostgreSQL path runs is a locking read."""
    compiled = str(locked_event_select(uuid.uuid4()).compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE" in compiled.upper()


def test_the_sqlite_path_does_not_touch_another_event_lock():
    assert _lock_for("event-a") is _lock_for("event-a")
    assert _lock_for("event-a") is not _lock_for("event-b")


@pytest.mark.skipif(bool(PG_URL), reason="asserts the SQLite dialect branch; PostgreSQL runs FOR UPDATE on purpose")
def test_the_sqlite_path_never_runs_a_for_update_statement(session, event):
    """Offline runs must not depend on PostgreSQL syntax: locking is the process lock."""
    from sqlalchemy import event as sa_event

    statements: list[str] = []
    bind = session.get_bind()

    def capture(conn, cursor, statement, parameters, context, executemany):  # pragma: no cover - listener
        statements.append(statement)

    sa_event.listen(bind, "before_cursor_execute", capture)
    try:
        with locked_event(session, event.id) as locked:
            assert locked.id == event.id
    finally:
        sa_event.remove(bind, "before_cursor_execute", capture)

    assert statements, "the locking read must still happen on SQLite"
    assert all("FOR UPDATE" not in statement.upper() for statement in statements)
