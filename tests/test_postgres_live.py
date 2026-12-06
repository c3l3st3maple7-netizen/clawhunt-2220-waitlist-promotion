"""Live PostgreSQL 16 checks for the promotion lock (skipped unless PG_TEST_URL is set).

The SQLite suite emulates the row lock with a process lock. These tests run the real thing:
two connections, two transactions, ``SELECT ... FOR UPDATE`` on the same event row. They also
pin the invariant that a second worker which starts while the first is uncommitted cannot
promote the same signup twice.

    PG_TEST_URL=postgresql+psycopg://postgres:<password>@127.0.0.1:5432/poc2220 \\
        python3 -m pytest -q tests/test_postgres_live.py
"""

from __future__ import annotations

import threading
import time
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from app.db import make_engine
from app.waitlist.locking import locked_event, locked_event_select
from app.waitlist.models import Signup, Ticket
from app.waitlist.promotion import promote_for_event
from app.waitlist.retry import sqlstate_of

from .conftest import PG_URL, add_signups, make_event

pytestmark = pytest.mark.skipif(not PG_URL, reason="PG_TEST_URL is not set")


@pytest.fixture()
def pg_factory(engine):
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


def _seed(factory, *, capacity: int, confirmed: int, waitlisted: int, cancelled: int, now):
    session = factory()
    event = make_event(session, capacity=capacity)
    seated, queued = add_signups(session, event, confirmed=confirmed, waitlisted=waitlisted)
    for row in seated[:cancelled]:
        row.status = "cancelled"
        row.cancelled_at = now
    session.commit()
    event_id = event.id
    session.close()
    return event_id


def _promote_concurrently(factory, event_id, now, workers: int = 4):
    barrier = threading.Barrier(workers)
    errors: list[BaseException] = []
    results: list = []

    def work() -> None:
        session = factory()
        try:
            barrier.wait(timeout=10)
            results.append(promote_for_event(session, event_id, now=now, source="pg-worker"))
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
        thread.join(timeout=60)
    return errors, results


def test_row_lock_serialises_promotion(pg_factory, now):
    event_id = _seed(pg_factory, capacity=10, confirmed=10, waitlisted=20, cancelled=4, now=now)
    errors, results = _promote_concurrently(pg_factory, event_id, now)

    assert errors == []
    assert sum(r.promoted for r in results) == 4  # exactly the released seats, once
    check = pg_factory()
    try:
        confirmed = check.scalar(
            select(func.count()).select_from(Signup).where(
                Signup.event_id == event_id, Signup.status == "confirmed", Signup.deleted_at.is_(None)
            )
        )
        tickets = check.scalar(select(func.count()).select_from(Ticket).where(Ticket.event_id == event_id))
    finally:
        check.close()
    assert confirmed == 10
    assert tickets == 4


def test_second_worker_waits_and_then_sees_the_committed_promotion(pg_factory, now):
    event_id = _seed(pg_factory, capacity=5, confirmed=5, waitlisted=3, cancelled=1, now=now)
    first = pg_factory()
    second = pg_factory()
    try:
        # The first worker promotes its seat and holds the row lock without committing.
        assert first.scalars(locked_event_select(event_id)).first() is not None
        assert promote_for_event(first, event_id, now=now, source="first-worker").promoted == 1

        seen: list[int] = []

        def second_worker() -> None:
            seen.append(promote_for_event(second, event_id, now=now, source="late-worker").promoted)
            second.commit()

        thread = threading.Thread(target=second_worker)
        thread.start()
        thread.join(timeout=5)
        assert thread.is_alive(), "the second worker must block on the row lock, not proceed"

        first.commit()
        thread.join(timeout=30)
        assert not thread.is_alive()
        assert seen == [0]  # by the time it ran, the seat was gone
    finally:
        first.rollback()
        first.close()
        second.close()


def test_two_promotions_in_one_transaction_are_idempotent(pg_factory, now):
    event_id = _seed(pg_factory, capacity=3, confirmed=3, waitlisted=2, cancelled=1, now=now)
    session = pg_factory()
    try:
        first = promote_for_event(session, event_id, now=now)
        second = promote_for_event(session, event_id, now=now, cutoff_minutes=10_000)
        session.commit()
        assert first.promoted == 1
        assert second.promoted == 0
        assert second.reason == "past_cutoff" or second.reason == "no_free_seat"
    finally:
        session.close()


def test_a_locked_event_that_disappears_is_not_found(pg_factory):
    session = pg_factory()
    try:
        from app.waitlist.locking import EventNotFound, locked_event

        with pytest.raises(EventNotFound), locked_event(session, uuid.uuid4()):
            pass
    finally:
        session.close()


def test_promotion_respects_the_cutoff_with_a_real_row_lock(pg_factory, now):
    event_id = _seed(pg_factory, capacity=2, confirmed=2, waitlisted=1, cancelled=1, now=now)
    session = pg_factory()
    try:
        late = now + timedelta(days=30)
        result = promote_for_event(session, event_id, now=late)
        session.commit()
        assert result.promoted == 0
        assert result.reason == "past_cutoff"
    finally:
        session.close()


def test_make_engine_sets_the_isolation_level_on_the_server(monkeypatch):
    """The level is explicit (not a server default) and reaches PostgreSQL as configured."""
    monkeypatch.setenv("DATABASE_ISOLATION_LEVEL", "REPEATABLE READ")
    engine = make_engine(PG_URL)
    try:
        with engine.connect() as connection:
            assert connection.exec_driver_sql("SHOW transaction_isolation").scalar() == "repeatable read"
    finally:
        engine.dispose()


def test_a_held_event_lock_times_out_with_55p03_instead_of_hanging(pg_factory, now, monkeypatch):
    """Without a lock timeout a stuck event row would hang the consumer for ever."""
    monkeypatch.setenv("WAITLIST_LOCK_TIMEOUT_SECONDS", "1")
    event_id = _seed(pg_factory, capacity=3, confirmed=3, waitlisted=2, cancelled=1, now=now)
    holder = pg_factory()
    waiter = pg_factory()
    try:
        with locked_event(holder, event_id):
            started = time.monotonic()
            with pytest.raises(OperationalError) as excinfo:
                promote_for_event(waiter, event_id, now=now)
            elapsed = time.monotonic() - started
        assert sqlstate_of(excinfo.value) == "55P03"
        assert elapsed >= 0.9
    finally:
        holder.rollback()
        holder.close()
        waiter.close()
