"""Row-level locking that serialises two workers on the same event.

PostgreSQL (deployment)
    ``SELECT ... FOR UPDATE`` on the event row. The second worker blocks until the
    first transaction ends, then re-reads the confirmed count, so the capacity
    arithmetic always starts from committed data.

    The engine runs at an explicit isolation level (``DATABASE_ISOLATION_LEVEL``,
    default ``READ COMMITTED``). That is sufficient here and does not need
    SERIALIZABLE: the only rows the arithmetic depends on are the event row (held
    by the lock) and the event's signups, and every writer of those signups takes
    the same event lock first. After the lock is granted, READ COMMITTED gives the
    statement a fresh snapshot, so the count includes the transaction that just
    committed. If a deployment chooses SERIALIZABLE anyway, the resulting ``40001``
    is treated as retryable by ``worker.run_once``.

    ``WAITLIST_LOCK_TIMEOUT_SECONDS`` bounds the wait: without it a stuck lock would
    hang the consumer for ever. A timeout surfaces as SQLSTATE ``55P03`` and is
    retried like a deadlock instead of being swallowed.

SQLite (the test suite)
    SQLite has no row locks. The same function takes a process-wide re-entrant lock
    keyed by the event id, which serialises the workers of one process exactly as
    the row lock serialises the workers of one cluster. Two *processes* sharing a
    SQLite file are serialised by SQLite's own write lock instead.

    The lock must outlive the ``with`` block: ``SELECT ... FOR UPDATE`` is held
    until the transaction ends, so the SQLite lock is released when the session's
    transaction ends (commit, rollback, or close), not when the context manager
    exits. Releasing it earlier lets a second worker read a confirmed count that
    does not include the first worker's uncommitted promotions, and both would
    promote the same signup.
"""

from __future__ import annotations

import threading
import uuid
import weakref
from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import event as sa_event
from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import lock_timeout_seconds
from .models import Event

_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()
# One session's acquisitions: id(session) -> {event key: depth}.
_HELD: dict[int, dict[str, int]] = {}
_LISTENING: weakref.WeakSet[Session] = weakref.WeakSet()


class EventNotFound(LookupError):
    """The event does not exist (or is soft-deleted)."""


def _lock_for(event_key: str) -> threading.RLock:
    with _LOCKS_GUARD:
        lock = _LOCKS.get(event_key)
        if lock is None:
            lock = threading.RLock()
            _LOCKS[event_key] = lock
        return lock


def _drain(session: Session) -> None:
    """Release every lock this session still holds, once its transaction is over."""
    held = _HELD.pop(id(session), {})
    for key, depth in held.items():
        lock = _lock_for(key)
        for _ in range(depth):
            lock.release()


def _on_transaction_end(session: Session, *_args: object) -> None:
    if session.in_transaction():
        return  # an inner transaction ended; the outer one still holds the locks
    _LISTENING.discard(session)
    _drain(session)


def locked_event_select(event_id: uuid.UUID):
    """The PostgreSQL statement: the same row, locked until the transaction ends."""
    return (
        select(Event)
        .where(Event.id == event_id, Event.deleted_at.is_(None))
        .with_for_update()
    )


@contextmanager
def locked_event(session: Session, event_id: uuid.UUID) -> Iterator[Event]:
    """Yield the event row while holding the lock that protects its arithmetic."""
    dialect = session.get_bind().dialect.name
    if dialect == "postgresql":
        # SET LOCAL applies to this transaction only; the value is an int from config,
        # so it cannot inject SQL.
        session.connection().exec_driver_sql(f"SET LOCAL lock_timeout = {int(lock_timeout_seconds()) * 1000}")
        event = session.scalars(locked_event_select(event_id)).first()
        if event is None:
            raise EventNotFound(str(event_id))
        yield event
        return

    key = str(event_id)
    held = _HELD.setdefault(id(session), {})
    depth = held.get(key, 0)
    if depth == 0:
        lock = _lock_for(key)
        if not lock.acquire(timeout=30):
            _HELD.pop(id(session), None)
            raise TimeoutError(f"could not lock event {event_id} within 30s")
        if session not in _LISTENING:  # release at the transaction boundary, once per session
            sa_event.listen(session, "after_transaction_end", _on_transaction_end)
            _LISTENING.add(session)
    held[key] = depth + 1
    try:
        event = session.scalars(select(Event).where(Event.id == event_id, Event.deleted_at.is_(None))).first()
        if event is None:
            raise EventNotFound(str(event_id))
        yield event
    finally:
        held = _HELD.get(id(session), {})
        if held.get(key):
            if held[key] > 1:
                held[key] -= 1
            elif not session.in_transaction():
                # no transaction left to protect: release now, not at a boundary
                del held[key]
                _lock_for(key).release()
                if not held:
                    _HELD.pop(id(session), None)
            # depth 1 with a live transaction keeps the acquisition until the boundary
