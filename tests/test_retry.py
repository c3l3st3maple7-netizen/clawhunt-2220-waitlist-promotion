"""Transient database errors: recognise, retry a bounded number of times, never hide."""

from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, OperationalError

from app.waitlist import worker as worker_module
from app.waitlist.cli import sweep_once
from app.waitlist.models import Ticket
from app.waitlist.retry import backoff_seconds, is_transient, sqlstate_of
from app.waitlist.worker import HandlerResult, handle_with_retry

from .conftest import add_signups


class FakeDriverError(Exception):
    """What a driver error looks like to SQLAlchemy: the original sits on ``.orig``."""

    def __init__(self, sqlstate: str | None = None) -> None:
        super().__init__("driver error")
        if sqlstate is not None:
            self.sqlstate = sqlstate


def db_error(sqlstate: str | None = None) -> OperationalError:
    return OperationalError("SELECT 1", {}, FakeDriverError(sqlstate))


def test_the_three_retryable_sqlstates_are_recognised():
    for code in ("40P01", "40001", "55P03"):
        assert sqlstate_of(db_error(code)) == code
        assert is_transient(db_error(code)) is True


def test_other_errors_are_not_transient():
    assert is_transient(db_error("23505")) is False
    assert is_transient(db_error(None)) is False
    assert is_transient(ValueError("not a database error")) is False
    assert is_transient(IntegrityError("stmt", {}, Exception("unique"))) is False


def test_the_sqlstate_survives_a_real_psycopg_error():
    psycopg = pytest.importorskip("psycopg")
    exc = OperationalError("SELECT 1", {}, psycopg.errors.DeadlockDetected("deadlock detected"))
    assert sqlstate_of(exc) == "40P01"
    assert is_transient(exc) is True


def test_backoff_grows_and_is_capped():
    assert backoff_seconds(1) <= 0.05
    assert 0.05 <= backoff_seconds(2) <= 0.1
    assert backoff_seconds(20) <= 2.0


def _cancelled(event, message_id="m-retry"):
    from app.waitlist.queue import Message

    return Message(
        message_id=message_id,
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "released_seat": True},
    )


def test_a_deadlock_is_retried_on_a_fresh_session_and_then_succeeds(session_factory, event, now, monkeypatch):
    session = session_factory()
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()
    session.close()

    real = worker_module.handle_message
    calls = {"n": 0}

    def flaky(session, message, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise db_error("40P01")
        return real(session, message, **kwargs)

    monkeypatch.setattr(worker_module, "handle_message", flaky)
    result = handle_with_retry(session_factory, _cancelled(event), now=now, attempts=3)

    assert result.promotion.promoted == 1
    assert calls["n"] == 2
    check = session_factory()
    assert len(list(check.scalars(select(Ticket)))) == 1
    check.close()


def test_the_retries_are_bounded_and_the_error_is_raised(session_factory, event, now, monkeypatch):
    calls = {"n": 0}

    def always_deadlock(session, message, **kwargs):
        calls["n"] += 1
        raise db_error("55P03")

    monkeypatch.setattr(worker_module, "handle_message", always_deadlock)
    with pytest.raises(OperationalError):
        handle_with_retry(session_factory, _cancelled(event), now=now, attempts=2)
    assert calls["n"] == 2


def test_a_non_transient_error_is_not_retried(session_factory, event, now, monkeypatch):
    calls = {"n": 0}

    def broken(session, message, **kwargs):
        calls["n"] += 1
        raise ValueError("bug in the handler")

    monkeypatch.setattr(worker_module, "handle_message", broken)
    with pytest.raises(ValueError):
        handle_with_retry(session_factory, _cancelled(event), now=now, attempts=5)
    assert calls["n"] == 1


def test_run_once_nacks_once_when_the_retries_are_used_up(session_factory, event, now, monkeypatch):
    from app.waitlist.queue import InMemoryQueue

    queue = InMemoryQueue(messages=[_cancelled(event)])

    def always_deadlock(session, message, **kwargs):
        raise db_error("40P01")

    monkeypatch.setattr(worker_module, "handle_message", always_deadlock)
    with pytest.raises(OperationalError):
        worker_module.run_once(queue, session_factory, now=now)
    assert queue.nacked == ["m-retry"]
    assert queue.acked == []


def test_a_deadlocked_message_is_acked_after_the_retry_succeeds(session_factory, event, now, monkeypatch):
    from app.waitlist.queue import InMemoryQueue

    session = session_factory()
    seated, _ = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()
    session.close()
    queue = InMemoryQueue(messages=[_cancelled(event)])

    real = worker_module.handle_message
    calls = {"n": 0}

    def flaky(session, message, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise db_error("40001")
        return real(session, message, **kwargs)

    monkeypatch.setattr(worker_module, "handle_message", flaky)
    results = worker_module.run_once(queue, session_factory, now=now)

    assert len(results) == 1 and results[0].promotion.promoted == 1
    assert queue.acked == ["m-retry"] and queue.nacked == []


def test_the_sweep_retries_a_deadlock(session_factory, event, now, monkeypatch):
    import app.waitlist.scheduler as scheduler_module

    calls = {"n": 0}
    real = scheduler_module.scan_and_promote

    def flaky(session, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise db_error("40P01")
        return real(session, **kwargs)

    # sweep_once imports the name at call time, so patching the scheduler module is what it sees.
    monkeypatch.setattr(scheduler_module, "scan_and_promote", flaky)
    payload = sweep_once(session_factory, now=now)

    assert calls["n"] == 2
    assert payload["results"] == []


def test_the_isolation_level_can_be_chosen_but_not_invented(monkeypatch):
    from app.waitlist.config import ConfigError, isolation_level

    monkeypatch.delenv("DATABASE_ISOLATION_LEVEL", raising=False)
    assert isolation_level() == "READ COMMITTED"
    monkeypatch.setenv("DATABASE_ISOLATION_LEVEL", "serializable")
    assert isolation_level() == "SERIALIZABLE"
    monkeypatch.setenv("DATABASE_ISOLATION_LEVEL", "eventual")
    with pytest.raises(ConfigError):
        isolation_level()


def test_the_handler_result_dataclass_is_the_documented_shape():
    result = HandlerResult("m", "signup.cancelled", None, True, False, None, None)
    assert result.as_dict() == {
        "message_id": "m",
        "event_type": "signup.cancelled",
        "event_id": None,
        "handled": True,
        "duplicate": False,
        "reason": None,
        "promotion": None,
    }
