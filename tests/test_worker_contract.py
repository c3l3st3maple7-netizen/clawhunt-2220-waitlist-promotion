"""Worker behaviour that the four acceptance tests do not spell out but a reviewer will poke at."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import select

from app.waitlist import worker as worker_module
from app.waitlist.config import ConfigError
from app.waitlist.models import Ticket
from app.waitlist.promotion import promote_for_event
from app.waitlist.queue import InMemoryQueue, Message
from app.waitlist.worker import (
    handle_message,
    main,
    run_forever,
    seat_was_not_released,
)

from .conftest import add_signups


def _cancelled(event, released=True, message_id="m-1"):
    return Message(
        message_id=message_id,
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "released_seat": released},
    )


@pytest.mark.parametrize("value", [False, 0, "false", "FALSE", "0", "no", "off", None])
def test_a_cancellation_that_did_not_release_is_recognised(value):
    assert seat_was_not_released({"released_seat": value}) is True


@pytest.mark.parametrize("value", [True, 1, "true", "TRUE", "yes", "on"])
def test_a_cancellation_that_released_is_recognised(value):
    assert seat_was_not_released({"released_seat": value}) is False


def test_a_missing_flag_is_treated_as_released():
    """Older producers omit it; the seat arithmetic is still the real guard."""
    assert seat_was_not_released({}) is False


def test_a_string_false_released_seat_promotes_nobody(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()

    result = handle_message(session, _cancelled(event, "false"), now=now)

    assert result.handled is False
    assert result.reason == "seat_not_released"
    assert all(signup.status == "waitlisted" for signup in queued)


def test_a_time_without_a_timezone_is_read_as_utc(session, event):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=1)
    seated[0].status = "cancelled"
    session.commit()

    naive = datetime(2026, 12, 1, 9, 0)          # no tzinfo on purpose
    result = promote_for_event(session, event.id, now=naive)
    session.commit()

    assert result.promoted == 1
    assert queued[0].promoted_at == naive.replace(tzinfo=timezone.utc)


def test_a_message_from_another_organisation_moves_no_seat(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()

    other_org = uuid.uuid4()
    message = Message(
        message_id="m-cross-org",
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "released_seat": True},
    )
    result = handle_message(session, message, now=now, expected_org_id=other_org)

    assert result.promotion.reason == "org_mismatch"
    assert result.promotion.promoted == 0
    assert all(signup.status == "waitlisted" for signup in queued)
    assert list(session.scalars(select(Ticket))) == []


def test_a_duplicate_does_not_roll_back_other_work_in_the_session(session, event, now):
    """The duplicate path must leave the caller's pending changes alone."""
    seated, _ = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()
    first = handle_message(session, _cancelled(event, "true", "m-dup"), now=now)
    assert first.handled is True

    seated[1].cancelled_at = now              # unrelated pending change
    duplicate = handle_message(session, _cancelled(event, "true", "m-dup"), now=now)
    session.commit()

    assert duplicate.duplicate is True
    assert session.get(type(seated[1]), seated[1].id).cancelled_at == now


def test_the_consumer_loop_stops_after_the_requested_polls(session_factory, event, now):
    session = session_factory()
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    session.commit()
    session.close()
    queue = InMemoryQueue(messages=[_cancelled(event, "true", "m-loop")])

    run_forever(queue, session_factory, poll_seconds=0, max_polls=2)

    check = session_factory()
    assert queued[0].id in {ticket.signup_id for ticket in check.scalars(select(Ticket))}
    check.close()


def test_the_queue_builder_explains_a_missing_redis(monkeypatch):
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.delenv("WAITLIST_ORG_ID", raising=False)
    with pytest.raises(ConfigError):
        worker_module.build_queue()


def test_the_queue_builder_rejects_a_non_uuid_org(monkeypatch):
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("WAITLIST_ORG_ID", "not-a-uuid")
    with pytest.raises(ConfigError):
        worker_module.build_queue()


def test_the_consumer_exits_with_a_clear_message_when_unconfigured(monkeypatch, capsys):
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.delenv("WAITLIST_ORG_ID", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)

    assert worker_module.main(["--once"]) == 2
    assert "DATABASE_URL" in capsys.readouterr().err

    monkeypatch.setenv("DATABASE_URL", "sqlite+pysqlite:////tmp/unused-config-check.db")
    assert worker_module.main(["--once"]) == 2
    assert "REDIS_URL" in capsys.readouterr().err


def test_the_module_entry_point_is_the_consumer_the_readme_documents():
    import subprocess
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-m", "app.waitlist.worker", "--help"],
        cwd=root,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "--once" in result.stdout


def test_main_is_reachable_from_the_module_namespace():
    assert callable(main)


def test_there_is_no_implicit_database_or_organisation(monkeypatch):
    """Every runtime value must be given; nothing falls back to a default tenant or file."""
    from app.waitlist import config

    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("WAITLIST_ORG_ID", raising=False)
    with pytest.raises(ConfigError):
        config.database_url()
    with pytest.raises(ConfigError):
        config.waitlist_org_id(required=True)
    assert config.waitlist_org_id() is None          # no invented organisation id


def test_the_organisation_id_must_be_a_uuid(monkeypatch):
    from app.waitlist import config

    monkeypatch.setenv("WAITLIST_ORG_ID", "../../etc")
    with pytest.raises(ConfigError):
        config.waitlist_org_id(required=True)
