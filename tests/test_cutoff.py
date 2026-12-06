"""AC3: after the cutoff no one is promoted and each waiting member is told once."""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import select

from app.waitlist.models import OutboxEvent, Ticket
from app.waitlist.promotion import (
    EVENT_WAITLIST_EXPIRED,
    confirmed_count,
    cutoff_at,
    promote_for_event,
)
from app.waitlist.scheduler import scan_and_promote

from .conftest import START, add_signups


def test_cutoff_is_the_start_minus_the_configured_minutes(event, monkeypatch):
    monkeypatch.delenv("WAITLIST_PROMOTE_CUTOFF_MINUTES", raising=False)
    assert cutoff_at(event) == START - timedelta(minutes=60)


def test_environment_cutoff_is_honoured(event, monkeypatch):
    monkeypatch.setenv("WAITLIST_PROMOTE_CUTOFF_MINUTES", "120")
    assert cutoff_at(event) == START - timedelta(minutes=120)
    assert cutoff_at(event, 15) == START - timedelta(minutes=15)


def test_after_the_cutoff_a_freed_seat_promotes_nobody(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    late = START - timedelta(minutes=30)          # inside the 60 minute cutoff

    result = promote_for_event(session, event.id, now=late)
    session.commit()

    assert result.promoted == 0
    assert result.reason == "past_cutoff"
    assert confirmed_count(session, event.id) == 9
    assert all(signup.status == "waitlisted" for signup in queued)
    assert list(session.scalars(select(Ticket))) == []


def test_waitlist_expired_is_emitted_once_per_waiting_record(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    late = START - timedelta(minutes=10)

    first = promote_for_event(session, event.id, now=late)
    second = promote_for_event(session, event.id, now=late + timedelta(minutes=5))
    session.commit()

    assert first.expired == 5
    assert second.expired == 0
    emitted = list(session.scalars(select(OutboxEvent).where(OutboxEvent.event_type == EVENT_WAITLIST_EXPIRED)))
    assert len(emitted) == 5
    assert {row.payload["signup_id"] for row in emitted} == {str(signup.id) for signup in queued}
    for row in emitted:
        assert row.payload["reason"] == "promotion_closed"
        assert row.payload["event_id"] == str(event.id)


def test_exactly_at_the_cutoff_promotion_stops(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    at_cutoff = cutoff_at(event)
    result = promote_for_event(session, event.id, now=at_cutoff)
    assert result.promoted == 0
    assert result.reason == "past_cutoff"


def test_one_second_before_the_cutoff_still_promotes(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    just_before = cutoff_at(event) - timedelta(seconds=1)
    result = promote_for_event(session, event.id, now=just_before)
    assert result.promoted == 1
    assert queued[0].status == "confirmed"


def test_the_sweep_expires_waitlists_after_the_cutoff(session, event, now):
    """A full event has no free seat, so the promotion pass skips it.

    The expiry pass must still visit it: at the cutoff an event is normally full,
    and without this pass nobody would ever be told "not promoted" unless another
    cancellation happened to arrive afterwards.
    """
    add_signups(session, event, confirmed=10, waitlisted=3)
    session.commit()
    late = START - timedelta(minutes=1)
    results = scan_and_promote(session, now=late)
    session.commit()

    assert len(results) == 1
    assert results[0].reason == "past_cutoff"
    assert results[0].expired == 3
    emitted = list(session.scalars(select(OutboxEvent).where(OutboxEvent.event_type == EVENT_WAITLIST_EXPIRED)))
    assert len(emitted) == 3
    assert len({row.payload["signup_id"] for row in emitted}) == 3
    assert len({row.payload["member_id"] for row in emitted}) == 3

    # A second sweep finds nothing left to tell.
    assert scan_and_promote(session, now=late + timedelta(minutes=5)) == []
    session.commit()
    assert len(list(session.scalars(select(OutboxEvent)))) == 3


def test_the_sweep_does_not_expire_before_the_cutoff(session, event, now):
    add_signups(session, event, confirmed=10, waitlisted=3)
    session.commit()
    before = cutoff_at(event) - timedelta(seconds=1)
    assert scan_and_promote(session, now=before) == []
    session.commit()
    assert list(session.scalars(select(OutboxEvent))) == []


def test_expiry_does_not_repeat_on_a_later_sweep(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=3)
    seated[0].status = "cancelled"
    session.commit()
    late = START - timedelta(minutes=1)

    first = promote_for_event(session, event.id, now=late)
    session.commit()
    for signup in queued:
        assert signup.expired_notified_at is not None
    second = promote_for_event(session, event.id, now=late + timedelta(minutes=5))
    session.commit()

    assert first.expired == 3
    assert second.expired == 0
    assert len(list(session.scalars(select(OutboxEvent)))) == 3


def test_a_waiting_member_promoted_before_the_cutoff_is_not_expired_later(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=3)
    seated[0].status = "cancelled"
    session.commit()
    promote_for_event(session, event.id, now=now)
    session.commit()

    late = START - timedelta(minutes=5)
    result = promote_for_event(session, event.id, now=late)
    session.commit()

    assert result.expired == 2                     # the two still waiting
    promoted = [signup for signup in queued if signup.status == "confirmed"]
    assert len(promoted) == 1
    assert promoted[0].expired_notified_at is None
