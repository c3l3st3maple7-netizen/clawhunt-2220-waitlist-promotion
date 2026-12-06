"""AC1: two freed seats promote the two lowest ``waitlist_seq`` signups, each with a ticket."""

from __future__ import annotations

import uuid
from datetime import timedelta

from sqlalchemy import select

from app.waitlist.models import OutboxEvent, Signup, Ticket
from app.waitlist.promotion import (
    EVENT_SIGNUP_PROMOTED,
    available_seats,
    confirmed_count,
    promote_for_event,
    waitlist,
)
from app.waitlist.queue import Message
from app.waitlist.worker import handle_message

from .conftest import add_signups


def _cancel(session, signup, at):
    signup.status = "cancelled"
    signup.cancelled_at = at
    session.flush()


def _tickets(session):
    return list(session.scalars(select(Ticket)))


def test_capacity_ten_waitlist_five_cancel_two_promotes_two(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    _cancel(session, seated[0], now)
    _cancel(session, seated[1], now)
    session.commit()

    result = promote_for_event(session, event.id, now=now, source="test")
    session.commit()

    assert result.promoted == 2
    assert result.available_before == 2
    assert result.available_after == 0
    promoted = [signup for signup in queued if signup.status == "confirmed"]
    assert [signup.waitlist_seq for signup in promoted] == [1, 2]          # lowest seq first
    assert all(signup.promoted_at == now for signup in promoted)
    assert [signup.status for signup in queued[2:]] == ["waitlisted"] * 3   # the rest keep waiting
    assert len(_tickets(session)) == 2
    assert {ticket.signup_id for ticket in _tickets(session)} == {signup.id for signup in promoted}
    assert confirmed_count(session, event.id) == 10
    assert available_seats(session, event) == 0


def test_each_promotion_emits_one_signup_promoted_event(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    _cancel(session, seated[0], now)
    _cancel(session, seated[1], now)
    session.commit()
    promote_for_event(session, event.id, now=now)
    session.commit()

    emitted = list(session.scalars(select(OutboxEvent).where(OutboxEvent.event_type == EVENT_SIGNUP_PROMOTED)))
    assert len(emitted) == 2
    for row in emitted:
        assert set(row.payload) == {"signup_id", "member_id", "event_id"}
        assert row.payload["event_id"] == str(event.id)
        signup = session.get(Signup, uuid.UUID(row.payload["signup_id"]))
        assert signup.status == "confirmed"
        assert row.payload["member_id"] == str(signup.member_id)


def test_a_freed_seat_is_not_refilled_beyond_capacity(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    for row in seated[:3]:
        _cancel(session, row, now)
    session.commit()
    first = promote_for_event(session, event.id, now=now)
    second = promote_for_event(session, event.id, now=now)
    session.commit()
    assert first.promoted == 3
    assert second.promoted == 0
    assert second.reason == "no_free_seat"
    assert confirmed_count(session, event.id) == 10


def test_capacity_increase_promotes_the_next_in_line(session, event, now):
    add_signups(session, event, confirmed=10, waitlisted=5)
    session.commit()
    event.capacity = 12
    session.commit()

    message = Message(message_id="m-cap-1", event_type="event.capacity_increased", payload={"event_id": str(event.id), "capacity": 12})
    result = handle_message(session, message, now=now)

    assert result.handled and result.promotion.promoted == 2
    assert [signup.waitlist_seq for signup in waitlist(session, event.id)] == [3, 4, 5]


def test_a_cancelled_signup_message_promotes(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    _cancel(session, seated[0], now)
    session.commit()
    message = Message(
        message_id="m-cancel-1",
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "signup_id": str(seated[0].id), "released_seat": True},
    )
    result = handle_message(session, message, now=now)
    assert result.promotion.promoted == 1
    assert queued[0].status == "confirmed"


def test_a_cancellation_that_did_not_release_a_seat_promotes_nobody(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    session.commit()
    message = Message(
        message_id="m-cancel-2",
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "signup_id": str(seated[0].id), "released_seat": False},
    )
    result = handle_message(session, message, now=now)
    assert result.handled is False
    assert result.reason == "seat_not_released"
    assert all(signup.status == "waitlisted" for signup in queued)


def test_promotion_does_nothing_when_no_seat_is_free(session, event, now):
    add_signups(session, event, confirmed=10, waitlisted=5)
    session.commit()
    result = promote_for_event(session, event.id, now=now)
    assert result.promoted == 0
    assert result.reason == "no_free_seat"
    assert _tickets(session) == []


def test_promotion_does_nothing_without_a_waiting_member(session, event, now):
    seated, _ = add_signups(session, event, confirmed=8, waitlisted=0)
    session.commit()
    result = promote_for_event(session, event.id, now=now)
    assert result.promoted == 0
    assert result.reason == "no_waitlist"


def test_a_closed_event_is_left_alone(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    _cancel(session, seated[0], now)
    event.status = "closed"
    session.commit()
    result = promote_for_event(session, event.id, now=now)
    assert result.promoted == 0
    assert result.reason == "event_not_open"


def test_ticket_codes_are_unique(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    for row in seated:
        _cancel(session, row, now)
    session.commit()
    promote_for_event(session, event.id, now=now)
    session.commit()
    codes = [ticket.code for ticket in _tickets(session)]
    assert len(codes) == 5 == len(set(codes))
    assert all(len(code) == 16 for code in codes)


def test_promoted_at_is_the_clock_the_worker_was_given(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    _cancel(session, seated[0], now)
    session.commit()
    later = now + timedelta(minutes=5)
    promote_for_event(session, event.id, now=later)
    session.commit()
    assert queued[0].promoted_at == later
