"""AC2: the same ``signup.cancelled`` delivered three times still promotes two."""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.waitlist.models import ProcessedMessage, Ticket
from app.waitlist.promotion import confirmed_count
from app.waitlist.queue import InMemoryQueue, Message
from app.waitlist.worker import handle_message, run_once

from .conftest import add_signups


def _cancelled_message(event, signup, message_id="m-1"):
    return Message(
        message_id=message_id,
        event_type="signup.cancelled",
        payload={"event_id": str(event.id), "signup_id": str(signup.id), "released_seat": True},
    )


def test_same_message_three_times_promotes_two(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    seated[1].status = "cancelled"
    session.commit()

    message = _cancelled_message(event, seated[0])
    first = handle_message(session, message, now=now)
    second = handle_message(session, message, now=now)
    third = handle_message(session, message, now=now)

    assert first.handled is True
    assert first.promotion.promoted == 2
    assert second.duplicate is True and second.handled is False
    assert third.duplicate is True and third.handled is False
    assert confirmed_count(session, event.id) == 10
    assert len(list(session.scalars(select(Ticket)))) == 2
    assert len(list(session.scalars(select(ProcessedMessage)))) == 1


def test_redelivery_under_a_new_message_id_still_cannot_over_promote(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    seated[1].status = "cancelled"
    session.commit()

    first = handle_message(session, _cancelled_message(event, seated[0], "m-a"), now=now)
    again = handle_message(session, _cancelled_message(event, seated[0], "m-b"), now=now)

    assert first.promotion.promoted == 2
    assert again.handled is True
    assert again.promotion.promoted == 0                 # the seats are already taken
    assert again.promotion.reason == "no_free_seat"
    assert confirmed_count(session, event.id) == 10
    assert len(list(session.scalars(select(ProcessedMessage)))) == 2


def test_a_seat_freed_later_is_promoted_by_a_new_message(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    handle_message(session, _cancelled_message(event, seated[0], "m-1"), now=now)

    seated[1].status = "cancelled"
    session.commit()
    later = handle_message(session, _cancelled_message(event, seated[1], "m-2"), now=now)

    assert later.promotion.promoted == 1
    assert [signup.waitlist_seq for signup in queued if signup.status == "confirmed"] == [1, 2]
    assert confirmed_count(session, event.id) == 10


def test_the_processed_row_is_written_with_the_promotion(session, event, now):
    seated, _ = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    handle_message(session, _cancelled_message(event, seated[0], "m-atomic"), now=now)
    row = session.scalars(select(ProcessedMessage)).one()
    assert row.consumer == "waitlist-worker"
    assert row.message_id == "m-atomic"
    assert row.event_type == "signup.cancelled"


def test_a_failed_promotion_does_not_mark_the_message_processed(session, event, now):
    """The dedupe row lives in the promotion's transaction, so a failure retries."""
    seated, _ = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    session.commit()
    missing = Message(
        message_id="m-bad-event",
        event_type="signup.cancelled",
        payload={"event_id": str(uuid.uuid4()), "released_seat": True},
    )
    with pytest.raises(LookupError):
        handle_message(session, missing, now=now)
    session.rollback()
    assert list(session.scalars(select(ProcessedMessage))) == []


def test_two_rows_for_the_same_message_are_refused_by_the_database(session, event):
    session.add(ProcessedMessage(consumer="waitlist-worker", message_id="dup", event_type="signup.cancelled"))
    session.commit()
    session.add(ProcessedMessage(consumer="waitlist-worker", message_id="dup", event_type="signup.cancelled"))
    with pytest.raises(IntegrityError):
        session.flush()
    session.rollback()


def test_queue_drain_acks_each_message_once(session_factory, event, now):
    session = session_factory()
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=5)
    seated[0].status = "cancelled"
    seated[1].status = "cancelled"
    session.commit()
    message = _cancelled_message(event, seated[0])
    queue = InMemoryQueue(messages=[message, message, message])

    results = run_once(queue, session_factory, now=now)

    assert len(results) == 3
    assert [result.duplicate for result in results] == [False, True, True]
    assert queue.acked == [message.message_id] * 3
    session.close()

    check = session_factory()
    assert confirmed_count(check, event.id) == 10
    check.close()


def test_unknown_event_type_is_rejected_not_swallowed(session, event, now):
    from app.waitlist.worker import UnsupportedMessage

    with pytest.raises(UnsupportedMessage):
        handle_message(session, Message(message_id="m-x", event_type="event.deleted", payload={"event_id": str(event.id)}), now=now)


def test_message_without_event_id_is_rejected(session, now):
    from app.waitlist.worker import UnsupportedMessage

    with pytest.raises(UnsupportedMessage):
        handle_message(session, Message(message_id="m-y", event_type="signup.cancelled", payload={}), now=now)


def test_a_duplicate_under_a_new_id_cannot_use_a_free_seat_twice(session, event, now):
    """Even with seats still free, one cancellation cannot promote twice.

    Capacity 10, confirmed 9: one seat is free *before* the message arrives. The
    first delivery promotes 1 (the seat really is free); the same cancellation
    redelivered under another message_id finds no free seat and promotes nobody.
    """
    seated, queued = add_signups(session, event, confirmed=9, waitlisted=2)
    first = handle_message(session, _cancelled_message(event, seated[0], "m-free-1"), now=now)
    again = handle_message(session, _cancelled_message(event, seated[0], "m-free-2"), now=now)
    third = handle_message(session, _cancelled_message(event, seated[0], "m-free-3"), now=now)

    assert first.promotion.promoted == 1
    assert again.promotion.promoted == 0 and again.promotion.reason == "no_free_seat"
    assert third.promotion.promoted == 0
    assert confirmed_count(session, event.id) == 10          # never above capacity
    assert len(list(session.scalars(select(Ticket)))) == 1
    assert [signup.waitlist_seq for signup in queued if signup.status == "confirmed"] == [1]


def test_ten_deliveries_with_distinct_ids_still_stop_at_the_capacity(session, event, now):
    """The seat arithmetic, not the message id, is the bound: ids are attacker-controlled."""
    seated, _ = add_signups(session, event, confirmed=8, waitlisted=5)
    session.commit()
    messages = [_cancelled_message(event, seated[0], f"m-{index}") for index in range(10)]
    promoted = 0
    for message in messages:
        result = handle_message(session, message, now=now)
        promoted += result.promotion.promoted
    assert promoted == 2                                     # exactly the two free seats
    assert confirmed_count(session, event.id) == 10
    assert len(list(session.scalars(select(Ticket)))) == 2
