"""The five-minute sweep: it finds what the queue may have missed."""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import select

from app.waitlist.models import Ticket
from app.waitlist.promotion import confirmed_count
from app.waitlist.scheduler import candidate_events, scan_and_promote

from .conftest import START, add_signups, make_event


def test_the_sweep_promotes_an_event_with_a_free_seat(session, now):
    event = make_event(session, capacity=10)
    seated, queued = add_signups(session, event, confirmed=9, waitlisted=3)
    session.commit()

    results = scan_and_promote(session, now=now)
    session.commit()

    assert len(results) == 1
    assert results[0].promoted == 1
    assert confirmed_count(session, event.id) == 10


def test_the_sweep_skips_a_full_event(session, now):
    event = make_event(session, capacity=10)
    add_signups(session, event, confirmed=10, waitlisted=3)
    session.commit()
    assert scan_and_promote(session, now=now) == []


def test_the_sweep_skips_an_event_without_a_waiting_member(session, now):
    event = make_event(session, capacity=10)
    add_signups(session, event, confirmed=5, waitlisted=0)
    session.commit()
    assert scan_and_promote(session, now=now) == []


def test_the_sweep_skips_a_closed_event(session, now):
    event = make_event(session, capacity=10, status="closed")
    add_signups(session, event, confirmed=9, waitlisted=3)
    session.commit()
    assert scan_and_promote(session, now=now) == []


def test_the_sweep_takes_candidates_soonest_start_first(session, now):
    soon = make_event(session, capacity=10, starts_at=START + timedelta(hours=1))
    later = make_event(session, capacity=10, starts_at=START + timedelta(days=2))
    for event in (later, soon):
        add_signups(session, event, confirmed=9, waitlisted=2)
    session.commit()

    candidates = candidate_events(session, now=now)
    assert [event.id for event in candidates] == [soon.id, later.id]


def test_the_sweep_respects_the_limit(session, now):
    for _ in range(3):
        event = make_event(session, capacity=10)
        add_signups(session, event, confirmed=9, waitlisted=1)
    session.commit()
    assert len(candidate_events(session, now=now, limit=2)) == 2


def test_the_sweep_visits_several_events_in_one_pass(session, now):
    events = []
    for _index in range(3):
        event = make_event(session, capacity=5)
        add_signups(session, event, confirmed=4, waitlisted=2)
        events.append(event)
    session.commit()

    results = scan_and_promote(session, now=now)
    session.commit()

    assert sum(result.promoted for result in results) == 3
    for event in events:
        assert confirmed_count(session, event.id) == 5
    assert len(list(session.scalars(select(Ticket)))) == 3


def test_the_sweep_stops_promoting_after_the_cutoff(session, now):
    event = make_event(session, capacity=10)
    add_signups(session, event, confirmed=9, waitlisted=2)
    session.commit()
    late = START - timedelta(minutes=5)

    results = scan_and_promote(session, now=late)
    session.commit()

    assert results[0].promoted == 0
    assert results[0].reason == "past_cutoff"
    assert results[0].expired == 2


def test_a_soft_deleted_event_is_not_a_candidate(session, now):
    event = make_event(session, capacity=10)
    add_signups(session, event, confirmed=9, waitlisted=2)
    event.deleted_at = now
    session.commit()
    assert candidate_events(session, now=now) == []


def test_cancelled_signups_do_not_count_as_confirmed(session, now):
    event = make_event(session, capacity=10)
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=2)
    seated[0].status = "cancelled"
    seated[1].deleted_at = now
    session.commit()
    assert confirmed_count(session, event.id) == 8
    results = scan_and_promote(session, now=now)
    session.commit()
    assert results[0].promoted == 2
