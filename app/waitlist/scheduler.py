"""The 5-minute fallback sweep.

The sweep exists for two things the queue alone cannot guarantee:

* an event that has a free seat and a waiting list (a message lost between the
  API and Redis must not strand a waiting member);
* an event that has reached its promotion cutoff while members are still
  waiting.  Without this second pass nobody would ever be told "not promoted"
  unless another cancellation happened to arrive afterwards — and at the cutoff
  the event is normally full, so a promotion-only sweep would never visit it.

Both passes read the database, never the queue.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .config import cutoff_minutes as env_cutoff_minutes
from .models import Event, Signup
from .promotion import PromotionResult, as_utc, promote_for_event

log = logging.getLogger("waitlist.scheduler")


def candidate_events(session: Session, *, now: datetime, limit: int = 200) -> list[Event]:
    """Open events that have a waiting signup and a free seat, oldest start first."""
    waiting = (
        select(Signup.event_id)
        .where(Signup.status == "waitlisted", Signup.deleted_at.is_(None))
        .group_by(Signup.event_id)
        .subquery()
    )
    confirmed = (
        select(Signup.event_id, func.count().label("confirmed"))
        .where(Signup.status == "confirmed", Signup.deleted_at.is_(None))
        .group_by(Signup.event_id)
        .subquery()
    )
    statement = (
        select(Event)
        .join(waiting, waiting.c.event_id == Event.id)
        .outerjoin(confirmed, confirmed.c.event_id == Event.id)
        .where(
            Event.status == "open",
            Event.deleted_at.is_(None),
            (Event.capacity - func.coalesce(confirmed.c.confirmed, 0)) > 0,
        )
        .order_by(Event.starts_at.asc(), Event.id.asc())
        .limit(limit)
    )
    return list(session.scalars(statement))


def expiry_candidates(
    session: Session,
    *,
    now: datetime,
    cutoff_minutes: int | None = None,
    limit: int = 200,
    exclude: set[uuid.UUID] | None = None,
) -> list[Event]:
    """Open events whose cutoff has passed and that still have an untold waiter.

    ``expired_notified_at IS NULL`` is what makes this list shrink: an event whose
    waiters have all been told drops out on the next sweep.
    """
    moment = as_utc(now)
    minutes = env_cutoff_minutes() if cutoff_minutes is None else cutoff_minutes
    unnotified = (
        select(Signup.event_id)
        .where(
            Signup.status == "waitlisted",
            Signup.deleted_at.is_(None),
            Signup.expired_notified_at.is_(None),
        )
        .group_by(Signup.event_id)
        .subquery()
    )
    statement = (
        select(Event)
        .join(unnotified, unnotified.c.event_id == Event.id)
        .where(
            Event.status == "open",
            Event.deleted_at.is_(None),
            Event.starts_at <= moment + timedelta(minutes=minutes),
        )
        .order_by(Event.starts_at.asc(), Event.id.asc())
        .limit(limit)
    )
    events = list(session.scalars(statement))
    if exclude:
        events = [event for event in events if event.id not in exclude]
    return events


def scan_and_promote(
    session: Session,
    *,
    now: datetime,
    limit: int = 200,
    cutoff_minutes: int | None = None,
) -> list[PromotionResult]:
    """Run the fallback sweep once and return one result per event visited."""
    results: list[PromotionResult] = []
    visited: set[uuid.UUID] = set()
    for event in candidate_events(session, now=now, limit=limit):
        visited.add(event.id)
        results.append(
            promote_for_event(session, event.id, now=now, cutoff_minutes=cutoff_minutes, source="scheduler")
        )
    for event in expiry_candidates(session, now=now, cutoff_minutes=cutoff_minutes, limit=limit, exclude=visited):
        results.append(
            promote_for_event(
                session, event.id, now=now, cutoff_minutes=cutoff_minutes, source="scheduler:expiry"
            )
        )
    return results
