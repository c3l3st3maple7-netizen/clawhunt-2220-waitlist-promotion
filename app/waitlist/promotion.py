"""Promotion core: capacity arithmetic, queue order, tickets, emitted events."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .config import cutoff_minutes as env_cutoff_minutes
from .locking import locked_event
from .models import Event, OutboxEvent, Signup, Ticket

log = logging.getLogger("waitlist.promotion")

EVENT_SIGNUP_CANCELLED = "signup.cancelled"
EVENT_CAPACITY_INCREASED = "event.capacity_increased"
EVENT_SIGNUP_PROMOTED = "signup.promoted"
EVENT_WAITLIST_EXPIRED = "waitlist.expired"


@dataclass
class PromotionResult:
    event_id: uuid.UUID
    promoted: int = 0
    expired: int = 0
    available_before: int = 0
    available_after: int = 0
    waitlisted_before: int = 0
    reason: str | None = None

    def as_dict(self) -> dict:
        return {
            "event_id": str(self.event_id),
            "promoted": self.promoted,
            "expired": self.expired,
            "available_before": self.available_before,
            "available_after": self.available_after,
            "waitlisted_before": self.waitlisted_before,
            "reason": self.reason,
        }


def as_utc(moment: datetime) -> datetime:
    """Attach UTC to a naive clock instead of failing the comparison later.

    Callers pass a frozen ``now`` in tests; a value without a timezone would
    otherwise raise ``TypeError`` on the first comparison with ``starts_at``.
    """
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def confirmed_count(session: Session, event_id: uuid.UUID) -> int:
    return int(
        session.scalar(
            select(func.count())
            .select_from(Signup)
            .where(
                Signup.event_id == event_id,
                Signup.status == "confirmed",
                Signup.deleted_at.is_(None),
            )
        )
        or 0
    )


def available_seats(session: Session, event: Event) -> int:
    """``capacity − confirmed``, never negative.

    Dead rows are excluded, so a cancelled signup frees its seat without the row
    ever being deleted.
    """
    return max(event.capacity - confirmed_count(session, event.id), 0)


def waitlist(session: Session, event_id: uuid.UUID) -> list[Signup]:
    """Waiting signups in ``waitlist_seq`` order (the only fair order)."""
    return list(
        session.scalars(
            select(Signup)
            .where(
                Signup.event_id == event_id,
                Signup.status == "waitlisted",
                Signup.deleted_at.is_(None),
            )
            # ``waitlist_seq IS NULL`` first so the NULL rows come *last* on both
            # backends (PostgreSQL sorts NULLs last on ASC, SQLite sorts them
            # first), then the sequence, then the tie-breaker.
            .order_by(Signup.waitlist_seq.is_(None), Signup.waitlist_seq.asc(), Signup.created_at.asc())
        )
    )


def cutoff_at(event: Event, minutes: int | None = None) -> datetime:
    return event.starts_at - timedelta(minutes=env_cutoff_minutes() if minutes is None else minutes)


def _emit(session: Session, event: Event, event_type: str, payload: dict) -> None:
    session.add(
        OutboxEvent(
            org_id=event.org_id,
            site_id=event.site_id,
            event_type=event_type,
            payload=payload,
        )
    )


def promote_for_event(
    session: Session,
    event_id: uuid.UUID,
    *,
    now: datetime,
    cutoff_minutes: int | None = None,
    source: str | None = None,
    org_id: uuid.UUID | None = None,
) -> PromotionResult:
    """Fill free seats of one event from its waiting list.

    The event row is locked for the whole transaction, so two workers cannot both
    read the same confirmed count and promote twice. The available seat count is
    recomputed from the database every time, which is what makes a redelivered
    event harmless: the second run finds no free seat and promotes nobody.

    ``org_id`` is the organisation whose queue the message came from. When it is
    given, an event of another organisation is left alone: one tenant's stream
    must not be able to move another tenant's seats.
    """
    moment = as_utc(now)
    with locked_event(session, event_id) as event:
        result = PromotionResult(event_id=event.id)
        result.available_before = available_seats(session, event)
        result.available_after = result.available_before
        waiting = waitlist(session, event.id)
        result.waitlisted_before = len(waiting)

        if org_id is not None and event.org_id != org_id:
            result.reason = "org_mismatch"
            log.error(
                "refusing promotion: event %s belongs to org %s, message came from org %s (source=%s)",
                event.id,
                event.org_id,
                org_id,
                source,
            )
            return result

        if event.status != "open":
            result.reason = "event_not_open"
            log.info("skip promotion: event %s is %s (source=%s)", event.id, event.status, source)
            return result

        if moment >= cutoff_at(event, cutoff_minutes):
            result.reason = "past_cutoff"
            for signup in waiting:
                if signup.expired_notified_at is not None:
                    continue
                signup.expired_notified_at = moment
                _emit(
                    session,
                    event,
                    "waitlist.expired",
                    {
                        "signup_id": str(signup.id),
                        "member_id": str(signup.member_id),
                        "event_id": str(event.id),
                        "reason": "promotion_closed",
                    },
                )
                result.expired += 1
            session.flush()
            # No promotion happened, so the seat count is what it was; reporting it
            # keeps the sweep output honest instead of showing a zero.
            result.available_after = available_seats(session, event)
            log.info(
                "cutoff reached on event %s: %d waiting told, %d already told (source=%s)",
                event.id,
                result.expired,
                result.waitlisted_before - result.expired,
                source,
            )
            return result

        if not waiting:
            result.reason = "no_waitlist"
            return result
        if result.available_before <= 0:
            result.reason = "no_free_seat"
            return result

        promote = waiting[: result.available_before]
        for signup in promote:
            signup.status = "confirmed"
            signup.promoted_at = moment
            session.add(
                Ticket(
                    org_id=event.org_id,
                    site_id=event.site_id,
                    event_id=event.id,
                    signup_id=signup.id,
                    code=uuid.uuid4().hex[:16].upper(),
                    issued_at=moment,
                )
            )
            _emit(
                session,
                event,
                EVENT_SIGNUP_PROMOTED,
                {
                    "signup_id": str(signup.id),
                    "member_id": str(signup.member_id),
                    "event_id": str(event.id),
                },
            )
            result.promoted += 1

        session.flush()
        result.available_after = available_seats(session, event)
        log.info(
            "promoted %d of %d waiting on event %s (source=%s)",
            result.promoted,
            result.waitlisted_before,
            event.id,
            source,
        )
        return result
