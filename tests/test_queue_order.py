"""Queue order: a waiting row without ``waitlist_seq`` never jumps the line.

The rule is "the smallest ``waitlist_seq`` is promoted first".  ``waitlist_seq`` is
nullable (a signup joined through an older path, or a data fix left it empty), and the
two databases this PoC runs on disagree about where NULLs sort: PostgreSQL puts them
last on ``ASC``, SQLite puts them first.  Ordering by the raw column therefore promoted
the NULL row ahead of seq 1 on SQLite — a different member got the seat depending on the
database — while the same code was correct on PostgreSQL.
"""

from __future__ import annotations

import uuid

from sqlalchemy import select

from app.waitlist.models import Signup, Ticket
from app.waitlist.promotion import promote_for_event, waitlist

from .conftest import add_signups


def test_null_sequence_waits_behind_numbered_signups(session, event, now):
    seated, queued = add_signups(session, event, confirmed=10, waitlisted=3)
    unnumbered = Signup(
        org_id=event.org_id,
        site_id=event.site_id,
        event_id=event.id,
        member_id=uuid.uuid4(),
        status="waitlisted",
        waitlist_seq=None,
    )
    session.add(unnumbered)
    seated[0].status = "cancelled"
    seated[1].status = "cancelled"
    session.commit()

    assert [s.id for s in waitlist(session, event.id)][-1] == unnumbered.id

    result = promote_for_event(session, event.id, now=now, source="test")
    session.commit()

    assert result.promoted == 2
    promoted = session.scalars(
        select(Signup).where(Signup.status == "confirmed", Signup.promoted_at.is_not(None))
    ).all()
    assert {s.waitlist_seq for s in promoted} == {1, 2}
    assert unnumbered.waitlist_seq is None
    assert session.get(Signup, unnumbered.id).status == "waitlisted"
    ticketed = session.scalars(select(Ticket)).all()
    assert len(ticketed) == 2
    assert unnumbered.id not in {t.signup_id for t in ticketed}
