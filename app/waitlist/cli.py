"""Command line: the sweep, the consumer, and a demo that needs no database.

    python3 -m app.waitlist.cli demo            # build a scenario in memory, print every step
    python3 -m app.waitlist.cli sweep           # run one fallback sweep against DATABASE_URL
    python3 -m app.waitlist.cli sweep --watch   # keep sweeping every WAITLIST_SCAN_INTERVAL_SECONDS
    python3 -m app.waitlist.worker              # the queue consumer (REDIS_URL + WAITLIST_ORG_ID)
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from .config import ConfigError, cutoff_minutes, scan_interval_seconds
from .models import Base, OutboxEvent, Signup, Ticket
from .promotion import confirmed_count, promote_for_event
from .queue import Message
from .worker import handle_message


def _memory_factory():
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True, connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    return engine, sessionmaker(bind=engine, expire_on_commit=False, future=True)


def demo(out=sys.stdout) -> int:
    """Capacity 10, five waiting; two cancellations arrive; print what happens."""
    from .models import Event

    now = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
    starts_at = now + timedelta(days=5)
    engine, factory = _memory_factory()
    session = factory()
    org_id, site_id = uuid.uuid4(), uuid.uuid4()
    event = Event(org_id=org_id, site_id=site_id, title="会员对接会", capacity=10, starts_at=starts_at, status="open")
    session.add(event)
    session.commit()
    seated = [
        Signup(org_id=org_id, site_id=site_id, event_id=event.id, member_id=uuid.uuid4(), status="confirmed")
        for _ in range(10)
    ]
    queued = [
        Signup(
            org_id=org_id,
            site_id=site_id,
            event_id=event.id,
            member_id=uuid.uuid4(),
            status="waitlisted",
            waitlist_seq=index + 1,
        )
        for index in range(5)
    ]
    session.add_all(seated + queued)
    session.commit()

    print(f"event {event.id} · capacity {event.capacity} · starts {starts_at.isoformat()}", file=out)
    print(f"confirmed {confirmed_count(session, event.id)} · waiting {len(queued)} · now {now.isoformat()}", file=out)

    for index in range(2):
        seated[index].status = "cancelled"
        seated[index].cancelled_at = now
        message = Message(
            message_id=f"demo-cancel-{index + 1}",
            event_type="signup.cancelled",
            payload={"event_id": str(event.id), "signup_id": str(seated[index].id), "released_seat": True},
        )
        result = handle_message(session, message, now=now)
        if result.promotion is None:
            print(f"  {message.message_id}: no seat released", file=out)
        else:
            print(
                f"  {message.message_id}: promoted {result.promotion.promoted}"
                f" · available_after {result.promotion.available_after}",
                file=out,
            )

    duplicate = handle_message(
        session,
        Message(
            message_id="demo-cancel-1",
            event_type="signup.cancelled",
            payload={"event_id": str(event.id), "signup_id": str(seated[0].id), "released_seat": True},
        ),
        now=now,
    )
    print(f"  redelivery of demo-cancel-1: duplicate={duplicate.duplicate} promoted=0", file=out)

    late = starts_at - timedelta(minutes=cutoff_minutes() - 5)
    expired = promote_for_event(session, event.id, now=late)
    print(f"  at {late.isoformat()} (inside the cutoff): promoted {expired.promoted}, expired {expired.expired}", file=out)

    print(f"confirmed {confirmed_count(session, event.id)} · tickets {len(list(session.scalars(select(Ticket))))}", file=out)
    for row in session.scalars(select(OutboxEvent).order_by(OutboxEvent.created_at, OutboxEvent.event_type)):
        print(f"  outbox {row.event_type}: {json.dumps(row.payload, ensure_ascii=False)}", file=out)
    session.close()
    engine.dispose()
    return 0


def sweep_once(factory, *, now: datetime | None = None) -> dict:
    from .config import db_retry_attempts
    from .retry import backoff_seconds, is_transient
    from .scheduler import scan_and_promote

    moment = now or datetime.now(UTC)
    total = db_retry_attempts()
    results = []
    for attempt in range(1, total + 1):
        session = factory()
        try:
            results = scan_and_promote(session, now=moment)
            session.commit()
            break
        except Exception as exc:
            session.rollback()
            if attempt < total and is_transient(exc):
                logging.getLogger("waitlist.cli").warning(
                    "transient database error during sweep, retry %d/%d: %s", attempt, total, exc
                )
                time.sleep(backoff_seconds(attempt))
                continue
            raise
        finally:
            session.close()
    return {
        "ran_at": moment.isoformat(),
        "interval_seconds": scan_interval_seconds(),
        "results": [result.as_dict() for result in results],
    }


def sweep(out=sys.stdout, *, watch: bool = False) -> int:
    from ..db import database_url, make_engine, make_session_factory

    try:
        url = database_url(required=True)
    except ConfigError as exc:
        print(f"sweep: {exc}", file=sys.stderr)
        return 2
    engine = make_engine(url)
    factory = make_session_factory(engine)
    try:
        while True:
            print(json.dumps(sweep_once(factory), ensure_ascii=False), file=out, flush=True)
            if not watch:
                return 0
            time.sleep(scan_interval_seconds())
    finally:
        engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="waitlist promotion worker")
    parser.add_argument("command", choices=["demo", "sweep", "worker"])
    parser.add_argument("--once", action="store_true", help="drain the queue once and exit")
    parser.add_argument("--watch", action="store_true", help="keep sweeping every interval")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)
    if args.command == "demo":
        return demo()
    if args.command == "sweep":
        return sweep(watch=args.watch)
    from .worker import main as worker_main

    forwarded = ["--once"] if args.once else []
    if args.verbose:
        forwarded.append("--verbose")
    return worker_main(forwarded)


if __name__ == "__main__":
    raise SystemExit(main())
