"""Consume ``signup.cancelled`` and ``event.capacity_increased`` messages.

Two entry points:

* ``run_once(queue, factory)`` — drain what is available and return the results.
  A failure is logged and re-raised; nothing is swallowed and the message is
  handed back to the queue (``nack``), which retries it and dead-letters it after
  ``WAITLIST_MAX_ATTEMPTS``.
* ``python -m app.waitlist.worker`` — the long-running consumer. It needs
  ``REDIS_URL``, ``WAITLIST_ORG_ID`` and ``DATABASE_URL``; the supervisor
  (systemd ``Restart=always``) is expected to restart it after a crash, which is
  why the loop deliberately lets an exception escape instead of sleeping on it.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .config import ConfigError, db_retry_attempts
from .config import consumer_name as env_consumer_name
from .config import database_url as env_database_url
from .config import redis_url as env_redis_url
from .config import waitlist_org_id as env_waitlist_org_id
from .models import Event, ProcessedMessage, utcnow
from .promotion import (
    EVENT_CAPACITY_INCREASED,
    EVENT_SIGNUP_CANCELLED,
    PromotionResult,
    promote_for_event,
)
from .queue import Message, Queue, RedisQueue, redis_client_from_url
from .retry import backoff_seconds, is_transient

log = logging.getLogger("waitlist.worker")

SUPPORTED = {EVENT_SIGNUP_CANCELLED, EVENT_CAPACITY_INCREASED}
CONSUMER = "waitlist-worker"

#: Payload values that mean "this cancellation did not free a seat". Some producers
#: serialise booleans as strings; treating ``"false"`` as truthy would promote a
#: member for a seat nobody gave up.
NOT_RELEASED_VALUES = {"false", "0", "no", "n", "off"}


class UnsupportedMessage(ValueError):
    """The message type or its payload is not one this worker handles."""


@dataclass
class HandlerResult:
    message_id: str
    event_type: str
    event_id: uuid.UUID | None
    handled: bool
    duplicate: bool
    reason: str | None
    promotion: PromotionResult | None

    def as_dict(self) -> dict:
        return {
            "message_id": self.message_id,
            "event_type": self.event_type,
            "event_id": None if self.event_id is None else str(self.event_id),
            "handled": self.handled,
            "duplicate": self.duplicate,
            "reason": self.reason,
            "promotion": None if self.promotion is None else self.promotion.as_dict(),
        }


def _event_id_of(message: Message) -> uuid.UUID:
    raw = message.payload.get("event_id")
    if not raw:
        raise UnsupportedMessage(f"{message.event_type} without event_id: {message.payload!r}")
    try:
        return uuid.UUID(str(raw))
    except ValueError as exc:
        raise UnsupportedMessage(f"event_id is not a uuid: {raw!r}") from exc


def seat_was_not_released(payload: dict) -> bool:
    """Whether a ``signup.cancelled`` payload says the seat stayed occupied."""
    if "released_seat" not in payload:
        return False
    value = payload["released_seat"]
    if value is None:
        return True
    if isinstance(value, bool):
        return not value
    if isinstance(value, str):
        return value.strip().lower() in NOT_RELEASED_VALUES
    if isinstance(value, (int, float)):
        return value == 0
    return not bool(value)


def handle_message(
    session: Session,
    message: Message,
    *,
    now: datetime | None = None,
    commit: bool = True,
    cutoff_minutes: int | None = None,
    expected_org_id: uuid.UUID | None = None,
) -> HandlerResult:
    """Handle one message in one transaction.

    The ``queue_processed_messages`` row is inserted *before* the promotion, in the
    same transaction: a second delivery of the same ``message_id`` is recognised by
    the lookup and dropped, the unique constraint catches the case where two
    workers see the same message at once, and if the promotion fails the row
    disappears with it, so the message is retried rather than lost.
    """
    if message.event_type not in SUPPORTED:
        raise UnsupportedMessage(f"unsupported event_type {message.event_type!r}")
    if message.event_type == EVENT_SIGNUP_CANCELLED and seat_was_not_released(message.payload):
        return HandlerResult(
            message.message_id,
            message.event_type,
            None,
            handled=False,
            duplicate=False,
            reason="seat_not_released",
            promotion=None,
        )

    event_id = _event_id_of(message)
    moment = now or utcnow()

    already = session.scalar(
        select(ProcessedMessage.id).where(
            ProcessedMessage.consumer == CONSUMER,
            ProcessedMessage.message_id == message.message_id,
        )
    )
    if already is not None:
        log.info("duplicate delivery dropped: %s (%s)", message.message_id, message.event_type)
        return HandlerResult(
            message.message_id,
            message.event_type,
            event_id,
            handled=False,
            duplicate=True,
            reason="duplicate",
            promotion=None,
        )

    try:
        session.add(
            ProcessedMessage(
                consumer=CONSUMER,
                message_id=message.message_id,
                event_type=message.event_type,
            )
        )
        session.flush()
    except IntegrityError:
        # Two workers delivered the same message at the same time; the loser drops
        # its copy. This transaction has nothing else in it: run_once gives every
        # message its own session.
        session.rollback()
        log.info("concurrent duplicate delivery dropped: %s (%s)", message.message_id, message.event_type)
        return HandlerResult(
            message.message_id,
            message.event_type,
            event_id,
            handled=False,
            duplicate=True,
            reason="duplicate",
            promotion=None,
        )

    promotion = promote_for_event(
        session,
        event_id,
        now=moment,
        cutoff_minutes=cutoff_minutes,
        source=f"{message.event_type}:{message.message_id}",
        org_id=expected_org_id,
    )
    if commit:
        session.commit()
    return HandlerResult(
        message.message_id,
        message.event_type,
        event_id,
        handled=True,
        duplicate=False,
        reason=promotion.reason,
        promotion=promotion,
    )


def handle_with_retry(
    session_factory,
    message: Message,
    *,
    now: datetime | None = None,
    expected_org_id: uuid.UUID | None = None,
    attempts: int | None = None,
) -> HandlerResult:
    """Handle one message, giving transient database errors their own bounded retries.

    A deadlock (``40P01``), a serialization failure (``40001``) or a lock timeout
    (``55P03``) means the attempt was rolled back cleanly, so a fresh session replays
    the whole message. Every retry is logged; when the attempts are used up the last
    error is raised, which ``run_once`` turns into a ``nack`` — never a silent drop.
    """
    total = db_retry_attempts() if attempts is None else attempts
    for attempt in range(1, total + 1):
        session = session_factory()
        try:
            return handle_message(session, message, now=now, expected_org_id=expected_org_id)
        except Exception as exc:
            session.rollback()
            if attempt < total and is_transient(exc):
                log.warning(
                    "transient database error on %s (%s), retry %d/%d: %s",
                    message.message_id,
                    message.event_type,
                    attempt,
                    total,
                    exc,
                )
                time.sleep(backoff_seconds(attempt))
                continue
            raise
        finally:
            session.close()
    raise AssertionError("unreachable: the last attempt returns or raises")


def run_once(
    queue: Queue,
    session_factory,
    *,
    now: datetime | None = None,
    limit: int = 1000,
    expected_org_id: uuid.UUID | None = None,
) -> list[HandlerResult]:
    """Drain the queue once. A failure is logged and re-raised (never swallowed)."""
    results: list[HandlerResult] = []
    for _ in range(limit):
        message = queue.pop()
        if message is None:
            break
        try:
            result = handle_with_retry(session_factory, message, now=now, expected_org_id=expected_org_id)
        except Exception:
            queue.nack(message)
            log.exception("message %s failed (%s)", message.message_id, message.event_type)
            raise
        queue.ack(message)
        results.append(result)
    return results


def run_forever(queue: Queue, session_factory, *, poll_seconds: float = 2.0, max_polls: int | None = None) -> None:
    """Consume until something raises; the supervisor restarts the process."""
    org_id = getattr(queue, "org_id", None)
    expected = uuid.UUID(str(org_id)) if org_id else None
    polls = 0
    while True:
        results = run_once(queue, session_factory, expected_org_id=expected)
        polls += 1
        if max_polls is not None and polls >= max_polls:
            return
        if not results:
            time.sleep(poll_seconds)


def build_queue() -> RedisQueue:
    """The production queue, from the environment. Raises ``ConfigError`` when incomplete."""
    url = env_redis_url(required=True)
    org = env_waitlist_org_id(required=True)
    assert url is not None and org is not None  # for type checkers; required=True raises otherwise
    return RedisQueue(redis_client_from_url(url), org, consumer=env_consumer_name())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.waitlist.worker", description="waitlist promotion consumer")
    parser.add_argument("--once", action="store_true", help="drain the queue once and exit")
    parser.add_argument("--poll-seconds", type=float, default=2.0)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)

    from ..db import make_engine, make_session_factory

    try:
        database_url = env_database_url(required=True)
        queue = build_queue()
    except ConfigError as exc:
        print(f"worker: {exc}", file=sys.stderr)
        return 2

    engine = make_engine(database_url)
    factory = make_session_factory(engine)
    try:
        if args.once:
            results = run_once(queue, factory, expected_org_id=uuid.UUID(queue.org_id))
            print(json.dumps({"handled": [result.as_dict() for result in results]}, ensure_ascii=False))
        else:
            run_forever(queue, factory, poll_seconds=args.poll_seconds)
    finally:
        engine.dispose()
    return 0


def event_of(session: Session, event_id: uuid.UUID) -> Event | None:
    return session.scalars(select(Event).where(Event.id == event_id)).first()


if __name__ == "__main__":
    raise SystemExit(main())
