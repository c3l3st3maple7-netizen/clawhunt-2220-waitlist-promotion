"""Transient database failures: recognise them and retry once per attempt.

PostgreSQL raises a few errors that mean "nothing happened, try again":
``40P01`` deadlock_detected, ``40001`` serialization_failure (only reachable if a
deployment asks for SERIALIZABLE) and ``55P03`` lock_not_available (the event row
stayed locked longer than ``WAITLIST_LOCK_TIMEOUT_SECONDS``). Every promotion runs
in one transaction, so a rolled back attempt leaves no partial state; retrying the
message is safe, and the ``queue_processed_messages`` row is only written with the
promotion it belongs to.
"""

from __future__ import annotations

import random

RETRYABLE_SQLSTATES = frozenset({"40P01", "40001", "55P03"})


def sqlstate_of(exc: BaseException) -> str | None:
    """The PostgreSQL SQLSTATE behind a SQLAlchemy error, if the driver exposes one."""
    orig = getattr(exc, "orig", None)
    for candidate in (orig, exc):
        for attribute in ("sqlstate", "pgcode"):
            code = getattr(candidate, attribute, None)
            if isinstance(code, str) and len(code) == 5:
                return code
    return None


def is_transient(exc: BaseException) -> bool:
    return sqlstate_of(exc) in RETRYABLE_SQLSTATES


def backoff_seconds(attempt: int, *, base: float = 0.05, cap: float = 2.0) -> float:
    """Exponential backoff with a little jitter so two workers do not retry in step."""
    delay = min(cap, base * (2 ** max(0, attempt - 1)))
    return delay * (0.5 + random.random() / 2)
