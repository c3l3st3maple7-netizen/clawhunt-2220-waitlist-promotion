"""Queue adapters.

The worker only needs ``pop()`` and ``ack()``/``nack()``. ``InMemoryQueue`` is the
one tests use; ``RedisQueue`` is the production shape (a Redis stream per
organisation) and is the only module that knows the client's API — it takes a
client object, so the rest of the code stays independent of the driver.

Delivery is at-least-once. Two details make that safe:

* the acknowledge uses the *stream entry id* returned by ``XREADGROUP``, never the
  business ``message_id`` from the payload (``XACK`` matches entry ids only);
* a message that keeps failing is moved to ``<stream>:dead`` after
  ``WAITLIST_MAX_ATTEMPTS`` deliveries instead of being re-added for ever.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Protocol

from .config import max_attempts as env_max_attempts
from .config import visibility_timeout_seconds as env_visibility_timeout

log = logging.getLogger("waitlist.queue")

DEAD_LETTER_SUFFIX = ":dead"


@dataclass
class Message:
    """One queue message. ``message_id`` is what makes a redelivery recognisable."""

    message_id: str
    event_type: str
    payload: dict
    attempts: int = 1
    #: Stream entry id, set by the Redis adapter when the message is delivered.
    entry_id: str | None = None

    @classmethod
    def from_json(cls, raw: str | bytes) -> Message:
        data = json.loads(raw)
        for key in ("message_id", "event_type", "payload"):
            if key not in data:
                raise ValueError(f"queue message lacks {key!r}: {raw!r}")
        attempts = data.get("attempts", 1)
        try:
            attempts = max(1, int(attempts))
        except (TypeError, ValueError):
            attempts = 1
        return cls(
            message_id=str(data["message_id"]),
            event_type=data["event_type"],
            payload=data["payload"],
            attempts=attempts,
        )

    def to_json(self) -> str:
        return json.dumps(
            {
                "message_id": self.message_id,
                "event_type": self.event_type,
                "payload": self.payload,
                "attempts": self.attempts,
            },
            ensure_ascii=False,
        )

    def redelivered(self) -> Message:
        return Message(
            message_id=self.message_id,
            event_type=self.event_type,
            payload=self.payload,
            attempts=self.attempts + 1,
        )


class Queue(Protocol):
    def pop(self) -> Message | None: ...

    def ack(self, message: Message) -> None: ...

    def nack(self, message: Message) -> None: ...


@dataclass
class InMemoryQueue:
    """A FIFO used by the tests and by the self-contained demo."""

    messages: list[Message] = field(default_factory=list)
    acked: list[str] = field(default_factory=list)
    nacked: list[str] = field(default_factory=list)

    def push(self, message: Message) -> None:
        self.messages.append(message)

    def pop(self) -> Message | None:
        return self.messages.pop(0) if self.messages else None

    def ack(self, message: Message) -> None:
        self.acked.append(message.message_id)

    def nack(self, message: Message) -> None:
        self.nacked.append(message.message_id)
        self.messages.append(message.redelivered())

    def __len__(self) -> int:
        return len(self.messages)


class RedisQueue:
    """Production adapter (one stream per organisation, consumer group, dead letter).

    Keys
        stream   ``clawhunt:waitlist:{org_id}``        (XADD / XREADGROUP)
        group    ``waitlist-worker``                     (consumer group, at-least-once)
        dead     ``clawhunt:waitlist:{org_id}:dead``     (messages that exhausted their attempts)

    A message delivered to a consumer that dies is still in the group's pending
    list; ``pop()`` claims it back with ``XAUTOCLAIM`` once it has been idle for
    ``WAITLIST_VISIBILITY_TIMEOUT_SECONDS``.
    """

    def __init__(
        self,
        client,
        org_id: str,
        group: str = "waitlist-worker",
        consumer: str = "worker-1",
        *,
        max_attempts: int | None = None,
        visibility_timeout_ms: int | None = None,
        block_ms: int = 2000,
    ) -> None:
        self.client = client
        self.org_id = org_id
        self.stream = f"clawhunt:waitlist:{org_id}"
        self.dead_stream = f"{self.stream}{DEAD_LETTER_SUFFIX}"
        self.group = group
        self.consumer = consumer
        self.max_attempts = env_max_attempts() if max_attempts is None else max_attempts
        self.visibility_timeout_ms = (
            env_visibility_timeout() * 1000 if visibility_timeout_ms is None else visibility_timeout_ms
        )
        self.block_ms = block_ms
        self._group_ready = False

    # -- group -----------------------------------------------------------
    def ensure_group(self) -> None:
        """Create the consumer group (and the stream) once per process."""
        if self._group_ready:
            return
        try:
            self.client.xgroup_create(self.stream, self.group, id="0", mkstream=True)
            log.info("consumer group %s created on %s", self.group, self.stream)
        except Exception as exc:  # BUSYGROUP: another worker won the race
            if "BUSYGROUP" not in str(exc):
                raise
        self._group_ready = True

    # -- delivery --------------------------------------------------------
    def pop(self) -> Message | None:  # pragma: no cover - needs a Redis server
        self.ensure_group()
        entries = self.client.xreadgroup(self.group, self.consumer, {self.stream: ">"}, count=1, block=self.block_ms)
        if not entries:
            return self.claim_stale()
        _stream, messages = entries[0]
        if not messages:
            return self.claim_stale()
        entry_id, fields = messages[0]
        return self._message_from_entry(entry_id, fields)

    def claim_stale(self) -> Message | None:  # pragma: no cover - needs a Redis server
        """Take back a message another consumer received but never acknowledged."""
        try:
            claimed = self.client.xautoclaim(
                self.stream,
                self.group,
                self.consumer,
                min_idle_time=self.visibility_timeout_ms,
                start_id="0-0",
                count=1,
            )
        except Exception as exc:  # older server/client without XAUTOCLAIM
            log.warning("XAUTOCLAIM unavailable on %s: %s", self.stream, exc)
            return None
        entries = claimed[1] if claimed else []
        if not entries:
            return None
        entry_id, fields = entries[0]
        log.warning("claimed stale message %s from %s", entry_id, self.stream)
        return self._message_from_entry(entry_id, fields)

    @staticmethod
    def _message_from_entry(entry_id: str, fields: dict) -> Message:
        message = Message.from_json(fields["body"])
        message.entry_id = entry_id
        return message

    def ack(self, message: Message) -> None:  # pragma: no cover - needs a Redis server
        if message.entry_id is None:
            log.warning("ack without an entry id for message %s; nothing to XACK", message.message_id)
            return
        self.client.xack(self.stream, self.group, message.entry_id)

    def nack(self, message: Message) -> None:  # pragma: no cover - needs a Redis server
        """Acknowledge the failed delivery and either requeue it or dead-letter it."""
        self.ack(message)
        if message.attempts >= self.max_attempts:
            self.client.xadd(self.dead_stream, {"body": message.to_json()})
            log.error(
                "message %s (%s) failed %d times; moved to %s",
                message.message_id,
                message.event_type,
                message.attempts,
                self.dead_stream,
            )
            return
        self.client.xadd(self.stream, {"body": message.redelivered().to_json()})


def redis_client_from_url(url: str):
    """Build a Redis client. The driver import lives here, in the adapter."""
    import redis

    return redis.Redis.from_url(url, decode_responses=True)
