"""The Redis adapter against a real stream implementation (fakeredis).

These are the checks the SQLite suite would otherwise miss: ``XACK`` must be given
the stream entry id, a failed message must be redelivered with an incremented
attempt counter, and a message that never succeeds must leave the main stream.
"""

from __future__ import annotations

import json

import pytest

from app.waitlist.queue import RedisQueue

fakeredis = pytest.importorskip("fakeredis")

ORG = "11111111-1111-4111-8111-111111111111"


def make_queue(client, consumer: str = "c1", **kwargs) -> RedisQueue:
    return RedisQueue(client, ORG, consumer=consumer, block_ms=10, **kwargs)


def push(client, queue: RedisQueue, message_id: str = "m-1", attempts: int = 1) -> str:
    body = json.dumps(
        {
            "message_id": message_id,
            "event_type": "signup.cancelled",
            "payload": {"event_id": ORG, "released_seat": True},
            "attempts": attempts,
        }
    )
    return client.xadd(queue.stream, {"body": body})


@pytest.fixture()
def client():
    return fakeredis.FakeRedis(decode_responses=True)


def test_pop_returns_the_stream_entry_id(client):
    queue = make_queue(client)
    entry_id = push(client, queue)

    message = queue.pop()

    assert message is not None
    assert message.message_id == "m-1"
    assert message.entry_id == entry_id


def test_ack_clears_the_pending_entry_with_the_entry_id(client):
    queue = make_queue(client)
    push(client, queue)

    message = queue.pop()
    assert message is not None
    queue.ack(message)

    pending = client.xpending(queue.stream, queue.group)
    assert pending["pending"] == 0


def test_nack_requeues_with_the_next_attempt(client):
    queue = make_queue(client, max_attempts=3)
    push(client, queue)

    first = queue.pop()
    assert first is not None
    queue.nack(first)

    second = queue.pop()
    assert second is not None
    assert second.message_id == first.message_id
    assert second.attempts == 2
    assert client.xlen(queue.dead_stream) == 0


def test_a_message_that_exhausts_its_attempts_goes_to_the_dead_letter_stream(client):
    queue = make_queue(client, max_attempts=2)
    push(client, queue)

    first = queue.pop()
    assert first is not None
    queue.nack(first)

    second = queue.pop()
    assert second is not None and second.attempts == 2
    queue.nack(second)

    assert client.xlen(queue.dead_stream) == 1
    assert queue.pop() is None
    dead = client.xrange(queue.dead_stream)[0][1]["body"]
    assert json.loads(dead)["message_id"] == "m-1"


def test_a_message_of_a_dead_consumer_is_claimed_after_the_visibility_timeout(client):
    dead_worker = make_queue(client, consumer="dead", visibility_timeout_ms=0)
    push(client, dead_worker)
    taken = dead_worker.pop()
    assert taken is not None                      # delivered, never acknowledged

    survivor = make_queue(client, consumer="alive", visibility_timeout_ms=0)
    claimed = survivor.pop()

    assert claimed is not None
    assert claimed.message_id == taken.message_id
    survivor.ack(claimed)
    assert client.xpending(dead_worker.stream, dead_worker.group)["pending"] == 0


def test_the_group_is_created_once_and_a_second_worker_does_not_fail(client):
    first = make_queue(client, consumer="a")
    second = make_queue(client, consumer="b")

    first.ensure_group()
    second.ensure_group()                         # BUSYGROUP is swallowed

    push(client, first)
    assert first.pop() is not None
    assert second.pop() is None


def test_ack_without_an_entry_id_does_not_touch_the_stream(client):
    queue = make_queue(client)
    from app.waitlist.queue import Message

    queue.ack(Message("m-x", "signup.cancelled", {"event_id": ORG}))
    assert client.xlen(queue.stream) == 0
