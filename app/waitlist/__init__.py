"""Promotion of waiting members into freed seats, with tickets and emitted events."""

from .config import ConfigError, cutoff_minutes, scan_interval_seconds
from .locking import EventNotFound, locked_event
from .models import Base, Event, OutboxEvent, ProcessedMessage, Signup, Ticket
from .promotion import (
    EVENT_CAPACITY_INCREASED,
    EVENT_SIGNUP_CANCELLED,
    EVENT_SIGNUP_PROMOTED,
    EVENT_WAITLIST_EXPIRED,
    PromotionResult,
    available_seats,
    confirmed_count,
    promote_for_event,
    waitlist,
)
from .queue import InMemoryQueue, Message, Queue, RedisQueue
from .scheduler import candidate_events, scan_and_promote
from .worker import HandlerResult, UnsupportedMessage, handle_message, run_once

__all__ = [
    "EVENT_CAPACITY_INCREASED",
    "EVENT_SIGNUP_CANCELLED",
    "EVENT_SIGNUP_PROMOTED",
    "EVENT_WAITLIST_EXPIRED",
    "Base",
    "ConfigError",
    "Event",
    "EventNotFound",
    "HandlerResult",
    "InMemoryQueue",
    "Message",
    "OutboxEvent",
    "ProcessedMessage",
    "PromotionResult",
    "Queue",
    "RedisQueue",
    "Signup",
    "Ticket",
    "UnsupportedMessage",
    "available_seats",
    "candidate_events",
    "confirmed_count",
    "cutoff_minutes",
    "handle_message",
    "locked_event",
    "promote_for_event",
    "run_once",
    "scan_and_promote",
    "scan_interval_seconds",
    "waitlist",
]
