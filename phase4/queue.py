"""Build 4.3 -- Message queue: producers, competing consumers, acks, backpressure.

The idea: a producer and a consumer should not have to be alive
at the same time, or run at the same speed. The queue sits between
them and absorbs the difference -- but only up to a point.

Three mechanisms, each solving one failure:
  * Acknowledgements: a consumer takes a message *invisibly* for a
    while (visibility timeout). If it acks in time, the message is
    gone for good. If it crashes or is too slow, the message
    becomes visible again and another consumer redelivers it.
    At-least-once delivery: a message may be delivered twice, so
    consumers must be idempotent.
  * Competing consumers: many workers pull from the same queue;
    each message goes to exactly one worker at a time.
  * Bounded buffer + backpressure: the queue has a max size. When
    full, a producer must slow down (block / wait / shed load)
    instead of the queue growing until the process dies of
    out-of-memory. A queue that accepts everything is not
    resilient -- it is a memory leak with a nicer name.
"""
from __future__ import annotations

import itertools
import threading
import time
from collections import deque


class QueueFull(Exception):
    """Raised (or returned as False) when a bounded queue cannot take a message."""


class Message:
    """One queued item. ``attempts`` counts deliveries (redelivery is visible)."""

    def __init__(self, msg_id, body):
        self.id = msg_id
        self.body = body
        self.attempts = 0

    def __repr__(self):
        return f"Message(id={self.id!r}, body={self.body!r}, attempts={self.attempts})"


class MessageQueue:
    """Thread-safe bounded queue with ack / redelivery and backpressure.

    ``max_size`` bounds memory. ``visibility_timeout`` is how long
    a consumer has to ack before the message is redelivered.
    ``time_fn`` is injectable (default ``time.monotonic``) so tests
    can use short timeouts without long sleeps.
    """

    def __init__(self, max_size: int = 100, visibility_timeout: float = 30.0,
                 time_fn=time.monotonic):
        if max_size <= 0:
            raise ValueError("max_size must be > 0")
        self.max_size = max_size
        self.visibility_timeout = visibility_timeout
        self._now = time_fn
        self._ready: deque[Message] = deque()
        self._inflight: dict[object, tuple[Message, float]] = {}
        self._ids = itertools.count(1)
        self._cond = threading.Condition(threading.Lock())
        self.published = 0
        self.delivered = 0
        self.redelivered = 0
        self.acked = 0

    # -- internal ------------------------------------------------------
    def _requeue_expired(self):
        """Return timed-out in-flight messages to the ready queue."""
        now = self._now()
        expired = [mid for mid, (_, deadline) in self._inflight.items()
                   if deadline <= now]
        for mid in expired:
            msg, _ = self._inflight.pop(mid)
            self.redelivered += 1
            self._ready.appendleft(msg)  # redelivered first: it is oldest
        if expired:
            self._cond.notify_all()

    def _total(self):
        return len(self._ready) + len(self._inflight)

    # -- producer ------------------------------------------------------
    def publish(self, body, timeout: float = 0) -> Message | None:
        """Publish a message, applying backpressure when full.

        ``timeout=0`` (default): return ``None`` immediately if full
        -- the producer sheds load instead of blocking. ``timeout>0``:
        wait up to that long for space, then return ``None`` if still
        full. Never grows past ``max_size``: that is the point.
        Returns the Message, or None when backpressure refused it.
        """
        deadline = self._now() + timeout if timeout else None
        with self._cond:
            while self._total() >= self.max_size:
                if deadline is None:
                    return None
                remaining = deadline - self._now()
                if remaining <= 0:
                    return None
                self._cond.wait(timeout=remaining)
            msg = Message(next(self._ids), body)
            self._ready.append(msg)
            self.published += 1
            self._cond.notify_all()
            return msg

    def publish_or_raise(self, body, timeout: float = 0) -> Message:
        """Like publish(), but raises QueueFull instead of returning None."""
        msg = self.publish(body, timeout=timeout)
        if msg is None:
            raise QueueFull(f"queue full (max_size={self.max_size})")
        return msg

    # -- consumer ------------------------------------------------------
    def consume(self, timeout: float | None = None) -> Message | None:
        """Take one message (competing consumers each get different ones).

        The message becomes invisible until ``visibility_timeout``
        elapses. Returns None on timeout with no message available.
        """
        deadline = self._now() + timeout if timeout is not None else None
        with self._cond:
            while True:
                self._requeue_expired()
                if self._ready:
                    msg = self._ready.popleft()
                    msg.attempts += 1
                    self._inflight[msg.id] = (msg, self._now() + self.visibility_timeout)
                    self.delivered += 1
                    return msg
                if deadline is None:
                    return None
                remaining = deadline - self._now()
                if remaining <= 0:
                    return None
                self._cond.wait(timeout=remaining)

    def ack(self, msg_id) -> bool:
        """Confirm processing: the message is deleted for good."""
        with self._cond:
            if msg_id in self._inflight:
                del self._inflight[msg_id]
                self.acked += 1
                self._cond.notify_all()  # frees space for blocked producers
                return True
            return False

    def nack(self, msg_id) -> bool:
        """Reject a message: make it visible again immediately."""
        with self._cond:
            item = self._inflight.pop(msg_id, None)
            if item is None:
                return False
            msg, _ = item
            self.redelivered += 1
            self._ready.appendleft(msg)
            self._cond.notify_all()
            return True

    def requeue_expired(self) -> int:
        """Public redelivery sweep; returns how many messages were requeued."""
        with self._cond:
            before = self.redelivered
            self._requeue_expired()
            return self.redelivered - before

    # -- inspection ----------------------------------------------------
    def qsize(self) -> int:
        with self._cond:
            self._requeue_expired()
            return len(self._ready)

    def inflight_count(self) -> int:
        with self._cond:
            return len(self._inflight)

    def stats(self) -> dict:
        return {"published": self.published, "delivered": self.delivered,
                "acked": self.acked, "redelivered": self.redelivered,
                "ready": self.qsize(), "inflight": self.inflight_count()}
