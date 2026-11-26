"""Phase 6 — Resilience: retries, circuit breaker, bulkhead.

The idea in one sentence: a failure in one service should stay a
small, local failure instead of cascading into an outage.

* Retries with exponential backoff: wait longer after each failure
  (0.1s, 0.2s, 0.4s, ...) so a struggling service gets breathing
  room instead of a second flood of requests.
* Jitter: add randomness to that wait. Without it, a hundred clients
  that all failed at the same moment all retry at the same moment —
  a thundering herd that knocks the service over again.
* Circuit breaker: after N failures in a row, stop calling the
  service at all for a while (open), then let one probe through
  (half-open) to see if it recovered, instead of hammering it.
* Bulkhead: give each dependency its own small pool of slots, like
  watertight compartments in a ship. A slow dependency can fill its
  own pool, but it cannot steal every slot from the healthy ones.

Real-world use: retries + circuit breaker = any microservice client;
bulkhead = thread pools / connection pools per downstream service.
"""
import random
import threading
import time


# ---------------------------------------------------------------- retries
def retry_delays(n, base=0.1, jitter=False, rng=None):
    """Delays (seconds) before retries 1..n.

    No jitter: exactly ``base * 2**i`` — every client waits the same
    time, so they all retry together. With jitter ("full jitter"):
    a uniform random value in ``[0, base * 2**i]`` — the same average
    wait, but spread out, so retries land at different times.
    """
    rng = rng or random.Random()
    delays = []
    for i in range(n):
        cap = base * (2 ** i)
        delays.append(rng.uniform(0, cap) if jitter else cap)
    return delays


def retry(fn, max_attempts=3, base_delay=0.1, jitter=True,
          sleep=time.sleep, rng=None):
    """Call ``fn()``; on exception, retry up to ``max_attempts`` times.

    Returns the first success. Raises the last exception if every
    attempt fails. ``sleep`` and ``rng`` are injectable so tests can
    run instantly and deterministically — pass ``sleep=lambda s: None``.
    """
    last_error = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - retry any failure
            last_error = exc
            if attempt == max_attempts - 1:
                break
            delay = retry_delays(1, base_delay * (2 ** attempt),
                                 jitter=jitter, rng=rng)[0] \
                if jitter else base_delay * (2 ** attempt)
            sleep(delay)
    raise last_error


def simulate_retry_spike(n_clients=50, base=0.1, jitter=False, seed=7):
    """Simulate ``n_clients`` failing at t=0 and retrying once.

    Returns the list of retry times (seconds after the failure).
    Used by the tests to show the herd: without jitter every client
    retries at exactly the same instant; with jitter they spread out.
    """
    rng = random.Random(seed)
    return [retry_delays(1, base, jitter=jitter, rng=rng)[0]
            for _ in range(n_clients)]


# --------------------------------------------------------- circuit breaker
class CircuitOpenError(Exception):
    """Raised when the breaker is open and calls are refused outright."""


class CircuitBreaker:
    """Closed -> open after N failures; open -> half-open after a pause.

    * closed: calls pass through; failures count, successes reset it.
    * open: calls fail fast with CircuitOpenError — no call is made.
    * half-open: one probe call is allowed. Success closes the breaker;
      failure re-opens it for another recovery period.

    ``clock`` defaults to ``time.monotonic``; tests pass a fake clock
    so they never have to sleep for real.
    """

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half-open"

    def __init__(self, failure_threshold=3, recovery_timeout=1.0,
                 clock=None):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self._clock = clock or time.monotonic
        self.state = self.CLOSED
        self.failures = 0
        self._opened_at = None

    def call(self, fn):
        now = self._clock()
        if self.state == self.OPEN:
            if now - self._opened_at < self.recovery_timeout:
                raise CircuitOpenError(
                    "circuit open: refusing call without trying")
            self.state = self.HALF_OPEN  # timeout passed: allow a probe
        try:
            result = fn()
        except Exception:
            self.failures += 1
            if self.state == self.HALF_OPEN or \
                    self.failures >= self.failure_threshold:
                self.state = self.OPEN
                self._opened_at = self._clock()
            raise
        # Success: a half-open probe proves recovery; a closed call
        # just clears the failure count.
        self.failures = 0
        self.state = self.CLOSED
        return result


# ---------------------------------------------------------------- bulkhead
class BulkheadFullError(Exception):
    """Raised when a dependency's pool is full — fail fast, don't queue."""


class Bulkhead:
    """One small, isolated slot pool per dependency.

    ``limits`` maps dependency name -> max concurrent calls, e.g.
    ``{"slow-db": 2, "fast-cache": 10}``. A call to a full pool is
    rejected immediately; it never waits and never borrows slots
    from another dependency's pool.
    """

    def __init__(self, limits):
        self._limits = dict(limits)
        self._semaphores = {name: threading.Semaphore(n)
                            for name, n in self._limits.items()}

    def available(self, name):
        """Free slots for ``name`` (best effort; for teaching/tests)."""
        sem = self._semaphores[name]
        # Semaphore has no public "free" count; track it via _value,
        # which CPython exposes. Only used for reporting, not control.
        return sem._value  # noqa: SLF001 - teaching introspection

    def run(self, name, fn):
        """Run ``fn()`` in ``name``'s pool, or raise BulkheadFullError."""
        sem = self._semaphores[name]
        if not sem.acquire(blocking=False):
            raise BulkheadFullError(f"bulkhead full for {name!r}")
        try:
            return fn()
        finally:
            sem.release()

    def hold(self, name):
        """Context manager holding one slot (for tests / slow calls).

        Usage: ``with bulkhead.hold("slow-db"): ...``
        """
        return _BulkheadSlot(self, name)


class _BulkheadSlot:
    def __init__(self, bulkhead, name):
        self._bulkhead = bulkhead
        self._name = name

    def __enter__(self):
        sem = self._bulkhead._semaphores[self._name]  # noqa: SLF001
        if not sem.acquire(blocking=False):
            raise BulkheadFullError(
                f"bulkhead full for {self._name!r}")
        return self

    def __exit__(self, *exc):
        self._bulkhead._semaphores[self._name].release()  # noqa: SLF001
        return False
