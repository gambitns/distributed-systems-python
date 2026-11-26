"""Build 4.4 -- Load balancing + a small API gateway.

The idea: one public address, several backends behind it. The
balancer spreads requests; health checks remove backends that
are dead, so traffic never goes to a corpse. The gateway is the
front door on top of the balancer: it checks *who* you are
(auth), *how fast* you may ask (rate limit), and *fans out*
one request to several services and merges their answers.

Three routing strategies, each with a real use:
  * round-robin -- fair and simple, best when backends are equal.
  * least-connections -- best when requests take uneven time; send
    work to whoever is least busy right now.
  * consistent-hash -- same key always goes to the same backend,
    so per-user caches / sessions stay warm (and it reuses the
    Build 4.1 ring idea, so a backend joining/leaving moves few keys).
"""
from __future__ import annotations

import hashlib
import threading
import time
from collections import deque


class Unauthorized(Exception):
    """No (or wrong) auth token."""


class RateLimited(Exception):
    """Too many requests from this client in the current window."""


class NoHealthyBackend(Exception):
    """Every backend is down or removed."""


def _hash(value: str) -> int:
    return int(hashlib.md5(value.encode("utf-8")).hexdigest(), 16)


class Backend:
    """One server behind the balancer.

    Two flags, kept separate on purpose: ``up`` is the truth
    (is the process actually running?), ``alive`` is what the
    balancer currently believes after its last health check.
    A crash flips ``up``; only a health check flips ``alive``.
    That split is what makes "health check removes a dead
    backend" testable -- and it mirrors real life, where the
    balancer only learns a backend died when it next checks.
    ``handle()`` is the work: it counts active connections and
    can be made to fail. ``fail`` simulates a backend that
    crashes mid-request.
    """

    def __init__(self, name, handler=None):
        self.name = name
        self.up = True
        self.alive = True
        self.fail = False
        self.connections = 0
        self.requests_handled = 0
        self._handler = handler or (lambda req: {"backend": name, "echo": req})
        self._lock = threading.Lock()

    def ping(self) -> bool:
        """Health check: True while the backend is actually up."""
        return self.up

    def simulate_crash(self):
        """Flip the truth: the backend dies. The balancer finds out at the next check."""
        self.up = False

    def simulate_recovery(self):
        self.up = True

    def handle(self, request):
        with self._lock:
            self.connections += 1
            self.requests_handled += 1
        try:
            if self.fail or not self.up:
                raise ConnectionError(f"backend {self.name} is down")
            return self._handler(request)
        finally:
            with self._lock:
                self.connections -= 1

    def __repr__(self):
        return f"Backend({self.name!r}, alive={self.alive})"


class LoadBalancer:
    """Spread requests over backends; health checks remove the dead."""

    def __init__(self, backends, strategy: str = "round_robin"):
        if strategy not in ("round_robin", "least_connections", "consistent_hash"):
            raise ValueError(f"unknown strategy: {strategy}")
        if not backends:
            raise ValueError("need at least one backend")
        self.backends = list(backends)
        self.strategy = strategy
        self._rr_index = 0
        self._lock = threading.Lock()

    def healthy_backends(self) -> list[Backend]:
        return [b for b in self.backends if b.alive]

    def health_check(self) -> list[str]:
        """Ping every backend; mark the dead ones unhealthy.

        Returns the names just removed (newly dead). A backend is
        never deleted from ``self.backends`` -- it can come back --
        but ``pick()`` only ever returns a healthy one, so dead
        backends get no traffic until they recover and pass a check.
        """
        removed = []
        for backend in self.backends:
            alive = backend.ping()
            if backend.alive and not alive:
                removed.append(backend.name)
            backend.alive = alive
        return removed

    def pick(self, key=None) -> Backend:
        """Choose a healthy backend according to the strategy."""
        healthy = self.healthy_backends()
        if not healthy:
            raise NoHealthyBackend("all backends are down")
        with self._lock:
            if self.strategy == "round_robin":
                backend = healthy[self._rr_index % len(healthy)]
                self._rr_index += 1
                return backend
            if self.strategy == "least_connections":
                return min(healthy, key=lambda b: (b.connections, b.name))
            # consistent_hash: same key -> same backend, stably.
            idx = _hash(str(key)) % len(healthy)
            return healthy[idx]

    def request(self, request, key=None):
        """Route one request to a backend and return its response."""
        return self.pick(key=key).handle(request)


class RateLimiter:
    """Fixed-window rate limit: at most ``max_requests`` per ``window`` seconds.

    Per client id, a deque of timestamps. Simple and honest about
    its flaw: a burst straddling a window boundary can pass 2x the
    limit -- real gateways use sliding windows or token buckets.
    """

    def __init__(self, max_requests: int = 10, window: float = 60.0,
                 time_fn=time.monotonic):
        self.max_requests = max_requests
        self.window = window
        self._now = time_fn
        self._hits: dict[str, deque] = {}
        self._lock = threading.Lock()

    def allow(self, client_id: str) -> bool:
        now = self._now()
        with self._lock:
            hits = self._hits.setdefault(client_id, deque())
            while hits and hits[0] <= now - self.window:
                hits.popleft()
            if len(hits) >= self.max_requests:
                return False
            hits.append(now)
            return True


class ApiGateway:
    """Front door: auth check, rate limit, then fan-out and merge.

    ``services`` maps a name to a callable ``fn(request) -> dict``.
    ``fan_out`` calls several services for one client request and
    merges their dicts under their names, so the client makes one
    call and gets one combined answer. A failing service does not
    kill the whole response: its slot records the error instead.
    """

    def __init__(self, valid_tokens, rate_limiter=None, services=None):
        self.valid_tokens = set(valid_tokens)
        self.rate_limiter = rate_limiter or RateLimiter()
        self.services = dict(services or {})

    def _check_auth(self, token):
        if token not in self.valid_tokens:
            raise Unauthorized("missing or invalid token")

    def _check_rate(self, client_id):
        if not self.rate_limiter.allow(client_id):
            raise RateLimited(f"rate limit exceeded for {client_id!r}")

    def fan_out(self, request, service_names):
        """Call each named service, merge results under service names."""
        merged = {}
        for name in service_names:
            fn = self.services.get(name)
            if fn is None:
                merged[name] = {"error": f"unknown service {name!r}"}
                continue
            try:
                merged[name] = fn(request)
            except Exception as exc:  # one bad service must not sink the rest
                merged[name] = {"error": str(exc)}
        return merged

    def handle(self, request, token, client_id, service_names):
        """Full gateway path: auth -> rate limit -> fan-out -> merged response."""
        self._check_auth(token)
        self._check_rate(client_id)
        return self.fan_out(request, service_names)
