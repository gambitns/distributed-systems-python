"""Phase 6 — Trust: token-checked RPC + a leased job scheduler.

Two kinds of trust, both small enough to read in one sitting:

1. Token-checked RPC. Every call between nodes must carry a valid
   token; a missing or wrong token is rejected before the handler
   ever runs. This is the teaching stand-in for mutual TLS +
   service identity: the shape (authenticate first, then dispatch)
   is the same, the cryptography is deliberately not here — TLS is
   out of scope for this teaching code, named as a next step in the
   README. Never ship a shared static token like this one to
   production; it exists so the *check* is visible.
2. A distributed job scheduler with leases. A job (say, "send the
   nightly report") must never run twice at once, even if two
   schedulers are alive, or the scheduler restarts mid-run. Each
   run first takes a lease on the job — an exclusive lock with an
   expiry — from a small lease store. The lease survives a restart
   because the store persists it to a JSON file in a directory
   passed in (``tmp_path`` in tests). That store is labelled what it
   is: a teaching stand-in for the Phase 5 coordination service
   (etcd / ZooKeeper / Consul), which would do the same job with
   consensus instead of a file. The expiry (TTL) is what saves you
   when a holder crashes without releasing: the lease eventually
   lapses and someone else may take over, instead of the job being
   stuck forever.
"""
import json
import os
import threading
import time
import uuid


class AuthError(Exception):
    """Missing or invalid token — the call never reaches its handler."""


# ------------------------------------------------------------------ RPC auth
class TokenStore:
    """Issues tokens and checks them. One token per principal."""

    def __init__(self):
        self._tokens = {}  # token -> principal

    def issue(self, principal):
        token = f"tok-{uuid.uuid4().hex[:16]}"
        self._tokens[token] = principal
        return token

    def validate(self, token):
        """Principal for a valid token, or None."""
        return self._tokens.get(token)

    def revoke(self, token):
        self._tokens.pop(token, None)


class RpcServer:
    """In-process RPC: handlers run only after the token checks out."""

    def __init__(self, token_store):
        self._tokens = token_store
        self._handlers = {}

    def register(self, method, handler):
        self._handlers[method] = handler

    def call(self, method, token=None, **kwargs):
        principal = self._tokens.validate(token) if token else None
        if principal is None:
            raise AuthError("missing or invalid token")
        handler = self._handlers.get(method)
        if handler is None:
            raise ValueError(f"unknown method {method!r}")
        return handler(principal=principal, **kwargs)


class RpcClient:
    """A client that always sends its token; it cannot forget to."""

    def __init__(self, server, token):
        self._server = server
        self._token = token

    def call(self, method, **kwargs):
        return self._server.call(method, token=self._token, **kwargs)


# ------------------------------------------------------------- lease store
class LeaseStore:
    """Persisted leases: {job: {owner, expires_at}} in one JSON file.

    Teaching stand-in for a Phase 5 coordination service. The file
    is written atomically (write temp file, then rename) so a crash
    mid-write cannot leave a half-written lease file behind.
    Expiry uses wall-clock time (``time.time()``), not monotonic
    time, precisely so a lease outlives a process restart.
    """

    def __init__(self, directory):
        self._dir = str(directory)
        os.makedirs(self._dir, exist_ok=True)
        self._path = os.path.join(self._dir, "leases.json")
        self._lock = threading.Lock()

    def _load(self):
        try:
            with open(self._path, encoding="utf-8") as fh:
                return json.load(fh)
        except (FileNotFoundError, json.JSONDecodeError):
            return {}

    def _save(self, leases):
        tmp = self._path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(leases, fh)
        os.replace(tmp, self._path)

    def acquire(self, job, owner, ttl_seconds):
        """Take the lease if free or expired. Returns True/False."""
        with self._lock:
            leases = self._load()
            now = time.time()
            current = leases.get(job)
            if current and current["expires_at"] > now:
                return False  # held by someone else, still live
            leases[job] = {"owner": owner,
                           "expires_at": now + ttl_seconds}
            self._save(leases)
            return True

    def release(self, job, owner):
        """Give the lease back; only the owner may release it."""
        with self._lock:
            leases = self._load()
            current = leases.get(job)
            if current and current["owner"] == owner:
                del leases[job]
                self._save(leases)
                return True
            return False

    def holder(self, job):
        """Current live holder of ``job``, or None."""
        leases = self._load()
        current = leases.get(job)
        if current and current["expires_at"] > time.time():
            return current["owner"]
        return None


# ------------------------------------------------------------ job scheduler
class JobScheduler:
    """Runs a job only while holding its lease — never twice at once.

    ``try_run(job, fn, ttl)`` returns True if the job ran, False if
    another scheduler (or a previous incarnation of this one) still
    holds a live lease. The lease is released after the job finishes;
    if this process crashes mid-run, the TTL lets someone else take
    over instead of the job being wedged forever.
    """

    def __init__(self, lease_store, owner=None):
        self.store = lease_store
        self.owner = owner or f"scheduler-{uuid.uuid4().hex[:8]}"

    def try_run(self, job, fn, ttl_seconds=30.0):
        if not self.store.acquire(job, self.owner, ttl_seconds):
            return False
        try:
            fn()
        finally:
            self.store.release(job, self.owner)
        return True
