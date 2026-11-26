"""Build 4.2 -- Cache in front of a slow store: TTL, hand-rolled LRU, stampede.

The honest rule, stated up front: decide what stale means before you cache.
A cache does not remove the question "how old may this answer be?" -- it
just makes you answer it implicitly, with a TTL you picked while not
thinking about it. Every choice below (TTL, early refresh,
stale-while-revalidate) is a different answer to "how stale is
acceptable?", and you must pick it per key, on purpose, before the
cache goes live.

TTL = time to live: after it, the entry is expired and the next
reader must go to the store. LRU = least recently used: when the
cache is full, evict the entry nobody has touched for longest.
Both are implemented here by hand (doubly-linked list + dict)
so you can see the moving parts instead of trusting OrderedDict.

The stampede (thundering herd): a hot key expires, 20 threads
arrive at once, all miss, all hit the slow store at once -- the
cache that was protecting the store now *causes* the overload.
Three fixes, each a different staleness trade-off:
  1. single-flight (locking): only one thread loads, the rest wait.
  2. early refresh: reload shortly *before* expiry, so nobody sees a miss.
  3. stale-while-revalidate: serve the stale value immediately and
     refresh in the background; only one thread refreshes.
"""
from __future__ import annotations

import threading
import time


class SlowStore:
    """A pretend database: correct, slow, and it counts its hits.

    ``latency`` (seconds) is a small sleep that widens the race
    window so a stampede is actually visible in a test instead
    of being hidden by thread scheduling luck.
    """

    def __init__(self, data=None, latency: float = 0.005):
        self._data = dict(data or {})
        self.latency = latency
        self.hits = 0
        self._lock = threading.Lock()

    def get(self, key):
        with self._lock:
            self.hits += 1
        if self.latency:
            time.sleep(self.latency)
        return self._data.get(key)

    def set(self, key, value):
        self._data[key] = value

    def reset_hits(self):
        with self._lock:
            self.hits = 0


class _Node:
    """One entry in the hand-rolled LRU doubly-linked list."""
    __slots__ = ("key", "value", "expires_at", "prev", "next")

    def __init__(self, key, value, expires_at):
        self.key = key
        self.value = value
        self.expires_at = expires_at
        self.prev = None
        self.next = None


class LRUCache:
    """Fixed-capacity cache with TTL and hand-rolled LRU eviction.

    Layout: a dict ``key -> _Node`` for O(1) lookup, plus a
    doubly-linked list ordered most-recently-used first. A hit
    moves the node to the head; an insert at capacity evicts the
    tail (least recently used). No ``OrderedDict`` -- the list is
    the lesson.
    """

    def __init__(self, store, capacity: int = 100, default_ttl: float = 60.0,
                 time_fn=time.monotonic):
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self.store = store
        self.capacity = capacity
        self.default_ttl = default_ttl
        self._now = time_fn
        self._entries: dict[str, _Node] = {}
        # Sentinel head (MRU side) and tail (LRU side).
        self._head = _Node(None, None, 0)
        self._tail = _Node(None, None, 0)
        self._head.next = self._tail
        self._tail.prev = self._head
        self._lock = threading.RLock()
        self._key_locks: dict[str, threading.Lock] = {}
        self._key_locks_guard = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0

    # -- linked-list helpers (caller must hold self._lock) -------------
    def _remove(self, node):
        node.prev.next = node.next
        node.next.prev = node.prev

    def _add_to_head(self, node):
        node.next = self._head.next
        node.prev = self._head
        self._head.next.prev = node
        self._head.next = node

    def _move_to_head(self, node):
        self._remove(node)
        self._add_to_head(node)

    def _evict_lru(self):
        lru = self._tail.prev
        if lru is self._head:
            return
        self._remove(lru)
        del self._entries[lru.key]
        self.evictions += 1

    def _key_lock(self, key):
        with self._key_locks_guard:
            return self._key_locks.setdefault(key, threading.Lock())

    # -- core ----------------------------------------------------------
    def _get_fresh(self, key):
        """Return the node if present and unexpired, else None (lock held)."""
        node = self._entries.get(key)
        if node is None:
            return None
        if node.expires_at <= self._now():
            self._remove(node)
            del self._entries[key]
            return None
        return node

    def _load(self, key, ttl=None):
        """Fetch from the store and insert (lock held). Returns value or None."""
        value = self.store.get(key)
        if value is None:
            return None
        expires = self._now() + (self.default_ttl if ttl is None else ttl)
        if key in self._entries:  # refresh: drop the old node first
            self._remove(self._entries[key])
        node = _Node(key, value, expires)
        self._entries[key] = node
        self._add_to_head(node)
        if len(self._entries) > self.capacity:
            self._evict_lru()
        return value

    def get(self, key, ttl=None):
        """Naive path: miss -> load from store. Stampedes under load."""
        with self._lock:
            node = self._get_fresh(key)
            if node is not None:
                self.hits += 1
                self._move_to_head(node)
                return node.value
            self.misses += 1
        # Load OUTSIDE the big lock, with no re-check afterwards.
        # Every concurrent caller for *this* key does the same:
        # they all miss, they all hit the store. That is the stampede.
        # (The single-flight fix wraps this whole method in a
        # per-key lock, so the second caller finds a fresh entry.)
        value = self.store.get(key)
        if value is None:
            return None
        with self._lock:
            expires = self._now() + (self.default_ttl if ttl is None else ttl)
            node = _Node(key, value, expires)
            # A racing thread may have inserted the same key already;
            # overwriting it with the same value is harmless.
            if key in self._entries:
                self._remove(self._entries[key])
            self._entries[key] = node
            self._add_to_head(node)
            if len(self._entries) > self.capacity:
                self._evict_lru()
        return value

    def get_single_flight(self, key, ttl=None):
        """Fix 1 -- locking: one thread loads, the rest wait, then share it.

        Cost: waiters block for one store round-trip. Correctness:
        exactly one store hit per expiry, no stale data served.
        """
        lock = self._key_lock(key)
        with lock:
            return self.get(key, ttl=ttl)

    def get_early_refresh(self, key, refresh_before: float = 5.0, ttl=None):
        """Fix 2 -- early refresh: reload before expiry, so no miss happens.

        If the entry is still fresh but will expire within
        ``refresh_before`` seconds, the first thread to notice
        reloads it (others, arriving while it refreshes, get the
        old-but-still-valid value). If it is already expired, this
        behaves like single-flight. Cost: extra store hits for keys
        that might never be read again; pick ``refresh_before``
        smaller than the TTL.
        """
        with self._lock:
            node = self._entries.get(key)
            if node is not None and node.expires_at > self._now():
                remaining = node.expires_at - self._now()
                if remaining > refresh_before:
                    self.hits += 1
                    self._move_to_head(node)
                    return node.value
                # Near expiry: only one thread refreshes.
                lock = self._key_lock(key)
                if not lock.acquire(blocking=False):
                    self.hits += 1
                    self._move_to_head(node)
                    return node.value
                try:
                    # Re-check after acquiring: another thread may
                    # have refreshed it already.
                    node = self._entries.get(key)
                    if node is not None and node.expires_at - self._now() > refresh_before:
                        self.hits += 1
                        self._move_to_head(node)
                        return node.value
                    self.misses += 1
                    return self._load(key, ttl)
                finally:
                    lock.release()
        return self.get_single_flight(key, ttl=ttl)

    def get_stale_while_revalidate(self, key, stale_ttl: float = 30.0, ttl=None):
        """Fix 3 -- stale-while-revalidate: serve stale now, refresh once.

        If the entry expired less than ``stale_ttl`` ago, return the
        stale value immediately and let exactly one thread refresh
        it (others keep serving stale). Cost: readers knowingly get
        old data -- which is why you must decide what stale means
        *before* you cache. If the entry is older than the stale
        window, fall back to single-flight.
        """
        with self._lock:
            node = self._entries.get(key)
            if node is not None and node.expires_at > self._now():
                self.hits += 1
                self._move_to_head(node)
                return node.value
            if node is not None and self._now() - node.expires_at <= stale_ttl:
                stale_value = node.value
                lock = self._key_lock(key)
                if lock.acquire(blocking=False):
                    try:
                        # Only the refreshing thread hits the store.
                        # Remove the stale node first so _load inserts fresh.
                        self._remove(node)
                        del self._entries[key]
                        self._load(key, ttl)
                    finally:
                        lock.release()
                return stale_value
        return self.get_single_flight(key, ttl=ttl)

    def put(self, key, value, ttl=None):
        """Insert/overwrite directly (write-through to the cache only)."""
        with self._lock:
            if key in self._entries:
                self._remove(self._entries[key])
            expires = self._now() + (self.default_ttl if ttl is None else ttl)
            node = _Node(key, value, expires)
            self._entries[key] = node
            self._add_to_head(node)
            if len(self._entries) > self.capacity:
                self._evict_lru()

    def invalidate(self, key):
        with self._lock:
            node = self._entries.pop(key, None)
            if node is not None:
                self._remove(node)
                return True
            return False

    def __len__(self):
        with self._lock:
            return len(self._entries)

    def keys_mru_first(self):
        """Keys ordered most-recently-used first (for inspection/tests)."""
        with self._lock:
            out, node = [], self._head.next
            while node is not self._tail:
                out.append(node.key)
                node = node.next
            return out

    def stats(self):
        return {"hits": self.hits, "misses": self.misses,
                "evictions": self.evictions, "size": len(self),
                "store_hits": self.store.hits}


def simulate_concurrent_gets(cache, method_name, key, n_threads: int = 20, **kwargs):
    """Expire ``key`` (or leave it near expiry), then hit it from N threads.

    Returns the number of store hits caused by the burst. Used to
    *show* the stampede (naive ``get``) and to *prove* each fix.
    Callers set the cache up first (put the key, then wait / use a
    short TTL so it is expired or near expiry when the burst runs).
    Extra ``kwargs`` are passed to the method -- e.g. a
    ``refresh_before`` smaller than the TTL for early refresh.
    """
    method = getattr(cache, method_name)
    cache.store.reset_hits()
    barrier = threading.Barrier(n_threads)
    results = []

    def worker():
        barrier.wait(timeout=10)
        results.append(method(key, **kwargs))

    threads = [threading.Thread(target=worker) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    return cache.store.hits, results
