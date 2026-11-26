"""Build 1.4 — Logical clocks: ordering events without a shared clock (Chunk 4).

Wall clocks lie in a distributed system: one node's clock can be
minutes ahead of another's, and NTP corrections can even move a
clock backwards. So instead of asking "what time did it happen?",
nodes ask "what happened before what?" — that is all most
systems actually need.

Lamport clock — one number per node::

    tick:    clock += 1                      (before a local event)
    receive: clock = max(local, received) + 1 (on getting a message)

The rule guarantees: if event A happened before event B, then
clock(A) < clock(B). The converse is false — a bigger number does
not prove A happened before B. Lamport clocks order, but they
cannot detect concurrency.

Vector clock — one counter per node, so a clock is a list::

    node n0 ticks its own entry:  (0, 0) -> (1, 0)
    on receiving, take the elementwise max, then tick your own entry.

Now two clocks can be compared entry by entry. If every entry of
A is <= the matching entry of B (and at least one is smaller), A
happened before B. If neither is <= the other — e.g. ``(1, 0)``
vs ``(0, 1)`` — the events are *concurrent*: neither caused the
other, and no Lamport clock could ever tell you that.
"""
from copy import deepcopy


class LamportClock:
    """A single Lamport timestamp. ``value`` is the current time."""

    def __init__(self, value=0):
        self.value = value

    def tick(self):
        """Advance before a local event; returns the new value."""
        self.value += 1
        return self.value

    def receive(self, received):
        """Advance on receiving a message stamped ``received``.

        ``received`` is a plain int. Returns the new value.
        """
        self.value = max(self.value, received) + 1
        return self.value

    def now(self):
        """Current value, without advancing."""
        return self.value


class VectorClock:
    """A vector clock: one counter per node in the cluster.

    Args:
        node_id: this node's id (must be in ``node_ids``).
        node_ids: the full list of node ids, fixing the order of
            entries. Every node in the cluster uses the same list.
    """

    def __init__(self, node_id, node_ids):
        if node_id not in node_ids:
            raise ValueError(f"node_id {node_id!r} not in node_ids {node_ids!r}")
        self.node_id = node_id
        self.node_ids = list(node_ids)
        self.clock = {n: 0 for n in self.node_ids}

    def tick(self):
        """Advance this node's own entry; returns a copy of the clock."""
        self.clock[self.node_id] += 1
        return self.as_dict()

    def receive(self, other):
        """Merge a received clock, then tick this node's own entry.

        ``other`` may be a ``VectorClock`` or a plain dict.
        Returns a copy of the merged clock.
        """
        incoming = other.clock if isinstance(other, VectorClock) else other
        for node_id in self.node_ids:
            self.clock[node_id] = max(self.clock[node_id], incoming.get(node_id, 0))
        return self.tick()

    def as_dict(self):
        """A plain-dict copy of the clock (safe to send in a message)."""
        return dict(self.clock)

    def as_tuple(self):
        """The clock as a tuple in ``node_ids`` order, for comparisons."""
        return tuple(self.clock[n] for n in self.node_ids)

    def __eq__(self, other):
        if isinstance(other, VectorClock):
            return self.as_tuple() == other.as_tuple()
        return NotImplemented

    def __repr__(self):  # pragma: no cover - debugging aid
        return f"VectorClock({self.node_id!r}, {self.as_tuple()})"


def happens_before(a, b):
    """True if vector clock ``a`` happened before ``b``.

    ``a`` and ``b`` may be ``VectorClock`` objects, dicts, or
    tuples (in the same node order). Strictly smaller in every
    entry, and smaller in at least one.
    """
    a_t = _as_tuple(a)
    b_t = _as_tuple(b)
    return all(x <= y for x, y in zip(a_t, b_t)) and any(x < y for x, y in zip(a_t, b_t))


def are_concurrent(a, b):
    """True if neither clock happened before the other.

    The case Lamport cannot detect: ``(1, 0)`` vs ``(0, 1)``
    are concurrent — neither event caused the other.
    """
    return not happens_before(a, b) and not happens_before(b, a)


def _as_tuple(clock):
    if isinstance(clock, VectorClock):
        return clock.as_tuple()
    if isinstance(clock, dict):
        return tuple(clock[n] for n in sorted(clock))
    return tuple(clock)


# Keep a module-level copy of the canonical concurrency example,
# so a reader can see it without running anything:
#   (1, 0) vs (0, 1)  — concurrent, Lamport cannot tell.
CONCURRENT_EXAMPLE = ((1, 0), (0, 1))
