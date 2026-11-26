"""Build 1.2 — Unique IDs (Chunk 2).

Problem: every node must mint IDs that never collide, without
asking a central server first. Three answers, in order of power:

1. ``uuid4`` — random 128-bit ID. No coordination at all, but
   the IDs carry no information (no order, no node, no time).
2. Node-prefixed counter — ``"n1-000042"``. Human-readable and
   ordered per node, but only unique if node names are unique,
   and the counter is lost on restart unless it is persisted.
3. Snowflake — packs time + node + a per-millisecond sequence
   into one 64-bit integer, so IDs are unique *and* roughly
   time-ordered. This is the one real systems use.

Snowflake layout (64 bits, most significant first)::

    41 bits  milliseconds since epoch
    10 bits  node_id   (0..1023 — up to 1024 nodes)
    12 bits  sequence  (0..4095 — up to 4096 IDs per ms per node)

    id = (ms << 22) | (node_id << 12) | seq

Failure modes: if the wall clock moves backwards, the ``ms``
part would go backwards and IDs could collide with ones already
issued, so this implementation raises ``ValueError``. If a node
needs more than 4096 IDs in a single millisecond, the sequence
overflows, so it also raises ``ValueError``.

Production alternative (noted, not implemented): instead of
raising on sequence overflow, *wait* for the next millisecond
and reset the sequence to 0. Twitter's Snowflake does that.
Waiting is friendlier, but it hides overload; raising makes
the limit visible, which is better for learning.
"""
import itertools
import time
import uuid

MAX_NODE_ID = 1023  # 10 bits
MAX_SEQUENCE = 4095  # 12 bits
IDS_PER_MILLISECOND = MAX_SEQUENCE + 1  # 4096


def new_uuid():
    """Return a fresh random UUID4 as a string. No coordination needed."""
    return str(uuid.uuid4())


class NodeCounter:
    """A per-node counter that mints IDs like ``"n1-000042"``.

    Unique only if node names are unique, and only across restarts
    if the counter is saved to disk. Simple, readable, good enough
    for logs and debugging — not enough for a global ID space.
    """

    def __init__(self, node_id):
        self.node_id = node_id
        self._counter = itertools.count(1)

    def next_id(self):
        """Return the next ID, e.g. ``"n1-000042"``."""
        return f"{self.node_id}-{next(self._counter):06d}"


def _default_clock_ms():
    return time.time_ns() // 1_000_000


class Snowflake:
    """Snowflake-style ID generator for one node.

    Args:
        node_id: this node's id, 0..1023 (10 bits).
        epoch: milliseconds subtracted from the wall clock before
            packing, so IDs stay small in tests. Defaults to 0,
            meaning absolute epoch milliseconds are packed.
        clock: optional callable returning the current time in
            milliseconds. Defaults to the wall clock. Pass a fake
            clock in tests to control time exactly.

    Raises:
        ValueError: if ``node_id`` is outside 0..1023, if the
            clock moves backwards, or if more than 4096 IDs are
            requested within one millisecond.
    """

    def __init__(self, node_id, epoch=0, clock=None):
        if not 0 <= node_id <= MAX_NODE_ID:
            raise ValueError(f"node_id must be 0..{MAX_NODE_ID}, got {node_id}")
        self.node_id = node_id
        self.epoch = epoch
        self._clock = clock or _default_clock_ms
        self._last_ms = -1
        self._sequence = 0

    def next_id(self):
        """Return the next unique 64-bit ID."""
        ms = self._clock() - self.epoch
        if ms < self._last_ms:
            raise ValueError(
                f"clock moved backwards: {ms} < {self._last_ms} "
                "(refusing to mint an ID that could collide)"
            )
        if ms == self._last_ms:
            self._sequence += 1
            if self._sequence > MAX_SEQUENCE:
                raise ValueError(
                    f"sequence overflow: more than {IDS_PER_MILLISECOND} "
                    "IDs in one millisecond "
                    "(production fix: wait for the next millisecond)"
                )
        else:
            self._sequence = 0
            self._last_ms = ms
        return (ms << 22) | (self.node_id << 12) | self._sequence

    @staticmethod
    def decode(snowflake_id):
        """Split an ID back into ``(ms, node_id, sequence)``."""
        ms = snowflake_id >> 22
        node_id = (snowflake_id >> 12) & MAX_NODE_ID
        sequence = snowflake_id & MAX_SEQUENCE
        return ms, node_id, sequence
