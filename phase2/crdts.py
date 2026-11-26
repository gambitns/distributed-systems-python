"""Build 2.2 -- CRDTs: data that merges itself, no leader needed.

A CRDT (Conflict-free Replicated Data Type) is a data structure where
every replica can be updated on its own, and any two replicas can be
merged in any order and still end up agreeing. No election, no quorum,
no "who is right" -- the merge rule itself guarantees convergence.

Two classics, both used in real systems:

* G-counter (grow-only counter): each replica only ever increments
  its own slot. Merge takes the element-wise maximum. Used for
  counting things across data centres (e.g. "how many likes total")
  where losing an increment would be worse than a temporary
  disagreement.
* OR-set (observed-remove set): each ``add`` stamps the element with
  a globally unique tag; ``remove`` only deletes the tags it has
  actually seen. So an ``add`` that happens concurrently with a
  ``remove`` survives -- the remover never saw the new tag, so it
  cannot delete it. Used for collaborative editing and shopping
  carts, where two people editing at once must not silently lose
  each other's work.

The guarantee to hold in your head: merge is commutative (A+B ==
B+A), associative ((A+B)+C == A+(B+C)) and idempotent (A+A == A).
That is what "merging in any order still agrees" means, and the
tests check all three by merging replicas in every order.
"""


class GCounter:
    """A grow-only counter. One slot per replica; merge = elementwise max.

    ``node_id`` is this replica's own slot name. Only ever call
    ``increment`` on your own slot -- that is what makes the merge
    safe: two replicas never write to the same slot, so taking the
    max of each slot can never lose an increment.
    """

    def __init__(self, node_id, counts=None):
        self.node_id = node_id
        self.counts = dict(counts or {})

    def increment(self, amount=1):
        """Add ``amount`` to this replica's own slot. Never decreases."""
        if amount < 0:
            raise ValueError("a G-counter can only grow")
        self.counts[self.node_id] = self.counts.get(self.node_id, 0) + amount
        return self

    @property
    def value(self):
        """The total: the sum of every replica's slot."""
        return sum(self.counts.values())

    def merge(self, other):
        """Merge ``other`` into this counter, in place. Returns self.

        Element-wise max: for each replica slot, keep the bigger
        number. Merging the same state twice changes nothing.
        """
        for node_id, count in other.counts.items():
            self.counts[node_id] = max(self.counts.get(node_id, 0), count)
        return self

    def merged(self, other):
        """Like ``merge`` but returns a new counter, leaving both alone."""
        result = GCounter(self.node_id, self.counts)
        return result.merge(other)

    def copy(self):
        return GCounter(self.node_id, self.counts)

    def __eq__(self, other):
        return isinstance(other, GCounter) and self.counts == other.counts

    def __repr__(self):  # pragma: no cover - debugging helper
        return f"GCounter({self.node_id!r}, counts={self.counts})"


class ORSet:
    """An observed-remove set: add/remove that survives concurrent edits.

    State is two collections:

    * ``adds``: element -> set of unique tags, one tag per ``add``.
    * ``removed``: the set of tags a ``remove`` has seen (tombstones).

    An element is present if it has at least one tag that has NOT
    been removed. ``remove`` only tombstones the tags it can see, so
    a concurrent ``add`` (a tag the remover never saw) survives the
    merge. That is the whole trick, and it is why each add needs a
    unique tag: without tags, "remove X" could not tell the X added
    before the remove from the X added at the same time as it.
    """

    def __init__(self, replica_id, adds=None, removed=None):
        self.replica_id = replica_id
        # element -> set of tags
        self.adds = {elem: set(tags) for elem, tags in (adds or {}).items()}
        self.removed = set(removed or set())
        self._counter = 0  # makes this replica's tags unique

    def _new_tag(self):
        self._counter += 1
        return f"{self.replica_id}:{self._counter}"

    def add(self, element, tag=None):
        """Add ``element`` with a fresh unique tag (or the given one)."""
        tag = tag if tag is not None else self._new_tag()
        self.adds.setdefault(element, set()).add(tag)
        return self

    def remove(self, element):
        """Remove ``element`` -- but only the tags this replica has seen.

        A tag added concurrently on another replica is invisible here,
        so it is NOT tombstoned, and the element comes back on merge.
        That is correct OR-set behaviour: concurrent add wins.
        """
        tags = self.adds.pop(element, set())
        self.removed |= tags
        return self

    def __contains__(self, element):
        return bool(self.adds.get(element, set()) - self.removed)

    def elements(self):
        """The set of elements currently present."""
        return {elem for elem in self.adds if elem in self}

    def merge(self, other):
        """Merge ``other`` into this set, in place. Returns self.

        Union the adds, union the tombstones, then drop any add-tag
        that is now tombstoned. Order does not matter: union is
        commutative, so merging A-then-B gives the same result as
        B-then-A.
        """
        for element, tags in other.adds.items():
            self.adds.setdefault(element, set()).update(tags)
        self.removed |= other.removed
        for element in list(self.adds):
            live = self.adds[element] - self.removed
            if live:
                self.adds[element] = live
            else:
                del self.adds[element]
        self._counter = max(self._counter, other._counter)
        return self

    def merged(self, other):
        """Like ``merge`` but returns a new set, leaving both alone."""
        result = ORSet(self.replica_id, self.adds, self.removed)
        result._counter = self._counter
        return result.merge(other)

    def copy(self):
        result = ORSet(self.replica_id, self.adds, self.removed)
        result._counter = self._counter
        return result

    def __eq__(self, other):
        return (
            isinstance(other, ORSet)
            and self.elements() == other.elements()
            and self.removed == other.removed
        )

    def __repr__(self):  # pragma: no cover - debugging helper
        return f"ORSet({self.replica_id!r}, elements={sorted(self.elements())})"


def merge_all(replicas):
    """Merge a list of replicas (GCounter or ORSet) in the given order.

    A small helper for the "merge in any order" demos: fold every
    replica into a fresh copy of the first one and return it.
    """
    result = replicas[0].copy()
    for replica in replicas[1:]:
        result.merge(replica)
    return result
