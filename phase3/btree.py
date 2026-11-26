"""Build 3.2 — B-tree key-value store.

The idea in one sentence: keep keys sorted in a shallow, wide tree,
so a lookup touches only a handful of nodes no matter how many keys
there are — and make each node about one disk page, so each touch
is one disk read.

Fan-out is the point. A binary tree with 100,000 keys is ~17 levels
deep; a B-tree whose nodes hold up to 63 keys (``min_degree=32``,
fan-out 64) has a *maximum* capacity of ~258,000 keys in 3 levels::

    depth 1:  1 node,   up to       63 keys
    depth 2: 64 nodes,  up to    4,032 keys
    depth 3: 4,096 nodes, up to 258,048 keys

In practice a split leaves each half-node only about half full,
so 100,000 keys typically take 4 levels, not 3 (the test measures
exactly this: depth 2 at 1,000 keys, depth 4 at 100,000). The
point survives the correction: depth grew by 2 while the key
count grew 100x — logarithmic growth, where a binary tree needs
~17 levels and a scan needs 100,000 reads. That is why a B-tree
lookup is a handful of page reads where a binary tree needs ~17.
Bigger fan-out = shallower tree = fewer disk reads, at the cost
of more work *inside* each node (a linear/binary scan of up to
63 keys — cheap, because the node is already in memory).
When a node fills up it *splits*: the median key moves up to the
parent, and the node becomes two half-full nodes. Splits keep the
tree balanced, so depth grows only logarithmically.

Here the nodes live in memory (a real engine writes each node as
one page in a file — the shape is identical, only the storage
differs). ``save`` / ``load`` persist the whole tree with ``pickle``
as a teaching stand-in for page writes; the search/insert/split
logic is the real B-tree algorithm.

Real-world users: PostgreSQL and MySQL indexes are B-trees — an
index lookup is a walk down 3–4 levels, each level one page read.

Simplification, stated honestly: ``delete`` rebuilds the tree from
the surviving keys. A production B-tree rebalances in place
(borrowing from siblings, merging nodes); rebuilding is O(n) per
delete, so it is fine for teaching and for rare deletes, and wrong
for a delete-heavy workload. Inserts, lookups and range scans —
the hot paths — are the real algorithm.
"""

import pickle


class _Node:
    """One B-tree node: sorted keys, values, and child pointers."""

    __slots__ = ("keys", "values", "children", "leaf")

    def __init__(self, leaf=True):
        self.keys = []
        self.values = []
        self.children = []  # len == len(keys) + 1, unless leaf
        self.leaf = leaf


class BTree:
    """A B-tree mapping sortable keys to values.

    ``min_degree`` ``t`` sets the shape: every node except the root
    holds between ``t - 1`` and ``2t - 1`` keys, and has between
    ``t`` and ``2t`` children. Fan-out is ``2t``. The default
    ``t=32`` (fan-out 64) mirrors a real index: nodes are wide,
    the tree stays 2–3 levels deep for hundreds of thousands of keys.
    """

    def __init__(self, min_degree=32):
        if min_degree < 2:
            raise ValueError("min_degree must be >= 2")
        self.t = min_degree
        self.root = _Node(leaf=True)
        self._size = 0

    # -- public API ---------------------------------------------------
    def __len__(self):
        return self._size

    def put(self, key, value):
        """Insert or overwrite ``key``. Splits a full root first."""
        root = self.root
        if len(root.keys) == 2 * self.t - 1:
            new_root = _Node(leaf=False)
            new_root.children.append(root)
            self._split_child(new_root, 0)
            self.root = new_root
        existed = self.get(key, None) is not None or self._contains(key)
        self._insert_non_full(self.root, key, value)
        if not existed:
            self._size += 1

    def get(self, key, default=None):
        """Return the value for ``key``, or ``default`` if absent."""
        node = self.root
        while True:
            i = _bisect(node.keys, key)
            if i < len(node.keys) and node.keys[i] == key:
                return node.values[i]
            if node.leaf:
                return default
            node = node.children[i]

    def _contains(self, key):
        node = self.root
        while True:
            i = _bisect(node.keys, key)
            if i < len(node.keys) and node.keys[i] == key:
                return True
            if node.leaf:
                return False
            node = node.children[i]

    def __contains__(self, key):
        return self._contains(key)

    def delete(self, key):
        """Remove ``key`` if present; no-op if absent.

        Implemented as a rebuild from the surviving keys (see module
        docstring). Correct, simple, O(n) — not production-grade.
        Returns True if a key was removed.
        """
        if key not in self:
            return False
        survivors = [(k, v) for k, v in self.range_scan() if k != key]
        self.root = _Node(leaf=True)
        self._size = 0
        for k, v in survivors:
            self.put(k, v)
        return True

    def range_scan(self, start=None, end=None):
        """All ``(key, value)`` pairs with ``start <= key < end``, sorted.

        ``start`` / ``end`` may be None for an open end. This is the
        operation a B-tree is *for*: sorted order falls out of the
        tree structure, so a range scan is one in-order walk, not a
        sort of the whole dataset.
        """
        out = []
        self._walk(self.root, start, end, out)
        return out

    def depth(self):
        """Number of levels: 1 for a single-node tree."""
        depth, node = 1, self.root
        while not node.leaf:
            depth += 1
            node = node.children[0]
        return depth

    def keys(self):
        return [k for k, _ in self.range_scan()]

    # -- persistence (teaching stand-in for page writes) -------------
    def save(self, path):
        """Persist the whole tree to ``path`` (pickle of the node graph)."""
        with open(path, "wb") as f:
            pickle.dump((self.t, self.root, self._size), f)

    @classmethod
    def load(cls, path):
        """Load a tree previously written by ``save``."""
        with open(path, "rb") as f:
            t, root, size = pickle.load(f)
        tree = cls(min_degree=t)
        tree.root, tree._size = root, size
        return tree

    # -- internals ----------------------------------------------------
    def _split_child(self, parent, index):
        """Split parent's full child ``index`` into two half-full nodes."""
        t = self.t
        full = parent.children[index]
        sibling = _Node(leaf=full.leaf)
        # Median key moves up; right half moves to the sibling.
        parent.keys.insert(index, full.keys[t - 1])
        parent.values.insert(index, full.values[t - 1])
        parent.children.insert(index + 1, sibling)
        sibling.keys = full.keys[t:]
        sibling.values = full.values[t:]
        full.keys, full.values = full.keys[:t - 1], full.values[:t - 1]
        if not full.leaf:
            sibling.children = full.children[t:]
            full.children = full.children[:t]

    def _insert_non_full(self, node, key, value):
        i = _bisect(node.keys, key)
        if node.leaf:
            if i < len(node.keys) and node.keys[i] == key:
                node.values[i] = value  # overwrite
            else:
                node.keys.insert(i, key)
                node.values.insert(i, value)
            return
        if i < len(node.keys) and node.keys[i] == key:
            node.values[i] = value
            return
        child = node.children[i]
        if len(child.keys) == 2 * self.t - 1:
            self._split_child(node, i)
            # The median just moved up; the key belongs left or right of it.
            if key > node.keys[i]:
                i += 1
            elif key == node.keys[i]:
                node.values[i] = value
                return
        self._insert_non_full(node.children[i], key, value)

    def _walk(self, node, start, end, out):
        for i, key in enumerate(node.keys):
            if not node.leaf:
                self._walk(node.children[i], start, end, out)
            if (start is None or key >= start) and (end is None or key < end):
                out.append((key, node.values[i]))
        if not node.leaf:
            self._walk(node.children[-1], start, end, out)


def _bisect(keys, key):
    """Index of the first key >= ``key`` (binary search)."""
    lo, hi = 0, len(keys)
    while lo < hi:
        mid = (lo + hi) // 2
        if keys[mid] < key:
            lo = mid + 1
        else:
            hi = mid
    return lo
