"""Build 4.1 -- Sharding with consistent hashing + virtual nodes.

The idea: one database cannot hold everything, so split the key
space across many shards. The hard part is not the split, it is
*adding* a shard later. With ``hash(key) % n`` almost every key
moves when ``n`` changes. With a hash ring, only the keys that
land on the new shard's part of the ring move -- roughly ``1/n``.

A hash ring is a circle of numbers 0..2**128. Every shard owns
many *virtual nodes* (points on the ring); a key belongs to the
first virtual node clockwise from the key's hash. Adding a shard
adds its virtual nodes, and only keys between those points and
their predecessors change owner.

Virtual nodes matter because with one point per shard, shards get
uneven slices of the ring by luck. With 100+ points each, the
slices even out (law of large numbers).
"""
from __future__ import annotations

import hashlib
from bisect import bisect_left


def _hash(value: str) -> int:
    """Stable hash of a string (unlike built-in hash(), which is randomised)."""
    return int(hashlib.md5(value.encode("utf-8")).hexdigest(), 16)


class ConsistentHashRing:
    """A hash ring mapping keys to nodes via virtual nodes."""

    def __init__(self, nodes=(), virtual_nodes: int = 100):
        self.virtual_nodes = virtual_nodes
        self._ring: list[tuple[int, str]] = []  # sorted (position, node)
        self._nodes: set[str] = set()
        for node in nodes:
            self.add_node(node)

    def add_node(self, node: str) -> None:
        """Add a node (and its virtual nodes) to the ring."""
        if node in self._nodes:
            return
        self._nodes.add(node)
        for i in range(self.virtual_nodes):
            pos = _hash(f"{node}#{i}")
            self._ring.append((pos, node))
        self._ring.sort(key=lambda item: item[0])

    def remove_node(self, node: str) -> None:
        """Remove a node (and its virtual nodes) from the ring."""
        if node not in self._nodes:
            return
        self._nodes.discard(node)
        self._ring = [(pos, n) for pos, n in self._ring if n != node]

    @property
    def nodes(self) -> list[str]:
        return sorted(self._nodes)

    def get_node(self, key: str) -> str:
        """Return the node that owns ``key`` (first vnode clockwise)."""
        if not self._ring:
            raise ValueError("ring is empty: no nodes")
        pos = _hash(key)
        positions = [p for p, _ in self._ring]
        idx = bisect_left(positions, pos)
        if idx == len(self._ring):  # wrap around the circle
            idx = 0
        return self._ring[idx][1]

    def owner_map(self, keys) -> dict[str, str]:
        """Return {key: node} for a collection of keys."""
        return {key: self.get_node(key) for key in keys}


def naive_shard(key: str, n_shards: int) -> int:
    """The naive scheme: ``hash(key) % n``. Cheap, and catastrophic on resize."""
    return _hash(key) % n_shards


def naive_moved_fraction(keys, old_n: int, new_n: int) -> float:
    """Fraction of keys whose naive shard changes when n grows old_n -> new_n."""
    keys = list(keys)
    if not keys:
        return 0.0
    moved = sum(1 for k in keys if naive_shard(k, old_n) != naive_shard(k, new_n))
    return moved / len(keys)


class ShardedKV:
    """A tiny key-value store split across shards by a consistent-hash ring.

    Each shard is just a plain dict. The ring decides which shard a
    key lives on; the store itself never scans all shards for a read.
    """

    def __init__(self, shard_names, virtual_nodes: int = 100):
        self.ring = ConsistentHashRing(shard_names, virtual_nodes=virtual_nodes)
        self.shards: dict[str, dict[str, object]] = {name: {} for name in shard_names}

    def shard_for(self, key: str) -> str:
        return self.ring.get_node(key)

    def put(self, key: str, value) -> str:
        """Store a value; returns the shard it landed on."""
        shard = self.shard_for(key)
        self.shards[shard][key] = value
        return shard

    def get(self, key: str, default=None):
        return self.shards[self.shard_for(key)].get(key, default)

    def delete(self, key: str) -> bool:
        shard = self.shard_for(key)
        if key in self.shards[shard]:
            del self.shards[shard][key]
            return True
        return False

    def keys(self) -> list[str]:
        out = []
        for shard in self.shards.values():
            out.extend(shard.keys())
        return out

    def shard_sizes(self) -> dict[str, int]:
        """How many keys each shard holds -- the balance check."""
        return {name: len(store) for name, store in self.shards.items()}

    def add_shard(self, name: str) -> dict:
        """Add a shard and rebalance.

        Only keys whose ring owner changed move. Returns a report::

            {"moved": int, "total": int, "fraction_moved": float,
             "new_shard": str, "shard_sizes": {...}}
        """
        total = len(self.keys())
        self.shards[name] = {}
        self.ring.add_node(name)
        moved = 0
        # Snapshot every (key, value) first: moving while iterating a
        # dict you are mutating is a classic bug.
        all_items = [(k, v) for store in self.shards.values() for k, v in store.items()]
        for store in self.shards.values():
            store.clear()
        for key, value in all_items:
            self.shards[self.ring.get_node(key)][key] = value
        # A key moved iff its owner changed. Recompute the old owner
        # from a ring without the new node.
        old_ring = ConsistentHashRing(
            [n for n in self.ring.nodes if n != name],
            virtual_nodes=self.ring.virtual_nodes,
        )
        moved = sum(1 for key, _ in all_items
                    if old_ring.get_node(key) != self.ring.get_node(key))
        return {
            "moved": moved,
            "total": total,
            "fraction_moved": (moved / total) if total else 0.0,
            "new_shard": name,
            "shard_sizes": self.shard_sizes(),
        }

    def remove_shard(self, name: str) -> dict:
        """Remove a shard; its keys flow to their next clockwise owner."""
        if name not in self.shards:
            raise KeyError(name)
        total = len(self.keys())
        items = list(self.shards[name].items())
        self.ring.remove_node(name)
        del self.shards[name]
        moved = 0
        for key, value in items:
            self.shards[self.ring.get_node(key)][key] = value
            moved += 1
        return {"moved": moved, "total": total, "shard_sizes": self.shard_sizes()}


class DirectoryService:
    """A small directory: the lookup table clients ask, 'which shard has key X?'

    In real systems this is a config service, a routing table in the
    client library, or a proxy (e.g. Cassandra's token ring gossip,
    Dynamo's membership list). The point: clients do not guess the
    shard, they ask the directory, so a rebalance only has to update
    the directory -- not every client.
    """

    def __init__(self, shard_names, virtual_nodes: int = 100):
        self.kv = ShardedKV(shard_names, virtual_nodes=virtual_nodes)

    def lookup(self, key: str) -> str:
        """Return the shard name that owns ``key``."""
        return self.kv.shard_for(key)

    def shards(self) -> list[str]:
        return self.kv.ring.nodes

    def add_shard(self, name: str) -> dict:
        """Register a new shard and rebalance; returns the rebalance report."""
        return self.kv.add_shard(name)

    def put(self, key: str, value) -> str:
        return self.kv.put(key, value)

    def get(self, key: str, default=None):
        return self.kv.get(key, default)
