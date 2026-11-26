"""Build 2.4 -- A linearizable KV store on Raft, and primary-backup for contrast.

Two ways to replicate a key-value store, and the difference between
them is the whole point of Phase 2.

RaftKV -- every write and every read goes through the replicated
log. ``set`` appends ("set", key, value) to the leader's log and
waits until it is committed; ``get`` appends a ("noop",) entry and
waits for IT to commit before reading, which proves the leader is
still the leader at that moment -- otherwise a deposed leader on
the minority side could serve a stale read. If the entry cannot
commit (no leader, or this side is a minority), the operation
refuses with ``Unavailable`` instead of guessing. That refusal is
the feature: it is what keeps the store linearizable, i.e. every
operation looks as if it happened at one instant, in one order,
on every node.

PrimaryBackupKV -- the classic database replication of the 1990s:
one primary takes writes and ships them to backups, asynchronously.
It is simpler and faster when nothing fails, and it has no quorum,
so a partitioned primary happily keeps accepting writes nobody
else can see. When the partition heals, one side's writes have to
be thrown away. The test in tests/test_phase2.py shows exactly
that: the same partition that RaftKV refuses, primary-backup
silently diverges on.

Both stores are tick-driven like the rest of Phase 2: call
``tick()`` (RaftKV) or drive the cluster to move replication along.
"""

from .raft import Cluster


class Unavailable(Exception):
    """A RaftKV operation could not commit: no leader, or this side is a minority."""


class NotPrimary(Exception):
    """A write was sent to a primary-backup node that is not the primary."""


class RaftKV:
    """A linearizable KV store whose log is a Raft cluster.

    ``node_ids`` are the Raft cluster members; ``seed`` and
    ``data_dir`` are passed straight through to the cluster.
    ``max_ticks`` bounds how long any single operation waits for its
    entry to commit before giving up with ``Unavailable``.
    """

    def __init__(self, node_ids, seed=1, data_dir=None, max_ticks=120):
        self.cluster = Cluster(node_ids, seed=seed, data_dir=data_dir)
        self.max_ticks = max_ticks

    # -- cluster plumbing (partition / kill / heal, for the demos) -----
    def tick(self, n=1):
        self.cluster.tick(n)

    def partition(self, groups):
        self.cluster.partition(groups)

    def heal(self):
        self.cluster.heal()

    def kill(self, node_id):
        self.cluster.kill(node_id)

    def restart(self, node_id):
        self.cluster.restart(node_id)

    def leader(self):
        return self.cluster.leader()

    # -- operations ------------------------------------------------------
    def _submit(self, command):
        """Submit ``command`` to the leader, waiting for one to exist.

        Right after a leader is killed there is briefly no leader at
        all; the client waits for the re-election instead of failing.
        """
        if not self.cluster.run_until(
                lambda: self.cluster.leader() is not None,
                max_ticks=self.max_ticks):
            raise Unavailable("no leader emerged within "
                              f"{self.max_ticks} ticks")
        return self.cluster.submit(command)

    def _commit(self, index):
        """Wait until log ``index`` is committed somewhere, or give up."""
        if index is None:
            raise Unavailable("no leader to accept the write")
        if self.cluster.run_until(lambda: self.cluster.entry_committed(index),
                                  max_ticks=self.max_ticks):
            return True
        raise Unavailable(
            f"log index {index} did not commit within {self.max_ticks} ticks "
            "(no leader, or this side is a minority)")

    def _read_from_committed(self, index):
        """Read the state machine of a node that applied ``index``."""
        for node in self.cluster.nodes.values():
            if node.id in self.cluster.alive and node.last_applied >= index:
                return node.sm
        return None

    def set(self, key, value):
        """Set ``key`` to ``value``. Returns True once it is committed."""
        index = self._submit(("set", key, value))
        self._commit(index)
        return True

    def set_via(self, node_id, key, value):
        """Set ``key`` via one specific node, as a client bound to it would.

        This is how a client stranded on the minority side of a
        partition behaves: it talks to the leader it can see, which
        accepts the entry into its log -- and the entry can then never
        commit, so this raises ``Unavailable`` instead of pretending
        the write succeeded.
        """
        node = self.cluster.nodes[node_id]
        if node.state != "leader":
            raise Unavailable(f"{node_id} is not a leader")
        index = node.append_command(("set", key, value))
        self._commit(index)
        return True

    def delete(self, key):
        """Delete ``key``. Returns True once it is committed."""
        index = self._submit(("del", key))
        self._commit(index)
        return True

    def cas(self, key, expected, new):
        """Compare-and-swap: set only if the current value is ``expected``.

        Returns True if the swap happened, False if the value was
        something else. The check runs at apply time on every replica,
        so all of them agree on the outcome.
        """
        index = self._submit(("cas", key, expected, new))
        self._commit(index)
        sm = self._read_from_committed(index)
        return sm is not None and sm.get(key) == new

    def get(self, key):
        """Linearizable read: commit a no-op first, then read.

        The no-op proves the leader we are reading from is still the
        leader at commit time. Without it, a deposed leader cut off
        by a partition could answer from stale state and the read
        would not be linearizable. Returns None for a missing key.
        """
        index = self._submit(("noop",))
        self._commit(index)
        sm = self._read_from_committed(index)
        if sm is None:  # pragma: no cover - defensive; _commit implies applied
            raise Unavailable("committed read has nowhere to read from")
        return sm.get(key)


class _PBNode:
    """One node of the primary-backup store: a dict, and a belief."""

    def __init__(self, node_id, is_primary=False):
        self.id = node_id
        self.data = {}
        self.is_primary = is_primary  # "I believe I am the primary"
        self.alive = True


class PrimaryBackupKV:
    """Classic primary-backup KV: fast, simple, and unsafe under partition.

    The primary applies writes locally and ships them to backups
    asynchronously (``tick()`` delivers the queued replication).
    There is no quorum anywhere: a primary that cannot reach its
    backups keeps accepting writes anyway. ``failover()`` picks a
    new primary from the largest reachable group; the old primary
    is NOT told, so for a while two nodes both believe they are
    primary and accept conflicting writes. ``heal()`` resolves the
    split by keeping the failover winner's data and discarding the
    loser's -- the loser's writes are simply lost.
    """

    def __init__(self, node_ids):
        self.nodes = {nid: _PBNode(nid, is_primary=(nid == node_ids[0]))
                      for nid in node_ids}
        self.primary_id = node_ids[0]  # the failover-elected primary
        self.groups = [set(node_ids)]
        self.pending = []  # (src_id, dest_id, key, value) replication not yet delivered

    # -- topology ---------------------------------------------------------
    def reachable(self, a, b):
        return any(a in g and b in g for g in self.groups)

    def partition(self, groups):
        self.groups = [set(g) for g in groups]

    def heal(self):
        """Rejoin the cluster: the failover winner's data wins, losers lose theirs."""
        winner = self.nodes[self.primary_id]
        for node in self.nodes.values():
            if node.is_primary and node.id != self.primary_id:
                node.is_primary = False
                node.data = dict(winner.data)  # the loser's writes vanish
        self.groups = [set(self.nodes)]
        self.pending.clear()

    def tick(self, n=1):
        """Deliver queued replication to backups the writer can reach."""
        for _ in range(n):
            pending, self.pending = self.pending, []
            for src, dest, key, value in pending:
                node = self.nodes[dest]
                if node.alive and self.reachable(src, dest):
                    node.data[key] = value
                # Unreachable backups simply never get this write.
                # (A real system would retry; the loss is the lesson.)

    # -- operations ---------------------------------------------------------
    def write(self, key, value, via=None):
        """Write via the current primary, or via ``via`` (a possibly stale one).

        ``via`` models a client that has not heard about the failover
        yet: it keeps talking to the old primary, which still believes
        it is in charge and accepts the write.
        """
        node_id = via if via is not None else self.primary_id
        node = self.nodes[node_id]
        if not node.alive:
            raise NotPrimary(f"{node_id} is down")
        if not node.is_primary:
            raise NotPrimary(f"{node_id} is not the primary")
        node.data[key] = value
        for other in self.nodes.values():
            if other.id != node.id and other.alive:
                self.pending.append((node.id, other.id, key, value))
        return True

    def read(self, key, node_id=None):
        """Read ``key`` from the primary (default) or from ``node_id``."""
        node = self.nodes[node_id if node_id is not None else self.primary_id]
        return node.data.get(key)

    def failover(self):
        """Elect a new primary from the largest reachable group.

        The old primary is not told -- if it is in another group it
        keeps believing it is primary. That is the split-brain.
        Returns the new primary's id.
        """
        alive = [n for n in self.nodes.values() if n.alive]
        groups = [g for g in self.groups if g]
        largest = max(groups, key=lambda g: len([n for n in alive if n.id in g]))
        new_primary = sorted(n.id for n in alive if n.id in largest)[0]
        old_primary = self.primary_id
        self.primary_id = new_primary
        self.nodes[new_primary].is_primary = True
        if old_primary in largest:
            self.nodes[old_primary].is_primary = False
        return new_primary
