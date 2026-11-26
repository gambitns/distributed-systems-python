"""Build 5.2 — A ZooKeeper / etcd-style coordination service.

The idea in one sentence: a tiny, strongly consistent tree of
nodes that every server watches, so servers can agree on who is
the leader and notice instantly when someone dies.

    /shards
      /shards/0
        /shards/0/leader   -> "node-A"   (ephemeral, lease 10s)
      /shards/1
        /shards/1/leader   -> "node-B"

Three primitives do almost all coordination work:

* *Watches* — "tell me when this path changes". A server watches
  ``/shards/0/leader``; when the leader's node disappears, the
  watch fires and someone else takes over. No polling.
* *Ephemeral nodes* — a node that exists only while its owner's
  session/lease is alive. The leader creates its leader node as
  ephemeral; if it crashes, the node vanishes by itself and the
  watchers know. This is how you detect death without heartbeats
  in application code.
* *Leases* — a time-boxed claim ("I hold this for 10 seconds,
  renewable"). A lease expiring deletes its ephemeral nodes and
  releases its locks. A slow or dead holder cannot squat forever.

A note on what this is NOT
---------------------------
The real etcd/ZooKeeper keeps this tree consistent across
machines with Raft (your Phase 2) — every write goes through the
replicated log, so all servers see the same tree in the same
order. This module keeps the tree in one in-process object and
applies writes through a small append-only log, labelled
``_ReplicatedLogStub``: a *teaching stub* for that Raft log, not a
real replicated log. It gives the same write-then-apply shape
(every mutation is first appended, then applied, so the log is
the source of truth) without pretending to replicate anywhere.
If you plugged a real Phase 2 Raft in place of the stub, the API
above it would not change — that is the point of the exercise.

Time is a *logical clock* here: ``advance(seconds)`` moves time
forward, so tests can expire leases deterministically instead of
sleeping. A real service uses wall-clock time and heartbeats.

Integration: the Phase 4 sharded store
---------------------------------------
Phase 4's store needed a shard directory — "which node owns shard
0, and who is its leader?" — and a hardcoded config is the
obvious way to fake it. The honest way is to put that directory
*in the coordination service* instead: each shard leader
registers itself under ``/shards/<id>/leader`` with an ephemeral
node on a lease, and everyone else watches that path. See
:class:`ShardDirectory` at the bottom: the integration is the
lesson — the store no longer has a config file to go stale,
because a dead leader's entry deletes itself.
"""




class _ReplicatedLogStub:
    """TEACHING STUB, not a real replicated log.

    A real coordination service replicates every write through
    consensus (Raft, Phase 2) before applying it, so all replicas
    agree on the order of writes. This stub just appends the entry
    to a list and returns its index. It keeps the shape —
    append-then-apply, log as source of truth — so the service
    above it is written the way a real one is, but it replicates
    to nobody. Do not mistake it for fault tolerance: kill this
    process and the log is gone.
    """

    def __init__(self):
        self.entries = []

    def append(self, entry):
        """Append an entry; returns its index in the log."""
        self.entries.append(entry)
        return len(self.entries) - 1


class _Node:
    """One node in the coordination tree."""

    def __init__(self, value, ephemeral=False, lease_id=None):
        self.value = value
        self.ephemeral = ephemeral
        self.lease_id = lease_id


class LeaseExpiredError(Exception):
    """Raised when an operation names a lease that is gone."""


class CoordinationService:
    """ZooKeeper/etcd-style tree: watches, ephemeral nodes, leases."""

    def __init__(self):
        self._nodes = {}          # path -> _Node
        self._children = {}       # path -> set of child names
        self._children.setdefault("/", set())
        self._watches = {}        # path -> list of callbacks
        self._leases = {}         # lease_id -> expiry (logical time)
        self._lease_nodes = {}    # lease_id -> set of paths
        self._next_lease = 1
        self._locks = {}          # lock path -> holder
        self._lock_leases = {}    # lock path -> lease_id (or None)
        self.now = 0.0            # logical clock (seconds)
        self.log = _ReplicatedLogStub()

    # -- paths ---------------------------------------------------

    @staticmethod
    def _parent(path):
        if path == "/":
            return None
        parent = path.rsplit("/", 1)[0] or "/"
        return parent

    @staticmethod
    def _name(path):
        return path.rsplit("/", 1)[-1]

    def _ensure_parents(self, path):
        """Create missing parent nodes (like ``mkdir -p``)."""
        parent = self._parent(path)
        if parent is None or parent in self._nodes or parent == "/":
            if parent == "/" and "/" not in self._nodes:
                self._nodes["/"] = _Node(None)
            return
        self._ensure_parents(parent)
        self._nodes[parent] = _Node(None)
        self._children.setdefault(self._parent(parent), set()).add(
            self._name(parent))
        self._children.setdefault(parent, set())

    # -- leases --------------------------------------------------

    def grant_lease(self, ttl_seconds):
        """Create a lease lasting ``ttl_seconds``; returns its id."""
        lease_id = f"lease-{self._next_lease}"
        self._next_lease += 1
        self._leases[lease_id] = self.now + ttl_seconds
        self._lease_nodes[lease_id] = set()
        self.log.append({"op": "grant_lease", "lease": lease_id,
                         "ttl": ttl_seconds})
        return lease_id

    def keep_alive(self, lease_id, ttl_seconds):
        """Extend a live lease by ``ttl_seconds`` from now.

        This is the heartbeat: a healthy leader calls it regularly,
        so its ephemeral nodes stay alive. Stop calling it and the
        lease lapses.
        """
        if lease_id not in self._leases:
            raise LeaseExpiredError(f"lease {lease_id!r} is gone")
        self._leases[lease_id] = self.now + ttl_seconds

    def advance(self, seconds):
        """Move the logical clock forward and expire due leases.

        Expiry deletes the lease's ephemeral nodes and releases its
        locks, firing the watches on each deleted path — exactly
        what happens when a real server stops heartbeating.
        """
        self.now += seconds
        expired = [lid for lid, exp in self._leases.items()
                   if exp <= self.now]
        for lease_id in expired:
            self._expire_lease(lease_id)

    def _expire_lease(self, lease_id):
        self.log.append({"op": "expire_lease", "lease": lease_id})
        for path in sorted(self._lease_nodes.get(lease_id, set()),
                           reverse=True):
            if path in self._nodes:
                self._delete(path, fire=True)
        for path, holder in list(self._locks.items()):
            if self._lock_leases.get(path) == lease_id:
                del self._locks[path]
                self._lock_leases.pop(path, None)
                self._fire(path, "lock_released", None)
        self._leases.pop(lease_id, None)
        self._lease_nodes.pop(lease_id, None)

    # -- nodes ---------------------------------------------------

    def create(self, path, value, ephemeral=False, lease_id=None):
        """Create a node. Parents are created as needed.

        An ephemeral node needs a live lease; it dies with the lease.
        Raises ``ValueError`` if the path already exists, and
        ``LeaseExpiredError`` for a dead lease.
        """
        if path in self._nodes:
            raise ValueError(f"node {path!r} already exists")
        if ephemeral:
            if lease_id is None or lease_id not in self._leases:
                raise LeaseExpiredError(
                    "ephemeral node needs a live lease")
        self._ensure_parents(path)
        self.log.append({"op": "create", "path": path, "value": value,
                         "ephemeral": ephemeral, "lease": lease_id})
        self._nodes[path] = _Node(value, ephemeral, lease_id)
        self._children.setdefault(path, set())
        parent = self._parent(path)
        self._children.setdefault(parent, set()).add(self._name(path))
        if lease_id is not None:
            self._lease_nodes.setdefault(lease_id, set()).add(path)
        self._fire(path, "created", value)
        return path

    def get(self, path):
        """Return a node's value, or ``None`` if it does not exist."""
        node = self._nodes.get(path)
        return None if node is None else node.value

    def exists(self, path):
        """True if the node exists (ephemeral or not)."""
        return path in self._nodes

    def set(self, path, value):
        """Change a node's value; fires watches. Raises if missing."""
        if path not in self._nodes:
            raise KeyError(f"no node {path!r}")
        self.log.append({"op": "set", "path": path, "value": value})
        self._nodes[path].value = value
        self._fire(path, "changed", value)

    def delete(self, path):
        """Delete a node and its children; fires watches."""
        if path not in self._nodes:
            raise KeyError(f"no node {path!r}")
        self.log.append({"op": "delete", "path": path})
        self._delete(path, fire=True)

    def _delete(self, path, fire):
        for child in sorted(self._children.get(path, set())):
            self._delete(f"{path.rstrip('/')}/{child}", fire=False)
        node = self._nodes.pop(path, None)
        if node is not None and node.lease_id is not None:
            self._lease_nodes.get(node.lease_id, set()).discard(path)
        parent = self._parent(path)
        if parent is not None:
            self._children.get(parent, set()).discard(self._name(path))
        self._children.pop(path, None)
        if fire:
            self._fire(path, "deleted", None)

    def children(self, path):
        """Names of a node's direct children (sorted)."""
        return sorted(self._children.get(path, ()))

    # -- watches -------------------------------------------------

    def watch(self, path, callback):
        """Register ``callback(path, event, value)`` for changes.

        Fires once per change (``created`` / ``changed`` /
        ``deleted`` / ``lock_released``). Watches here are
        persistent — a real ZooKeeper watch fires once and must be
        re-registered, while etcd watches are persistent; we pick
        the etcd behaviour because it is the easier one to reason
        about, and say so.
        """
        self._watches.setdefault(path, []).append(callback)

    def _fire(self, path, event, value):
        for callback in list(self._watches.get(path, [])):
            callback(path, event, value)

    # -- locks ---------------------------------------------------

    def acquire_lock(self, path, holder, lease_id=None):
        """Take a distributed lock; True if acquired, False if held.

        A lock is just an ephemeral-style claim on a path: only one
        holder at a time, and if the holder's lease expires the lock
        is released. ``holder`` is any id (a node name, a client id);
        pass the holder's lease as ``lease_id`` so a crash frees it.
        """
        if lease_id is not None and lease_id not in self._leases:
            raise LeaseExpiredError(f"lease {lease_id!r} is gone")
        if path in self._locks:
            return False
        self.log.append({"op": "acquire_lock", "path": path,
                         "holder": holder})
        self._locks[path] = holder
        self._lock_leases[path] = lease_id
        self._fire(path, "lock_acquired", holder)
        return True

    def release_lock(self, path, holder):
        """Release a lock held by ``holder``. Returns True if released."""
        if self._locks.get(path) != holder:
            return False
        self.log.append({"op": "release_lock", "path": path,
                         "holder": holder})
        del self._locks[path]
        self._lock_leases.pop(path, None)
        self._fire(path, "lock_released", holder)
        return True

    def lock_holder(self, path):
        """Who holds the lock on ``path`` (lease id or holder), or None."""
        return self._locks.get(path)


class ShardDirectory:
    """Shard directory for a Phase 4-style sharded store, done properly.

    Instead of a hardcoded ``{shard_id: leader}`` config, the
    directory lives in the coordination service:

    * a shard leader registers itself with
      :meth:`register_leader` — an *ephemeral* node
      ``/shards/<id>/leader`` on a lease, so a dead leader's entry
      deletes itself;
    * anyone who needs to find a shard calls :meth:`leader_of`;
    * anyone who needs to *react* to a leader change calls
      :meth:`watch_leader` — the watch fires when the leader node
      is created, changed or deleted.

    If this service goes away, the store keeps serving reads from
    its last-known directory but cannot elect a new leader — the
    failure mode is "no failover", not "wrong answers".
    """

    def __init__(self, service, num_shards):
        self.service = service
        self.num_shards = num_shards

    def register_leader(self, shard_id, node_id, lease_id):
        """Claim leadership of ``shard_id`` for ``node_id``.

        Returns True if the shard had no live leader, False if
        another live leader already holds it. The caller must keep
        the lease alive (``keep_alive``) or the claim lapses.
        """
        path = f"/shards/{shard_id}/leader"
        try:
            self.service.create(path, node_id, ephemeral=True,
                                lease_id=lease_id)
        except ValueError:
            return False
        return True

    def leader_of(self, shard_id):
        """Current leader node for a shard, or None if none is live."""
        return self.service.get(f"/shards/{shard_id}/leader")

    def watch_leader(self, shard_id, callback):
        """Call ``callback(path, event, value)`` on leader changes."""
        self.service.watch(f"/shards/{shard_id}/leader", callback)

    def shard_for_key(self, key):
        """Which shard owns ``key`` — same stable hash as the log."""
        import hashlib
        digest = hashlib.sha256(str(key).encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % self.num_shards
