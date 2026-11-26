"""Build 2.1 -- Naive leader election: heartbeats + timeouts.

THE BROKEN REFERENCE VERSION. Read this before you trust it.

The idea is simple and it is how many first attempts work: one node is
the leader, it sends a heartbeat every tick, and any follower that
stops hearing heartbeats for ``timeout`` ticks declares itself the
new leader. That is enough to elect a leader when the network is
healthy -- and it is NOT enough in general.

Why it is broken: a follower cannot tell a dead leader from a
partitioned one. If the network splits, each side stops hearing the
other side's heartbeats, so each side elects its own leader. You now
have two leaders, both convinced they are in charge, both accepting
writes. When the partition heals, the two histories conflict and one
side's work is silently lost. There is no term, no vote, and no
quorum here, so nothing can tell the two leaders apart -- the one
with the higher id simply shouts the other one down, which only works
while they can hear each other. That is exactly the problem consensus
(Raft, Build 2.3) exists to solve: a leader is only legitimate if a
majority of nodes voted for it in the current term.

The model is tick-driven (no wall-clock sleeps), so every outcome in
the tests is deterministic: one ``tick()`` advances simulated time by
one step for the whole cluster.
"""

# How the naive tie-break works, so the behaviour is predictable:
# on timeout every follower claims leadership at once, then the
# highest-id leader's heartbeat steps the lower-id leaders down.
# In one connected network that converges to a single leader. Under
# a partition each side converges to its own leader: split-brain.


class NaiveNode:
    """One node in the naive election. ``state`` is "leader" or "follower"."""

    def __init__(self, node_id, timeout=3):
        self.id = node_id
        self.timeout = timeout
        self.state = "follower"
        self.leader_id = None      # who this node currently believes is leader
        self.last_heartbeat = 0    # tick of the last heartbeat this node heard
        self.alive = True

    def __repr__(self):  # pragma: no cover - debugging helper
        return f"NaiveNode({self.id!r}, {self.state}, leader={self.leader_id})"


class NaiveCluster:
    """A tiny in-memory cluster of NaiveNodes, driven by ``tick()``."""

    def __init__(self, node_ids, timeout=3):
        self.nodes = {nid: NaiveNode(nid, timeout) for nid in node_ids}
        self.timeout = timeout
        self.now = 0
        # Partition groups: nodes in the same set can talk to each other.
        self.groups = [set(node_ids)]
        # Start life with the first node as leader, so the healthy case
        # has something to lose. (A real system would elect it; here we
        # just want a known starting point for the demos.)
        first = self.nodes[node_ids[0]]
        first.state = "leader"
        first.leader_id = first.id
        for node in self.nodes.values():
            node.leader_id = first.id

    # -- topology ------------------------------------------------------
    def reachable(self, a, b):
        """True if ``a`` and ``b`` are in the same partition group."""
        return any(a in g and b in g for g in self.groups)

    def partition(self, groups):
        """Split the cluster, e.g. ``partition([{"n1", "n2"}, {"n3"}])``."""
        self.groups = [set(g) for g in groups]

    def heal(self):
        """Remove all partitions: everybody can talk to everybody again."""
        self.groups = [set(self.nodes)]

    def kill(self, node_id):
        """Crash a node. It stops sending and receiving until restarted."""
        self.nodes[node_id].alive = False
        self.nodes[node_id].state = "follower"

    def restart(self, node_id):
        """Bring a crashed node back as a follower; it will rejoin via heartbeat."""
        node = self.nodes[node_id]
        node.alive = True
        node.state = "follower"
        node.last_heartbeat = self.now  # don't instantly claim leadership

    # -- simulation ----------------------------------------------------
    def tick(self, n=1):
        """Advance simulated time ``n`` steps."""
        for _ in range(n):
            self.now += 1
            # 1. Every live leader broadcasts a heartbeat to every live
            #    node it can reach. A leader that hears a heartbeat from
            #    a HIGHER-id leader steps down; a follower just records it.
            leaders = sorted(
                (node for node in self.nodes.values()
                 if node.alive and node.state == "leader"),
                key=lambda node: node.id,
            )
            for leader in leaders:
                for node in self.nodes.values():
                    if not node.alive or node is leader:
                        continue
                    if not self.reachable(leader.id, node.id):
                        continue
                    if node.state == "leader":
                        # A leader only yields to a HIGHER-id leader's
                        # heartbeat; a lower-id one is ignored entirely.
                        if node.id < leader.id:
                            node.state = "follower"
                            node.leader_id = leader.id
                            node.last_heartbeat = self.now
                    else:
                        node.leader_id = leader.id
                        node.last_heartbeat = self.now
            # 2. Any live follower that has heard nothing for ``timeout``
            #    ticks declares itself leader. No vote, no term: this is
            #    the step that creates split-brain under a partition.
            for node in self.nodes.values():
                if node.alive and node.state == "follower":
                    if self.now - node.last_heartbeat >= self.timeout:
                        node.state = "leader"
                        node.leader_id = node.id

    def leaders(self):
        """Ids of the live nodes that currently believe they are leader."""
        return sorted(node.id for node in self.nodes.values()
                      if node.alive and node.state == "leader")

    def leader(self):
        """The single leader's id, or None if there are zero or several."""
        found = self.leaders()
        return found[0] if len(found) == 1 else None


def demo_split_brain():
    """Run the textbook failure and return what happened at each step.

    Returns a dict with the leader(s) before the partition, after the
    partition, and after healing. The point: a 5-node cluster split
    3/2 ends up with TWO leaders, one per side.
    """
    cluster = NaiveCluster(["n1", "n2", "n3", "n4", "n5"], timeout=3)
    cluster.tick(3)
    before = cluster.leaders()
    cluster.partition([{"n1", "n2", "n3"}, {"n4", "n5"}])
    cluster.tick(5)
    during = cluster.leaders()
    cluster.heal()
    cluster.tick(5)
    after = cluster.leaders()
    return {"before": before, "during_partition": during, "after_heal": after}
