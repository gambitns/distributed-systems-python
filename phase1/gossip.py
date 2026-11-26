"""Build 1.3 — Gossip: how a rumour spreads without a broadcaster (Chunk 3).

Idea: nobody announces anything to everyone. Each node that knows
a rumour picks a few random peers each round and tells them. The
rumour spreads exponentially — 1, 2, 4, 8, ... — so the whole
cluster learns it in about log2(N) rounds, with no leader and no
single point of failure.

Three variants:

* push — a node that knows the rumour tells a random peer.
  Fast at first, slow at the end (most pushes land on nodes that
  already know it).
* pull — a node that does *not* know asks a random peer, and
  learns it if the peer knows. Slow at first, fast at the end.
* push-pull — both happen each round. Best of both, at the cost
  of twice the messages.

Dedup: every node keeps ``seen_ids`` — the set of rumour IDs it
has already heard. A rumour delivered twice (or ten times) is
ignored after the first, so duplicates are harmless. Without
dedup, a node would re-forward the same rumour forever and the
network would never go quiet.

Failure modes: a dead node simply never forwards and never
receives — the rumour routes around it, because each round picks
random peers. Message loss only slows the spread; it does not
stop it, because the same rumour is pushed again next round.
"""
import random


class GossipNode:
    """One node in a gossip cluster.

    ``seen_ids`` is the dedup set: rumour IDs this node already
    knows. ``alive`` is False for a dead / crashed node.
    """

    def __init__(self, node_id, alive=True):
        self.node_id = node_id
        self.alive = alive
        self.seen_ids = set()

    def knows(self, rumour_id):
        """True if this node has already heard this rumour."""
        return rumour_id in self.seen_ids

    def receive(self, rumour_id):
        """Record a rumour. Returns True only the first time (dedup).

        Returns False if the node is dead or already knew it.
        """
        if not self.alive or rumour_id in self.seen_ids:
            return False
        self.seen_ids.add(rumour_id)
        return True

    def __repr__(self):  # pragma: no cover - debugging aid
        return f"GossipNode({self.node_id!r}, alive={self.alive}, known={len(self.seen_ids)})"


class GossipCluster:
    """A small cluster of gossiping nodes, simulated round by round.

    Each round is one step of time: every live node acts once.
    Messages can be dropped (``drop_rate``) or delivered twice
    (``duplicate=True``) to model an unreliable network.
    """

    def __init__(self, node_ids, dead=(), seed=None, fanout=1, drop_rate=0.0):
        self.rng = random.Random(seed)
        self.fanout = fanout
        self.drop_rate = drop_rate
        self.nodes = {
            node_id: GossipNode(node_id, alive=node_id not in set(dead))
            for node_id in node_ids
        }

    def live_nodes(self):
        """The nodes that are alive, in cluster order."""
        return [n for n in self.nodes.values() if n.alive]

    def knows_count(self, rumour_id):
        """How many live nodes know this rumour."""
        return sum(1 for n in self.live_nodes() if n.knows(rumour_id))

    def _deliver(self, target, rumour_id, duplicate=False):
        """Deliver one rumour to one node, honouring drop/duplicate."""
        if self.rng.random() < self.drop_rate:
            return  # message lost on the wire
        target.receive(rumour_id)
        if duplicate:
            target.receive(rumour_id)  # second copy: dedup ignores it

    def _random_peer(self, sender):
        peers = [n for n in self.live_nodes() if n is not sender]
        return self.rng.choice(peers) if peers else None

    def push_round(self, rumour_id, duplicate=False):
        """One push round: each knower tells ``fanout`` random peers."""
        knowers = [n for n in self.live_nodes() if n.knows(rumour_id)]
        for node in knowers:
            for _ in range(self.fanout):
                peer = self._random_peer(node)
                if peer is not None:
                    self._deliver(peer, rumour_id, duplicate=duplicate)

    def pull_round(self, rumour_id, duplicate=False):
        """One pull round: each non-knower asks a random peer."""
        ignorant = [n for n in self.live_nodes() if not n.knows(rumour_id)]
        for node in ignorant:
            peer = self._random_peer(node)
            if peer is not None and peer.knows(rumour_id):
                self._deliver(node, rumour_id, duplicate=duplicate)

    def push_pull_round(self, rumour_id, duplicate=False):
        """One push-pull round: push, then pull, in the same round."""
        self.push_round(rumour_id, duplicate=duplicate)
        self.pull_round(rumour_id, duplicate=duplicate)

    def run(self, rumour_id, max_rounds=20, mode="push", duplicate=False):
        """Run rounds until every live node knows, or ``max_rounds``.

        Returns ``(rounds_used, history)`` where ``history`` is the
        number of live knowers after each round, starting with the
        count before round 1.
        """
        step = {"push": self.push_round, "pull": self.pull_round,
                "push-pull": self.push_pull_round}[mode]
        history = [self.knows_count(rumour_id)]
        live = len(self.live_nodes())
        rounds = 0
        while history[-1] < live and rounds < max_rounds:
            step(rumour_id, duplicate=duplicate)
            history.append(self.knows_count(rumour_id))
            rounds += 1
        return rounds, history


def simulate(num_nodes=10, starter=0, dead=(5,), rumour_id="rumour-42",
             seed=3, max_rounds=20, mode="push", fanout=1,
             drop_rate=0.0, duplicate=False):
    """Reproduce the Chunk 3 run and return the result as a dict.

    Defaults: 10 nodes (``n0``..``n9``), ``n0`` starts knowing
    ``"rumour-42"``, ``n5`` is dead, seed 3. Every live node
    (9/10) knows within a few rounds. ``dead`` may be node
    numbers (``5``) or names (``"n5"``).

    Returns a dict with keys: ``rounds``, ``history`` (knowers
    after each round), ``known``, ``live``, ``converged``.
    """
    node_ids = [f"n{i}" for i in range(num_nodes)]
    dead_ids = {d if isinstance(d, str) else f"n{d}" for d in dead}
    cluster = GossipCluster(node_ids, dead=dead_ids, seed=seed,
                            fanout=fanout, drop_rate=drop_rate)
    cluster.nodes[f"n{starter}"].receive(rumour_id)
    rounds, history = cluster.run(rumour_id, max_rounds=max_rounds,
                                  mode=mode, duplicate=duplicate)
    live = len(cluster.live_nodes())
    known = cluster.knows_count(rumour_id)
    return {
        "rounds": rounds,
        "history": history,
        "known": known,
        "live": live,
        "converged": known == live,
    }
