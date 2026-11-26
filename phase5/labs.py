"""Phase 5 labs — four small ideas, each a seed of a real system.

These are deliberately *labs*, not builds: short docs plus tiny
code, for reading and understanding. Each one is the core trick
of a famous system, stripped to the smallest demo that still
shows the trick working.

(a) DHT — Kademlia-flavoured lookup (BitTorrent's directory)
(b) Miniature MapReduce — word count across three workers
(c) Durable workflow — steps + retries persisted to a log
    (the seed of the Mini-Temporal capstone)
(d) BFT discussion — a 3f+1 vote, modelled, NOT built
"""

import hashlib
import json
from collections import Counter
from pathlib import Path

# =====================================================================
# (a) DHT — a Kademlia-flavoured lookup
# =====================================================================
# The problem: a million peers share files, and there is no central
# server to ask "who has file X?". The answer: arrange the peers
# and the keys in the *same* ring (ids 0 .. 2**m - 1), and store a
# key on the first node at or after the key's id going clockwise
# (its "successor"). Then any node can find any key by walking
# the ring — and with a *finger table* it can jump, not walk.
#
# A finger table is the trick that makes lookup O(log n) instead
# of O(n): node n keeps, for i = 0..m-1, the successor of
# (n + 2**i) mod 2**m. Those fingers point exponentially further
# around the ring, so each hop at least halves the remaining
# distance — the same reason binary search is fast. Kademlia's
# real routing table is k-buckets (up to k nodes per distance
# range, for redundancy); here one finger per range keeps the
# demo readable, and the lookup is iterative: ask the closest
# node you know, it points you closer, repeat until you arrive.
#
#     ring (m = 4, ids 0..15):  0 -- 3 -- 7 -- 11 -- (back to 0)
#     key 9 hashes to 9 -> successor is 11 -> stored on node 11
#     lookup from node 0: finger jumps 0 -> 7 -> 11 (2 hops)


def _hash_to_id(key, m):
    """Hash a key into the ring: an id in ``0 .. 2**m - 1``."""
    digest = hashlib.sha256(str(key).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % (2 ** m)


class DHTNode:
    """One peer in the ring: an id, a finger table, some stored keys."""

    def __init__(self, node_id, m=4):
        self.node_id = node_id
        self.m = m
        self.size = 2 ** m
        self.fingers = []       # finger[i] = a DHTNode
        self.successor = None   # next node clockwise (set by the network)
        self.store = {}         # key -> value stored on this node

    def finger_table(self):
        """``[(start, node_id), ...]``: where each finger points."""
        return [((self.node_id + 2 ** i) % self.size, f.node_id)
                for i, f in enumerate(self.fingers)]

    def closest_known(self, target_id):
        """The finger closest to (but not past) ``target_id``.

        A finger counts if it lies in the clockwise interval
        ``(self, target_id]`` — going clockwise from this node you
        reach the finger before (or exactly at) the target. Of
        those, the one furthest along is closest to the target.
        Returns this node itself when no finger is closer — the
        caller then steps to its successor instead.
        """
        target_dist = (target_id - self.node_id) % self.size
        best = self
        best_dist = 0
        for finger in self.fingers:
            dist = (finger.node_id - self.node_id) % self.size
            if 0 < dist <= target_dist and dist > best_dist:
                best, best_dist = finger, dist
        return best


class DHTNetwork:
    """A ring of nodes that can store and find keys with no directory."""

    def __init__(self, node_ids, m=4):
        self.m = m
        self.nodes = {i: DHTNode(i, m) for i in sorted(node_ids)}
        self._build_fingers()

    def _successor(self, target_id):
        """First node with id >= target_id, wrapping around the ring."""
        ordered = sorted(self.nodes)
        for node_id in ordered:
            if node_id >= target_id:
                return self.nodes[node_id]
        return self.nodes[ordered[0]]

    def _build_fingers(self):
        """Fill every node's finger table from the current membership."""
        for node in self.nodes.values():
            node.fingers = [
                self._successor((node.node_id + 2 ** i) % node.size)
                for i in range(node.m)
            ]
        ordered = sorted(self.nodes)
        for i, node_id in enumerate(ordered):
            self.nodes[node_id].successor = \
                self.nodes[ordered[(i + 1) % len(ordered)]]

    def put(self, key, value):
        """Store ``key`` on its successor node; returns that node id."""
        owner = self._successor(_hash_to_id(key, self.m))
        owner.store[key] = value
        return owner.node_id

    def lookup(self, key, start_node_id):
        """Iterative lookup from ``start_node_id``.

        Returns ``(value_or_None, hops, path)`` where ``path`` is
        the list of node ids visited. Each hop moves to the closest
        known node, so the path converges in O(log n) hops — no
        node ever needs a list of all nodes.
        """
        target = _hash_to_id(key, self.m)
        owner = self._successor(target)
        current = self.nodes[start_node_id]
        path = [current.node_id]
        hops = 0
        while current.node_id != owner.node_id:
            nxt = current.closest_known(target)
            if nxt.node_id == current.node_id:
                # No finger is closer: step to the successor, which
                # always makes progress (this node is the target's
                # predecessor, so its successor is the owner).
                nxt = current.successor
            current = nxt
            path.append(current.node_id)
            hops += 1
            if hops > len(self.nodes) + 1:
                break
        return owner.store.get(key), hops, path


# =====================================================================
# (b) Miniature MapReduce — word count across three workers
# =====================================================================
# MapReduce (Hadoop) splits a job into two phases with a shuffle
# in between:
#
#     split 1 ----> map worker 1 ----\
#     split 2 ----> map worker 2 ----+--> shuffle (group by word)
#     split 3 ----> map worker 3 ----/       |
#                                            v
#                                      reduce: sum the counts
#
# The fault-tolerance trick is that *map output is deterministic
# and its input is just a split of the data*: if a worker dies
# mid-map, the master re-runs that one split on another worker.
# Nothing else is redone, and the reduce phase never sees the
# failure — it just waits for all map outputs to arrive. That is
# why MapReduce can run on thousands of cheap, unreliable
# machines: a dead worker costs one re-run split, not the job.


def word_count_map(text):
    """Map: ``"a b a"`` -> ``[("a", 1), ("b", 1), ("a", 1)]``."""
    return [(word, 1) for word in text.lower().split()]


def word_count_reduce(word, counts):
    """Reduce: ``("a", [1, 1, 1])`` -> ``("a", 3)``."""
    return (word, sum(counts))


class WorkerDied(Exception):
    """Raised by a worker that dies mid-task (simulated)."""


def map_reduce(documents, map_fn=word_count_map,
               reduce_fn=word_count_reduce, num_workers=3,
               fail_worker=None, fail_after=None):
    """Run map + shuffle + reduce over ``documents``.

    ``documents`` is split into ``num_workers`` chunks, one per
    worker. If ``fail_worker`` is set, that worker raises
    :class:`WorkerDied` after ``fail_after`` documents (``None``
    means immediately) and its split is re-run on the next worker
    — the job still completes with the right answer.

    Returns a dict ``{word: count}``.
    """
    splits = [documents[i::num_workers] for i in range(num_workers)]

    def run_split(worker_id, split):
        out = []
        for i, doc in enumerate(split):
            if (fail_worker is not None and worker_id == fail_worker
                    and fail_after is not None and i >= fail_after):
                raise WorkerDied(f"worker {worker_id} died mid-map")
            if (fail_worker is not None and worker_id == fail_worker
                    and fail_after is None):
                raise WorkerDied(f"worker {worker_id} died mid-map")
            out.extend(map_fn(doc))
        return out

    mapped = []
    for worker_id, split in enumerate(splits):
        try:
            mapped.extend(run_split(worker_id, split))
        except WorkerDied:
            # The split is deterministic, so re-run it elsewhere:
            # worker (id + 1) % num_workers takes over.
            backup = (worker_id + 1) % num_workers
            mapped.extend(run_split(backup, split))

    grouped = {}
    for word, count in mapped:
        grouped.setdefault(word, []).append(count)
    return dict(reduce_fn(word, counts)
                for word, counts in grouped.items())


# =====================================================================
# (c) Durable workflow — steps, retries, state persisted to a log
# =====================================================================
# A workflow is a list of steps ("charge the card", "book the
# room", "send the email"). The problem with running it in plain
# code is that a crash mid-way leaves you not knowing what ran:
# re-running from the start double-charges the card.
#
# The durable-execution fix (Temporal's core idea) is to persist
# *each step's completion* to a log *before* moving on. On
# restart, the workflow replays the log, skips the steps already
# recorded as done, and resumes at the first unfinished step.
# Each step must still be idempotent or recorded atomically with
# its effect — the log tells you what *finished*, and a step that
# crashed halfway is re-run, so a non-idempotent step would run
# twice. (Same at-least-once lesson as Build 5.1, one level up.)
#
# The log is a file of one JSON object per line, so it survives
# the process dying — that is the whole point of putting it on
# disk instead of in memory. This is the seed of the
# Mini-Temporal capstone: a real one adds timers, retries with
# backoff, and a worker that picks workflows up, but the
# log-and-resume shape is already here.


class WorkflowCrashed(Exception):
    """Simulated crash: the process died mid-workflow."""


class DurableWorkflow:
    """A workflow whose completed steps are journalled to a log file.

    ``steps`` is a list of ``(name, callable)`` pairs. The callable
    takes no arguments and returns a result (which is journalled
    too, so a resumed run can see what the step produced).
    """

    def __init__(self, steps, log_path):
        self.steps = list(steps)
        self.log_path = Path(log_path)
        self.completed = {}   # step name -> result
        self._load_log()

    def _load_log(self):
        """Replay the log file: rebuild which steps already finished."""
        if not self.log_path.exists():
            return
        for line in self.log_path.read_text().splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            self.completed[entry["step"]] = entry.get("result")

    def _journal(self, name, result):
        """Append one step completion to the log (and flush)."""
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"step": name, "result": result}) + "\n")

    def run(self, crash_after=None):
        """Run unfinished steps in order; returns ``{name: result}``.

        ``crash_after`` simulates a crash after that many *new*
        steps complete in this run (``None`` = no crash). Steps
        already in the log are skipped, never re-run.
        """
        done_this_run = 0
        for name, fn in self.steps:
            if name in self.completed:
                continue
            result = fn()
            self.completed[name] = result
            self._journal(name, result)
            done_this_run += 1
            if crash_after is not None and done_this_run >= crash_after:
                raise WorkflowCrashed(
                    f"crashed after step {name!r}")
        return dict(self.completed)


def run_workflow(steps, log_path, crash_after=None):
    """One-shot helper: build a workflow and run it (may crash)."""
    return DurableWorkflow(steps, log_path).run(crash_after=crash_after)


# =====================================================================
# (d) BFT discussion — a 3f+1 vote, modelled, NOT built
# =====================================================================
# Byzantine fault tolerance is the problem of reaching agreement
# when some participants are not just crashed but *actively
# lying* — sending different answers to different people, or
# contradicting themselves. Crash faults (Phase 2 Raft) assume a
# node is either honest or silent; Byzantine faults assume a node
# can be malicious, which is why blockchains and safety-critical
# systems need BFT and ordinary databases do not.
#
# The classic result: to tolerate ``f`` Byzantine nodes you need
# ``n = 3f + 1`` nodes in total, and a decision needs a quorum of
# ``2f + 1`` matching votes. Why those numbers:
#
# * Any two quorums of 2f+1 out of 3f+1 nodes overlap in at least
#   f+1 nodes — so they overlap in at least one *honest* node.
#   That honest node is in both quorums, so the two quorums
#   cannot certify two different decisions. (With only 2f+1
#   nodes total, two quorums of f+1 could be disjoint and both
#   entirely Byzantine.)
# * A quorum of 2f+1 guarantees at least f+1 honest votes even
#   if all f faulty nodes vote for it — so a decision a quorum
#   backs cannot be something only the liars wanted.
#
# What is NOT built here, plainly: a full BFT system (PBFT /
# HotStuff) needs view changes, signed messages, a three-phase
# commit (pre-prepare / prepare / commit), and a leader-rotation
# protocol for when the leader itself is Byzantine. That is a
# course of its own, not a lab. What *is* here is the arithmetic
# and a vote-counting model, so the 3f+1 rule is something you
# can check in code rather than take on faith.


def bft_nodes_needed(f):
    """Total nodes needed to tolerate ``f`` Byzantine faults: 3f+1."""
    if f < 0:
        raise ValueError("f must be >= 0")
    return 3 * f + 1


def bft_quorum(f):
    """Votes needed to decide with ``f`` Byzantine faults: 2f+1."""
    if f < 0:
        raise ValueError("f must be >= 0")
    return 2 * f + 1


def bft_can_commit(votes_for, f):
    """True if ``votes_for`` matching votes are enough to decide.

    A decision is safe when at least 2f+1 nodes voted for the
    same value: even if all f faulty nodes are among them, f+1
    honest nodes still agree.
    """
    return votes_for >= bft_quorum(f)


def bft_honest_overlap(f):
    """Size of the guaranteed honest overlap between two quorums.

    Two quorums of 2f+1 in a 3f+1 system overlap in >= f+1 nodes,
    so at least one of the overlapping nodes is honest (at most f
    nodes are faulty). This overlap is what stops two different
    decisions both getting a quorum.
    """
    n, q = bft_nodes_needed(f), bft_quorum(f)
    return 2 * q - n  # == f + 1


def simulate_bft_vote(f, votes):
    """Model one vote: ``votes`` maps node id -> value it voted for.

    Returns ``(decision, honest_for, faulty_assumed)`` where
    ``decision`` is the value with a quorum, or ``None`` if no
    value reached 2f+1. ``faulty_assumed`` is just ``f`` — this
    model does not detect *which* nodes are faulty, it only
    counts: detecting liars needs signed messages and multiple
    rounds, which is exactly the part not built here.
    """
    counts = Counter(votes.values())
    for value, count in counts.most_common():
        if bft_can_commit(count, f):
            return value, count, f
    return None, 0, f
