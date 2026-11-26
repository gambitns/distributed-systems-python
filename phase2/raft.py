"""Build 2.3 -- Raft, in three slices, as a tick-driven simulation.

Raft is the answer to Build 2.1's split-brain: a leader is only a
leader if a MAJORITY of nodes voted for it in the current term, and
an entry is only committed once a majority has stored it. A minority
partition can therefore never elect a leader or commit anything, so
two sides can never disagree about committed history.

Slice A -- Election: terms, randomised election timeouts,
RequestVote, heartbeats. At most one leader per term, because each
node votes for at most one candidate per term and a leader needs a
majority.
Slice B -- Log replication: AppendEntries, the log-matching check
(prev_log_index / prev_log_term), commit index, and applying
committed entries to a state machine (here, a small dict).
Slice C -- Safety + membership: term / voted_for / log persisted to
disk (one directory per node), snapshots that compact the log, and
adding a node through the log itself.

The cluster is simulated in-process: a ``Cluster`` delivers messages
between ``RaftNode`` objects, can kill/restart nodes, and can
partition them 3/2. There are no real sockets and no wall-clock
sleeps -- time advances one ``tick()`` at a time, with randomised
timeouts drawn from a seeded RNG, so tests are deterministic and
fast. (Real Raft uses wall-clock timeouts; the logic is identical,
only the clock is fake here so we can fast-forward it.)

The state machine understands these log commands (tuples):
  ("set", key, value)            -- sm[key] = value
  ("del", key)                   -- drop sm[key] if present
  ("cas", key, expected, new)    -- set only if sm[key] == expected
  ("add_node", node_id)          -- membership change (slice C)
  ("noop",)                      -- used for linearizable reads (Build 2.4)
"""

import json
import random
from dataclasses import dataclass
from pathlib import Path

# A node only votes once per term, and a candidate needs a majority:
# that pair of rules is the whole of "one leader per term".


@dataclass
class Entry:
    """One log entry: the term it was written in, and its command."""

    term: int
    command: object = None


# -- JSON helpers: commands are tuples, JSON has none, so tag them. ----
def _encode(value):
    if isinstance(value, tuple):
        return {"__tuple__": [_encode(item) for item in value]}
    if isinstance(value, list):
        return [_encode(item) for item in value]
    if isinstance(value, dict):
        return {key: _encode(item) for key, item in value.items()}
    return value


def _decode(value):
    if isinstance(value, dict) and set(value) == {"__tuple__"}:
        return tuple(_decode(item) for item in value["__tuple__"])
    if isinstance(value, list):
        return [_decode(item) for item in value]
    if isinstance(value, dict):
        return {key: _decode(item) for key, item in value.items()}
    return value


def apply_command(command, sm):
    """Apply one committed log command to a state-machine dict ``sm``."""
    if not isinstance(command, tuple) or not command:
        return
    op = command[0]
    if op == "set" and len(command) == 3:
        sm[command[1]] = command[2]
    elif op == "del" and len(command) == 2:
        sm.pop(command[1], None)
    elif op == "cas" and len(command) == 4:
        if sm.get(command[1]) == command[2]:
            sm[command[1]] = command[3]
    elif op == "add_node":
        pass  # membership is handled by the node (it owns its peer list)
    # ("noop",) and anything else: intentionally no effect.


class RaftNode:
    """One Raft server. Follower, candidate, or leader.

    Persistent state (survives a restart via ``data_dir``):
    ``current_term``, ``voted_for``, the log, and the snapshot.
    Volatile state (rebuilt after a restart): ``commit_index``,
    ``last_applied``, the state machine, and the leader's
    ``next_index`` / ``match_index`` tables.
    """

    def __init__(self, node_id, peers, data_dir=None,
                 election_timeout=None, heartbeat_interval=2,
                 election_timeout_range=(5, 10), rng=None):
        self.id = node_id
        self.peers = list(peers)
        self.data_dir = Path(data_dir) if data_dir is not None else None
        # Election timing. If an ``rng`` is given, the timeout is
        # re-drawn from ``election_timeout_range`` every time the
        # timer resets -- that re-randomisation is what breaks the
        # synchronised-timeout livelock where two candidates keep
        # splitting the vote in the same term forever. (With a fixed
        # ``election_timeout`` and no rng, the timeout stays put:
        # useful for pinning behaviour in a test.)
        self._rng = rng
        self._election_timeout_range = election_timeout_range
        if election_timeout is None:
            election_timeout = (rng.randint(*election_timeout_range)
                                if rng is not None else 7)
        self.election_timeout = election_timeout  # ticks of silence -> elect
        self.heartbeat_interval = heartbeat_interval  # ticks between heartbeats
        # Persistent state.
        self.current_term = 0
        self.voted_for = None
        # log[0] is a dummy entry standing for the last snapshot boundary:
        # its term is last_included_term and its index is
        # last_included_index. Real entries follow it.
        self.log = [Entry(0, None)]
        self.last_included_index = 0
        self.last_included_term = 0
        self.snapshot = {}  # state machine as of last_included_index
        # Volatile state.
        self.state = "follower"
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.sm = {}          # the state machine: a plain dict
        self.votes = set()    # votes received while candidate
        self.election_elapsed = 0  # fresh node: timer starts now
        self.heartbeat_elapsed = 0
        self.next_index = {}  # leader only: next log index to send a peer
        self.match_index = {}  # leader only: highest replicated index/peer
        self.inbox = []       # messages delivered by the Cluster
        self.outbox = []      # (dest_id, message) waiting for delivery
        if self.data_dir is not None:
            self._load()

    # -- log indexing (1-based, snapshot-aware) -------------------------
    def last_log_index(self):
        return self.last_included_index + len(self.log) - 1

    def last_log_term(self):
        return self.log[-1].term

    def term_at(self, index):
        """Term of the entry at ``index``; None if it is compacted away."""
        if index == self.last_included_index:
            return self.last_included_term
        if index < self.last_included_index:
            return None
        return self.log[index - self.last_included_index].term

    def entry_at(self, index):
        return self.log[index - self.last_included_index]

    def _quorum(self):
        return (len(self.peers) + 1) // 2 + 1

    # -- persistence (slice C) -------------------------------------------
    def _state_file(self):
        return self.data_dir / "state.json"

    def _persist(self):
        if self.data_dir is None:
            return
        self.data_dir.mkdir(parents=True, exist_ok=True)
        payload = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [[e.term, _encode(e.command)] for e in self.log],
            "last_included_index": self.last_included_index,
            "last_included_term": self.last_included_term,
            "snapshot": self.snapshot,
            "last_applied": self.last_applied,
        }
        tmp = self._state_file().with_suffix(".tmp")
        tmp.write_text(json.dumps(payload), encoding="utf-8")
        tmp.replace(self._state_file())  # atomic: never a half-written file

    def _load(self):
        path = self._state_file()
        if not path.exists():
            return
        data = json.loads(path.read_text(encoding="utf-8"))
        self.current_term = data["current_term"]
        self.voted_for = data["voted_for"]
        self.log = [Entry(term, _decode(cmd)) for term, cmd in data["log"]]
        self.last_included_index = data["last_included_index"]
        self.last_included_term = data["last_included_term"]
        self.snapshot = data["snapshot"]
        self.last_applied = data["last_applied"]
        # Rebuild the state machine: snapshot + replay of the log up to
        # last_applied. Entries past last_applied were never committed,
        # so they stay unapplied and may still be overwritten.
        self.sm = dict(self.snapshot)
        for index in range(self.last_included_index + 1, self.last_applied + 1):
            apply_command(self.entry_at(index).command, self.sm)
        self.commit_index = self.last_applied

    # -- messaging --------------------------------------------------------
    def _send(self, dest, message):
        self.outbox.append((dest, message))

    def _broadcast(self, message):
        for peer in self.peers:
            self._send(peer, message)

    def handle(self, message):
        """Handle one delivered message. Replies go to ``outbox``."""
        kind = message["type"]
        if kind == "request_vote":
            self._on_request_vote(message)
        elif kind == "request_vote_resp":
            self._on_request_vote_resp(message)
        elif kind == "append_entries":
            self._on_append_entries(message)
        elif kind == "append_entries_resp":
            self._on_append_entries_resp(message)
        elif kind == "install_snapshot":
            self._on_install_snapshot(message)
        elif kind == "install_snapshot_resp":
            self._on_install_snapshot_resp(message)

    # -- timers (called once per Cluster tick) ---------------------------
    def _reset_election_timer(self):
        """Restart the election timer, drawing a fresh random timeout.

        Called whenever the node hears from a leader, votes, or starts
        an election of its own. Fresh draws keep nodes from timing
        out in lockstep round after round.
        """
        self.election_elapsed = 0
        if self._rng is not None:
            self.election_timeout = self._rng.randint(
                *self._election_timeout_range)

    def on_tick(self):
        self.election_elapsed += 1
        if self.state == "leader":
            self.heartbeat_elapsed += 1
            if self.heartbeat_elapsed >= self.heartbeat_interval:
                self.heartbeat_elapsed = 0
                self._send_heartbeats()
        elif self.election_elapsed >= self.election_timeout:
            self._start_election()

    # -- slice A: election -------------------------------------------------
    def _start_election(self):
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self._reset_election_timer()
        self._persist()  # term + vote must survive a crash mid-election
        if len(self.votes) >= self._quorum():
            self._become_leader()
            return
        self._broadcast({
            "type": "request_vote",
            "term": self.current_term,
            "candidate": self.id,
            "last_log_index": self.last_log_index(),
            "last_log_term": self.last_log_term(),
        })

    def _step_down(self, term):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._persist()
        self.state = "follower"
        self.leader_id = None
        self.votes = set()

    def _on_request_vote(self, msg):
        term, candidate = msg["term"], msg["candidate"]
        granted = False
        if term < self.current_term:
            pass  # stale candidate: refuse without a second thought
        else:
            if term > self.current_term:
                self._step_down(term)
            # Vote if we have not voted this term (or already voted for
            # this candidate) AND the candidate's log is at least as
            # up-to-date as ours. The log check is what stops a
            # stale node from winning and wiping committed entries.
            up_to_date = (
                msg["last_log_term"] > self.last_log_term()
                or (msg["last_log_term"] == self.last_log_term()
                    and msg["last_log_index"] >= self.last_log_index())
            )
            if (self.voted_for is None or self.voted_for == candidate) and up_to_date:
                granted = True
                self.voted_for = candidate
                self._reset_election_timer()  # voting counts as hearing from a leader
                self._persist()
        self._send(candidate, {
            "type": "request_vote_resp",
            "term": self.current_term,
            "voter": self.id,
            "granted": granted,
        })

    def _on_request_vote_resp(self, msg):
        if msg["term"] > self.current_term:
            self._step_down(msg["term"])
            return
        if self.state != "candidate" or msg["term"] != self.current_term:
            return
        if msg["granted"]:
            self.votes.add(msg["voter"])
            if len(self.votes) >= self._quorum():
                self._become_leader()

    def _become_leader(self):
        self.state = "leader"
        self.leader_id = self.id
        self.votes = set()
        # Optimistic start: assume each follower has everything, then
        # back off one index at a time on every rejection (slice B).
        self.next_index = {p: self.last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._send_heartbeats()  # announce immediately, don't wait

    # -- slice B: log replication -----------------------------------------
    def append_command(self, command):
        """Leader only: append a client command. Returns its log index."""
        if self.state != "leader":
            raise RuntimeError(f"{self.id} is not the leader")
        self.log.append(Entry(self.current_term, command))
        self._persist()
        self._send_heartbeats()
        return self.last_log_index()

    def _send_heartbeats(self):
        """AppendEntries to every peer (heartbeat when nothing is new)."""
        for peer in self.peers:
            nxt = self.next_index.get(peer, self.last_log_index() + 1)
            if nxt <= self.last_included_index:
                # Follower is behind our snapshot: send the snapshot.
                self._send(peer, {
                    "type": "install_snapshot",
                    "term": self.current_term,
                    "leader": self.id,
                    "last_included_index": self.last_included_index,
                    "last_included_term": self.last_included_term,
                    "data": dict(self.snapshot),
                })
                continue
            prev_index = nxt - 1
            entries = [
                [self.entry_at(i).term, _encode(self.entry_at(i).command)]
                for i in range(nxt, self.last_log_index() + 1)
            ]
            self._send(peer, {
                "type": "append_entries",
                "term": self.current_term,
                "leader": self.id,
                "prev_log_index": prev_index,
                "prev_log_term": self.term_at(prev_index),
                "entries": entries,
                "leader_commit": self.commit_index,
            })

    def _on_append_entries(self, msg):
        term = msg["term"]
        if term < self.current_term:
            self._send(msg["leader"], self._ae_resp(term, False, 0))
            return
        if term > self.current_term:
            self._step_down(term)
        self.state = "follower"
        self.leader_id = msg["leader"]
        self._reset_election_timer()  # a live leader resets our timer
        prev_index = msg["prev_log_index"]
        # Log-matching check: do we have an entry at prev_log_index
        # with exactly prev_log_term? If not, reject and the leader
        # backs up and retries -- this is what repairs diverged logs.
        if prev_index < self.last_included_index:
            ok = True  # already compacted past this point: nothing to check
        elif prev_index == self.last_included_index:
            ok = msg["prev_log_term"] == self.last_included_term
        elif prev_index > self.last_log_index():
            ok = False
        else:
            ok = self.term_at(prev_index) == msg["prev_log_term"]
        if not ok:
            self._send(msg["leader"], self._ae_resp(term, False, 0))
            return
        # Merge the entries: truncate at the first conflict, then append.
        # Entries at or below our snapshot boundary are already applied
        # (or compacted away): skip them, never try to splice them in.
        index = prev_index
        changed = False
        for term_e, cmd_e in msg["entries"]:
            index += 1
            if index <= self.last_included_index:
                continue
            entry = Entry(term_e, _decode(cmd_e))
            if index <= self.last_log_index():
                if self.term_at(index) != entry.term:
                    del self.log[index - self.last_included_index:]
                    self.log.append(entry)
                    changed = True
            else:
                self.log.append(entry)
                changed = True
        if changed:
            self._persist()
        if msg["leader_commit"] > self.commit_index:
            self.commit_index = min(msg["leader_commit"], self.last_log_index())
            self._apply_committed()
        self._send(msg["leader"], self._ae_resp(term, True, index))

    def _ae_resp(self, term, success, match_index):
        return {
            "type": "append_entries_resp",
            "term": self.current_term,
            "follower": self.id,
            "success": success,
            "match_index": match_index,
        }

    def _on_append_entries_resp(self, msg):
        if self.state != "leader":
            return
        if msg["term"] > self.current_term:
            self._step_down(msg["term"])
            return
        if msg["term"] != self.current_term:
            return
        peer = msg["follower"]
        if msg["success"]:
            self.match_index[peer] = msg["match_index"]
            self.next_index[peer] = msg["match_index"] + 1
            self._advance_commit()
        else:
            # Back off one index and retry; repeated rejections walk
            # the follower's log back to the last point of agreement.
            # The floor is last_included_index itself: reaching it
            # makes the next heartbeat send an InstallSnapshot instead
            # of AppendEntries, which is the only way to repair a
            # follower that is behind our snapshot.
            nxt = self.next_index.get(peer, self.last_log_index() + 1)
            floor = max(1, self.last_included_index)
            self.next_index[peer] = max(floor, nxt - 1)
            self._send_heartbeats()

    def _advance_commit(self):
        # Commit the highest N such that a majority stores N and N is
        # from OUR term. (Entries from older terms only commit once a
        # current-term entry after them commits -- counting them
        # directly would be unsafe.)
        for n in range(self.last_log_index(), self.commit_index, -1):
            if self.term_at(n) != self.current_term:
                continue
            stored = 1 + sum(1 for p in self.peers
                             if self.match_index.get(p, 0) >= n)
            if stored >= self._quorum():
                self.commit_index = n
                self._apply_committed()
                return

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.entry_at(self.last_applied).command
            apply_command(command, self.sm)
            if isinstance(command, tuple) and command[:1] == ("add_node",):
                new_id = command[1]
                if new_id != self.id and new_id not in self.peers:
                    self.peers.append(new_id)
        self._persist()

    # -- slice C: snapshots + membership ------------------------------------
    def take_snapshot(self):
        """Compact the log up to ``last_applied`` into a snapshot.

        The snapshot IS the state machine at that point; the log keeps
        only entries after it. Returns False if there is nothing new
        to compact.
        """
        if self.last_applied <= self.last_included_index:
            return False
        self.snapshot = dict(self.sm)
        self.last_included_term = self.term_at(self.last_applied)
        self.log = [Entry(self.last_included_term, None)] + [
            self.entry_at(i) for i in range(self.last_applied + 1,
                                            self.last_log_index() + 1)
        ]
        self.last_included_index = self.last_applied
        self._persist()
        return True

    def _on_install_snapshot(self, msg):
        term = msg["term"]
        if term < self.current_term:
            return
        if term > self.current_term:
            self._step_down(term)
        self.state = "follower"
        self.leader_id = msg["leader"]
        self._reset_election_timer()
        if msg["last_included_index"] <= self.commit_index:
            # We already have everything in this snapshot; ignore it.
            self._send(msg["leader"], {
                "type": "install_snapshot_resp",
                "term": self.current_term,
                "follower": self.id,
                "success": True,
                "match_index": self.last_log_index(),
            })
            return
        self.last_included_index = msg["last_included_index"]
        self.last_included_term = msg["last_included_term"]
        self.snapshot = dict(msg["data"])
        self.sm = dict(msg["data"])
        self.log = [Entry(self.last_included_term, None)]
        self.commit_index = self.last_applied = self.last_included_index
        self._persist()
        self._send(msg["leader"], {
            "type": "install_snapshot_resp",
            "term": self.current_term,
            "follower": self.id,
            "success": True,
            "match_index": self.last_included_index,
        })

    def _on_install_snapshot_resp(self, msg):
        if self.state != "leader" or msg["term"] != self.current_term:
            return
        peer = msg["follower"]
        self.match_index[peer] = msg["match_index"]
        self.next_index[peer] = msg["match_index"] + 1
        self._advance_commit()


class Cluster:
    """An in-process Raft cluster: delivers messages, kills, partitions.

    ``election_timeout_range`` is the range of randomised timeouts
    (in ticks) handed out per node from a seeded RNG -- and, crucially,
    re-drawn from that range every time a node's election timer
    resets. Fixed timeouts would let two nodes time out in lockstep
    and split the vote in the same term forever; re-drawing breaks
    the synchrony. Pass ``timeouts={id: n}`` to pin every node's
    timeout exactly (no re-randomisation) instead.
    """

    def __init__(self, node_ids, seed=1, data_dir=None,
                 election_timeout_range=(5, 10), heartbeat_interval=2,
                 timeouts=None):
        self.rng = random.Random(seed)
        self.data_dir = Path(data_dir) if data_dir is not None else None
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout_range = election_timeout_range
        self.nodes = {}
        for nid in node_ids:
            self.nodes[nid] = self._make_node(
                nid, [x for x in node_ids if x != nid],
                timeouts.get(nid) if timeouts else None)
        self.groups = [set(node_ids)]  # one group = no partition
        self.alive = set(node_ids)
        self.now = 0

    def _make_node(self, node_id, peers, timeout=None):
        data_dir = self.data_dir / str(node_id) if self.data_dir else None
        if timeout is not None:
            # Pinned timeout: no re-randomisation (for exact tests).
            return RaftNode(node_id, peers, data_dir=data_dir,
                            election_timeout=timeout,
                            heartbeat_interval=self.heartbeat_interval)
        # Otherwise the node shares the cluster RNG and re-draws its
        # timeout from the range on every timer reset (see RaftNode).
        return RaftNode(node_id, peers, data_dir=data_dir,
                        election_timeout=None,
                        election_timeout_range=self.election_timeout_range,
                        rng=self.rng,
                        heartbeat_interval=self.heartbeat_interval)

    # -- topology ---------------------------------------------------------
    def reachable(self, a, b):
        return any(a in g and b in g for g in self.groups)

    def partition(self, groups):
        """Split the cluster, e.g. ``partition([{"n1","n2","n3"}, {"n4","n5"}])``."""
        self.groups = [set(g) for g in groups]

    def heal(self):
        self.groups = [set(self.nodes)]

    def kill(self, node_id):
        """Crash a node: it stops ticking and its messages are dropped."""
        self.alive.discard(node_id)
        node = self.nodes[node_id]
        node.inbox.clear()
        node.outbox.clear()

    def restart(self, node_id):
        """Restart a node from disk: a fresh object, persistent state reloaded."""
        peers = [nid for nid in self.nodes if nid != node_id]
        self.nodes[node_id] = self._make_node(node_id, peers)
        self.alive.add(node_id)

    def add_node(self, node_id):
        """Add a node to the cluster, via a committed log entry.

        The new node starts with an empty log; the leader replicates
        (or snapshots) it up to date. Returns the new node.
        """
        if node_id in self.nodes:
            raise ValueError(f"{node_id} is already in the cluster")
        peers = list(self.nodes)
        node = self._make_node(node_id, peers)
        self.nodes[node_id] = node
        self.alive.add(node_id)
        leader = self.leader()
        if leader is not None:
            self.groups = [g | {node_id} if leader in g else g
                           for g in self.groups]
            self.submit(("add_node", node_id))
        else:
            self.groups = [g | {node_id} for g in self.groups]
        return node

    # -- simulation -------------------------------------------------------
    def _flush_outboxes(self):
        for node in list(self.nodes.values()):
            if node.id not in self.alive:
                node.outbox.clear()
                continue
            outbox, node.outbox = node.outbox, []
            for dest, message in outbox:
                if dest in self.alive and self.reachable(node.id, dest):
                    self.nodes[dest].inbox.append(message)
                # else: dropped -- partition or crash eats the message

    def tick(self, n=1):
        """Advance simulated time ``n`` steps: timers, delivery, handling."""
        for _ in range(n):
            self.now += 1
            for nid in list(self.alive):
                self.nodes[nid].on_tick()
            self._flush_outboxes()
            for nid in list(self.alive):
                node = self.nodes[nid]
                inbox, node.inbox = node.inbox, []
                for message in inbox:
                    node.handle(message)
            self._flush_outboxes()  # replies wait in inboxes for next tick

    def run_until(self, predicate, max_ticks=200):
        """Tick until ``predicate()`` is true or ``max_ticks`` pass."""
        for _ in range(max_ticks):
            if predicate():
                return True
            self.tick()
        return predicate()

    # -- inspection / client API -------------------------------------------
    def leaders(self):
        return sorted(nid for nid, node in self.nodes.items()
                      if nid in self.alive and node.state == "leader")

    def leader(self):
        """The leader a client should talk to: the highest-term one.

        During a partition there can briefly be two nodes calling
        themselves leader (the stranded old one, and the newly
        elected one). The new one has the higher term, and it is the
        only one that can commit -- so a client that can reach the
        whole cluster follows the highest term. A client that can
        only reach the minority side cannot see this leader at all;
        see ``RaftKV.set_via`` for that case.
        """
        found = self.leaders()
        if not found:
            return None
        return max(found, key=lambda nid: (self.nodes[nid].current_term, nid))

    def submit(self, command):
        """Append ``command`` to the leader's log. Returns its index, or None."""
        leader = self.leader()
        if leader is None:
            return None
        return self.nodes[leader].append_command(command)

    def entry_committed(self, index):
        """True once any node has committed log index ``index``."""
        return any(node.commit_index >= index for node in self.nodes.values())

    def state_machines(self):
        """{node_id: copy of its applied state machine} (live nodes only)."""
        return {nid: dict(node.sm) for nid, node in self.nodes.items()
                if nid in self.alive}

    def logs(self):
        """{node_id: [(term, command), ...]} of each live node's full log."""
        result = {}
        for nid, node in self.nodes.items():
            if nid not in self.alive:
                continue
            entries = [(node.term_at(i), node.entry_at(i).command)
                       for i in range(node.last_included_index + 1,
                                      node.last_log_index() + 1)]
            result[nid] = entries
        return result
