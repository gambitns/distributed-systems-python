# Phase 2 — Agreement: Leader Election, CRDTs, Raft, and a KV Store

Phase 1 was about one node talking to the world. Phase 2 is about
several nodes agreeing with each other — the hard part of distributed
systems. Four builds, in order, each one fixing the problem the
previous one leaves open:

| Build | File | Question it answers |
|-------|------|----------------------|
| 2.1 | `phase2/leader_election.py` | Who is in charge? (Naive answer — and why it breaks.) |
| 2.2 | `phase2/crdts.py` | Can we agree *without* a leader at all? |
| 2.3 | `phase2/raft.py` | How do we agree *with* a leader, safely? (Raft) |
| 2.4 | `phase2/kv.py` | What does all that buy a real key-value store? |

Everything runs in-process and tick-driven: there are no sockets
and no wall-clock sleeps. One `tick()` advances simulated time one
step for the whole cluster, so you can fast-forward elections,
partitions, and crashes deterministically. Run the tests with:

```
.venv/bin/python -m pytest tests/test_phase2.py -q
```

This is reading material, not homework: read each build, run its
demo in your head (or in a REPL), and notice what breaks when a
piece is removed. The checkpoint at the end is a prediction
exercise, not an assignment.

---

## Build 2.1 — Naive leader election (the broken version)

**File:** `phase2/leader_election.py`
**Classes:** `NaiveNode`, `NaiveCluster`, plus `demo_split_brain()`

### The idea

One node is the leader. It sends a heartbeat every tick. Any
follower that hears nothing for `timeout` ticks declares itself the
new leader. That is the whole algorithm, and it works fine — until
the network misbehaves.

```
tick 1          tick 2          tick 3
 n1 ──hb──> n2   n1 ──hb──> n2   n1 ──hb──> n2
 n1 ──hb──> n3   n1 ──hb──> n3   n1 ──hb──> n3
 n1 ──hb──> n4   n1 ──hb──> n4   n1 ──hb──> n4
 n1 ──hb──> n5   n1 ──hb──> n5   n1 ──hb──> n5
 leader: n1      leader: n1      leader: n1
```

Kill the leader and the followers time out, claim leadership, and
the highest-id claimant's heartbeat steps the rest down. One
leader again. So far, so good.

### The failure: split-brain

A follower cannot tell a *dead* leader from a *partitioned* one.
Silence looks exactly the same in both cases. So partition the
cluster 3/2:

```
 BEFORE partition          PARTITION 3/2              AFTER heal
 ┌─────────────────┐       ┌───────────┐ ┌────────┐   ┌─────────────────┐
 │ n1 LEADER       │       │ n1 LEADER │ │ n5     │   │ n5 LEADER       │
 │ n2 n3 n4 n5     │  ──▶  │ n2 n3     │ │ n4     │   │ n1 n2 n3 n4     │
 └─────────────────┘       └───────────┘ └────────┘   └─────────────────┘
   one leader                TWO leaders                one leader again
   (correct)                 (split-brain!)             ...but the damage
                                                        is already done
```

Each side stops hearing the other side's heartbeats, so each side
elects its own leader — `demo_split_brain()` returns exactly this:
before `["n1"]`, during `["n1", "n5"]`, after `["n5"]`. Healing
merges them (highest id wins), but any writes the two leaders
accepted while split are now in conflict, and one side's work is
silently lost. There is no term, no vote, and no quorum here, so
nothing can tell the two leaders apart.

### What breaks if you remove a piece

- **Remove heartbeats:** followers time out immediately and every
  node declares itself leader at once.
- **Remove timeouts:** a dead leader is never noticed; the cluster
  is leaderless forever.
- **Remove the highest-id tie-break:** after a leader death, several
  nodes stay leaders permanently instead of converging to one.

### Real-world use

Kubernetes leader election (controller-manager, scheduler) is this
shape with a safety net: the "heartbeat" is a lease object in etcd,
and the lease itself is guarded by consensus, so two leaders cannot
both hold it. The naive version is what you get if you build the
heartbeat part and skip the consensus part — which is why this
build is labelled broken, and why Build 2.3 exists.

---

## Build 2.2 — CRDTs: agreement without a leader

**File:** `phase2/crdts.py`
**Classes:** `GCounter`, `ORSet`, plus `merge_all()`

### The idea

Some data does not need a leader at all. A CRDT (Conflict-free
Replicated Data Type) is a structure where every replica can be
updated on its own, and any two replicas can be merged — in any
order — and still end up identical. The guarantee is three words:
merge is **commutative** (A+B == B+A), **associative**
((A+B)+C == A+(B+C)), and **idempotent** (A+A == A). The tests check
all three by merging replicas in every possible order.

### G-counter (grow-only counter)

Each replica owns one slot and only ever increments its own slot.
Merge takes the element-wise maximum.

```
replica A: {A: 3}        replica B: {B: 5}        replica C: {C: 1}

A merge B  ->  {A: 3, B: 5}  ->  value 8
B merge A  ->  {A: 3, B: 5}  ->  value 8      (same either way)

A merges B twice  ->  still {A: 3, B: 5}       (idempotent)
```

Why the max is safe: two replicas never write to the same slot, so
taking the bigger number per slot can never lose an increment.
What you give up: the counter can only grow. A decrement would need
a second counter (a PN-counter: one G-counter up, one down).

### OR-set (observed-remove set)

Each `add` stamps the element with a globally unique tag
(`"replica:counter"`). A `remove` only deletes the tags it has
actually *seen* — it records them as tombstones. Merge unions the
adds, unions the tombstones, and drops tombstoned tags.

```
A adds "x" (tag a:1)          B merges A, then adds "x" (tag b:1)
A removes "x"  -> tombstones {a:1}

merge(A, B):
  adds      = {x: {a:1, b:1}}
  tombstones = {a:1}
  live tags = {b:1}  ->  "x" is PRESENT
```

The concurrent add wins, because the remover never saw the new
tag. That is correct OR-set behaviour, not a bug: without tags, a
remove could not tell the "x" added *before* it from the "x" added
*at the same time* as it.

### What breaks if you remove a piece

- **G-counter, merge with sum instead of max:** a merged replica
  double-counts, and merging twice inflates the total forever.
- **G-counter, two replicas sharing one slot:** increments overwrite
  each other and counts go missing.
- **OR-set, remove deletes the element instead of its tags:** a
  concurrent add is silently erased on merge — the exact data loss
  the tags exist to prevent.
- **OR-set, tags not unique:** two adds share a tag, one remove
  kills both, and an element vanishes that should have survived.

### Real-world use

- **Collaborative editing / shared documents:** the same idea as
  Figma and Google Docs presence — concurrent edits merge instead
  of one writer's work overwriting the other's.
- **Riak (and other AP stores):** OR-sets and counters are the
  store's native multi-writer types; replicas accept writes during
  a partition and converge when it heals.
- **Counting across data centres:** "how many likes / views total"
  is a G-counter; losing an increment to a conflict would be worse
  than a briefly stale total.

The limit to remember: CRDTs work when the merge rule can be made
to commute. A bank balance cannot — subtracting from a shared
balance needs ordering, which needs consensus. That is Build 2.3.

---

## Build 2.3 — Raft, in three slices

**File:** `phase2/raft.py`
**Classes:** `RaftNode`, `Entry`, `Cluster`

Raft is the answer to Build 2.1's split-brain. Two rules do almost
all the work:

1. A leader is only a leader if a **majority** voted for it in the
   current **term**. A minority partition cannot elect anyone.
2. An entry is only **committed** once a majority has stored it.
   Committed entries never disappear — a later leader must contain
   them, because any two majorities overlap in at least one node.

```
5 nodes, term 4:            3/2 partition, term 4 vs term 5:

n1 ─┐                        ┌─ n1 (leader, term 4)
n2 ─┼─ majority (3/5)        │  n2          STUCK: no majority,
n3 ─┘   can elect/commit     │  n3          cannot commit anything
n4                               ─── ✕ ───
n5                           └─ n4 (leader, term 5)
                                 n5          CAN elect + commit
```

### Slice A — Election

Terms, randomised election timeouts, RequestVote, heartbeats.

```
follower ──(no heartbeat for timeout)──> candidate
   ▲                                        │
   │                     RequestVote          │ majority of votes
   └────── AppendEntries ── leader ◀──────────┘
              (term >= mine: step down)
```

- A node votes for **at most one candidate per term**
  (`voted_for`, persisted to disk), so two candidates cannot both
  reach a majority in the same term: at most one leader per term.
- A voter only votes for a candidate whose log is **at least as
  up-to-date** as its own (higher last term, or same term and at
  least as long). That is what stops a stale node from winning an
  election and wiping committed entries.
- Election timeouts are **re-drawn from a range on every reset**
  (seeded RNG, so tests are deterministic). Fixed timeouts are a
  real bug we hit while building this: two nodes with the same
  timeout kept timing out in lockstep and splitting the vote in
  the same term forever — a deterministic livelock in a 4-node
  cluster after adding a node. Re-drawing the timeout breaks the
  synchrony, which is why real Raft randomises it.

### Slice B — Log replication

AppendEntries, the log-matching check, commit index, apply.

```
leader n1, log: [1:a] [1:b] [2:c]          follower n2, log: [1:a] [1:b]
   ── AppendEntries ──>  prev_log_index=2, prev_log_term=1, entries=[(2,c)]
   <── success, match_index=3 ──
   majority stores index 3  ──>  commit_index=3  ──>  apply c to state machine
```

- The **log-matching check** (`prev_log_index` / `prev_log_term`)
  is the repair mechanism: if a follower's log disagrees at the
  previous index, it rejects, and the leader backs `next_index` up
  one entry at a time until the logs agree, then overwrites the
  conflicting suffix. Diverged logs converge; they are never
  merged.
- The leader only advances `commit_index` for entries from **its
  own term**. An old-term entry commits only as a side effect of a
  current-term entry committing after it. Counting old-term entries
  directly would be unsafe — a later leader could overwrite them.
- Committed entries are applied in order to a state machine (here
  a plain dict): `("set", k, v)`, `("del", k)`,
  `("cas", k, expected, new)`, `("noop",)`.

### Slice C — Safety + membership

Persistence, snapshots, adding a node.

- **Persistence:** `current_term`, `voted_for`, the log, and the
  snapshot are written to `<data_dir>/<node_id>/state.json`
  (atomically: write-temp-then-rename, so a crash mid-write never
  leaves a half-written file) on every change. Restarting a node
  rebuilds its state machine from snapshot + log replay. Without
  this, a restarted node could vote twice in one term and break
  the one-leader-per-term guarantee.
- **Snapshots:** `take_snapshot()` compacts the log up to
  `last_applied` into the state machine itself, keeping only the
  last included index/term as a boundary marker. A follower that
  is behind the snapshot gets `InstallSnapshot` instead of
  `AppendEntries` — the leader falls back to it automatically when
  `next_index` backs up to the snapshot boundary.
- **Membership:** adding a node is itself a log entry
  `("add_node", id)`. Once committed and applied, every node adds
  the newcomer to its peer list, and the leader replicates (or
  snapshots) the new node up to date. Membership changes through
  the log, so every node agrees on *when* the cluster grew.

### What breaks if you remove a piece

- **Remove `voted_for` persistence:** a restarted node votes twice
  in one term; two leaders in one term; split-brain returns.
- **Remove the log up-to-date check:** a stale node can win an
  election and its short log overwrites committed entries on the
  followers. Committed data disappears.
- **Remove the log-matching check:** a leader happily appends after
  a diverged suffix, and replicas end up with different histories
  for the same index.
- **Remove the current-term rule for commit:** an old-term entry
  can be counted as committed and then overwritten by a new leader.
- **Remove randomised timeouts:** the split-vote livelock above —
  no leader for hundreds of ticks in an even-sized cluster.
- **Remove snapshots:** the log grows forever, and a node that was
  down for a long time can never catch up (or takes forever to).

### Real-world use

- **etcd (Kubernetes' brain), Consul, CockroachDB, TiKV:** all run
  Raft (or a Raft descendant) to keep a consistent log. Every
  Kubernetes object you create is a committed Raft entry in etcd.
- **Anything with "strongly consistent replicated state":** if the
  marketing says "linearizable", there is a consensus log like this
  underneath.

---

## Build 2.4 — A linearizable KV store on Raft (and primary-backup)

**File:** `phase2/kv.py`
**Classes:** `RaftKV`, `PrimaryBackupKV`, `Unavailable`, `NotPrimary`

Same key, same partition, two opposite outcomes. That is the demo.

### RaftKV — refuse rather than guess

Every operation goes through the replicated log. `set` appends
`("set", k, v)` and waits for it to commit. `get` appends a
`("noop",)` and waits for *that* to commit before reading — the
no-op proves the leader is still the leader at commit time, so a
deposed leader cut off by a partition cannot serve a stale read.
`cas` checks the expected value at apply time, so all replicas
agree on whether the swap happened.

```
client ── set("x", 1) ──> leader ── log ──> majority ──> COMMITTED ──> True

partition 3/2, leader stranded in the minority:
client ── set("x", 2) ──> stranded leader ── log (nobody acks)
        ... entry can never commit ...
        ──> Unavailable("did not commit within N ticks")
```

The refusal is the feature. A minority side that kept accepting
writes would be Build 2.1's split-brain with a nicer API.

### PrimaryBackupKV — fast, simple, unsafe under partition

One primary takes writes and ships them to backups asynchronously
(`tick()` delivers the queued replication). There is no quorum
anywhere, so a partitioned primary keeps accepting writes nobody
else can see. `failover()` picks a new primary from the largest
reachable group — and does **not** tell the old one, so for a while
two nodes both believe they are primary:

```
partition:  [p1]  |  [b2, b3]      failover -> b2 is the new primary
stale client writes x=1 to p1     (accepted! p1 still thinks it's primary)
new client writes x=2 to b2       (replicated to b3)
heal: winner b2's data wins  ->  x=2 everywhere; the x=1 write is LOST
```

The test asserts the divergence *before* healing (`p1` reads 1,
`b2` reads 2) and the loss after it.

### What breaks if you remove a piece

- **RaftKV, reads without the no-op:** a stale leader answers
  from old state; reads stop being linearizable even though writes
  are fine.
- **RaftKV, wait-for-commit removed:** `set` returns before the
  entry is committed; a leader crash right after can lose the
  "successful" write.
- **Primary-backup, async replication removed (make it sync):**
  writes get slower but the partition failure stays — the primary
  still accepts writes it cannot replicate, it just blocks doing so.
- **Primary-backup, failover without a fence:** the old primary
  keeps serving after failover — this demo, every time.

### Real-world use

- **RaftKV:** etcd's key-value API is literally this; so is
  Consul's KV. Any system that promises "a write that returns
  success will survive a leader crash" is doing some version of
  this.
- **Primary-backup:** classic database replication (MySQL
  primary/replica, Postgres streaming replication, Redis
  replica-of). It is the right choice when availability during a
  partition matters more than never losing a write — and the wrong
  choice when it does not. Knowing which side of that trade-off
  you are on is the point of comparing them.

---

## Phase 2 checkpoint — "Partition my Raft cluster"

Do this as a prediction exercise, then check yourself against the
code and the tests. No code to write.

**Setup in your head (or in a REPL):** a 5-node Raft cluster,
`n1`–`n5`, healthy, leader `n3`, a few entries committed. Now
partition it 3/2: `{n1, n2, n3}` on one side, `{n4, n5}` on the
other. Predict, before running anything:

1. Which side elects a leader, and why can the other side not?
   (Hint: count votes. A leader needs 3 of 5.)
2. A client offers a write to the minority side's old leader.
   What happens to that entry — is it ever committed, and what
   happens to it when the partition heals?
3. A client offers a write to the majority side. Does it commit?
   What does the minority side's state machine look like while
   this is happening?
4. The partition heals. Whose log wins, and why is no committed
   entry lost in the merge?
5. Now the same 3/2 split, but with the naive election from Build
   2.1 instead of Raft. What is different, and which writes are
   lost?

**Answers (check after predicting):**

1. The 3-node side elects a leader (it holds a majority); the
   2-node side cannot — two votes can never reach a quorum of 3.
   The old leader, if stranded in the minority, stays "leader"
   but is powerless: no majority will ever acknowledge its entries.
2. The minority entry sits uncommitted in the stranded leader's
   log forever. On healing, the new leader's AppendEntries carry
   a higher term; the old leader steps down, and the log-matching
   check truncates the uncommitted entry away. It never appears in
   any state machine. (Tests: `test_raft_kv_minority_side_refuses_writes`,
   `test_raft_minority_side_cannot_commit`.)
3. Yes — the majority side commits normally; the minority side's
   state machine simply stops advancing at the last entry committed
   before the split. It is stale, not wrong.
4. The majority side's log wins, because every committed entry is
   on a majority, and any two majorities overlap — so the new
   leader's log necessarily contains all committed entries, and
   the log-matching check repairs everyone else to match it.
5. With naive election, *both* sides elect a leader and *both*
   accept writes. On healing, the higher-id leader wins and the
   other side's writes vanish — including writes a client was told
   had succeeded. That is exactly what Raft's quorum rule exists
   to prevent.

If you can answer all five without looking, you have Phase 2. The
next phase builds on this log: replication of larger state, and
what happens when the log itself becomes the bottleneck.
