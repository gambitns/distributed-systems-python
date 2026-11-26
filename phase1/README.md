# Phase 1 — Talk, Identify, Spread, Order

*Reading chunks, not homework. Read each build in order, run the
code in your head (or in a REPL), and break it with the tests in
`tests/test_phase1.py`. Nothing here needs the internet, a cloud
account, or another machine — everything runs on your laptop.*

Phase 1 answers four questions, in the order a real system has
to answer them:

1. **How do nodes talk?** — Build 1.1, the echo node.
2. **How do nodes name things?** — Build 1.2, unique IDs.
3. **How does news spread with no broadcaster?** — Build 1.3, gossip.
4. **How do nodes agree what happened first?** — Build 1.4, logical clocks.

---

## Build 1.1 — Echo node (`phase1/echo_node.py`)

A node is a process. It reads one JSON message per line from
stdin and writes one JSON reply per line to stdout.

```
client                          n1
   |  {"type":"echo",             |
   |   "msg_id":1,                |
   |   "echo":"hello"}   ------>  |
   |                              |  handle_message()
   |  {"type":"echo_ok",          |
   |   "in_reply_to":1,           |
   |   "echo":"hello"}   <------  |
```

Why this shape? A line of JSON is the simplest possible wire
format: no sockets to configure, no ports to open, and a test
can feed the node canned input and read canned output. The
real systems later in the course (the log server, gRPC, Raft)
all keep this same idea — a message in, a reply out — and only
change the transport underneath it.

Two details matter, and both return in later phases:

- **`in_reply_to`** — the reply carries the original `msg_id`,
  so the client can match a reply to its request even if replies
  arrive late, out of order, or twice. Without it, a slow reply
  is indistinguishable from a reply to a different request.
- **Echo is idempotent** — repeating it changes nothing. That is
  why a duplicated `echo_ok` is harmless here. Most real
  operations are *not* idempotent (charging a card twice is a
  bug, not a shrug), which is exactly why later builds need
  dedup and IDs.

**Use case:** every request/response protocol you have ever
used — HTTP, RPC, a database driver — is this shape with a
fancier transport.

**What breaks if you remove it:** without `in_reply_to`, the
client cannot tell which reply belongs to which request. With
two requests in flight, a delayed reply gets matched to the
wrong one, and the client acts on the wrong answer.

**Try it:**

```python
from phase1.echo_node import handle_message
handle_message({"src": "c", "dest": "n1",
                "body": {"type": "echo", "msg_id": 1, "echo": "hi"}})
# -> {"src": "n1", "dest": "c",
#     "body": {"type": "echo_ok", "in_reply_to": 1, "echo": "hi"}}
```

---

## Build 1.2 — Unique IDs (`phase1/unique_ids.py`)

Every node must mint IDs that never collide, without asking a
central server — because the central server is a single point
of failure, and a slow one at that. Three answers, weakest to
strongest:

### 1. `uuid4` — random, no coordination

```python
new_uuid()  # '3f7a...c21e' — 128 random bits
```

Collision odds are negligible, and nothing needs to agree with
anything else. The price: the ID carries no information. You
cannot sort UUIDs by time, you cannot tell which node made one,
and you cannot tell which of two IDs came first.

**Use case:** request IDs, tracing IDs, anything where
uniqueness is enough and order does not matter.

### 2. Node-prefixed counter — `"n1-000042"`

```python
NodeCounter("n1").next_id()  # 'n1-000001', 'n1-000002', ...
```

Human-readable and ordered *per node*. It breaks in two ways:
if two nodes accidentally share a name, their IDs collide; and
if a node restarts and forgets its counter, it re-issues IDs
it already used. Persist the counter or do not trust it.

**Use case:** log lines, debugging, anything a human reads.

### 3. Snowflake — time + node + sequence in one 64-bit integer

```
 41 bits | 10 bits | 12 bits
 millis  | node_id | sequence
 since   | 0..1023 | 0..4095
 epoch   |         | per ms

 id = (ms << 22) | (node_id << 12) | seq
```

```
 ms = 1000, node = 3, seq = 0

  1000 << 22  =  0000001111101000 0000000000 000000000000
  node 3<< 12 =  0000000000000000 0000000011 000000000000
  seq 0       =  0000000000000000 0000000000 000000000000
  ------------------------------------------------------
  id          =  4194308099  (decodes back to 1000, 3, 0)
```

Why pack it this way? Time first means IDs sort in roughly
the order they were created — so a database can use the ID as
its sort key and new rows land at the end instead of scattered
randomly through the index. Node next means two nodes minting
in the same millisecond never collide. Sequence last means one
node can mint 4096 IDs per millisecond before it has to wait.

**Use cases:** Twitter's Snowflake (the original), Discord's
snowflakes, Instagram's IDs — every large system that needs
ordered, unique, decentralised IDs uses this shape.

**Failure modes:**

- **Clock moves backwards** (NTP correction, a node whose
  clock is skewed): the `ms` part goes backwards and new IDs
  could collide with ones already issued. This code raises
  `ValueError` and refuses. Silently minting would be worse —
  a duplicate ID is a silent data corruption.
- **More than 4096 IDs in one millisecond:** the 12-bit
  sequence overflows. This code raises `ValueError`. The
  production alternative is to *wait* for the next
  millisecond and reset the sequence to 0 — friendlier, but it
  hides overload. Raising makes the limit visible.

**What breaks if you remove it:** without the node bits, two
nodes minting at the same millisecond collide. Without the
sequence bits, one node minting twice in a millisecond
collides. Without the time bits, IDs lose their ordering and
every "show me the latest 10" query needs a separate
timestamp column.

**Try it:**

```python
from phase1.unique_ids import Snowflake
gen = Snowflake(node_id=3)
gen.next_id()
Snowflake.decode(gen.next_id())  # (ms, 3, 1)
```

---

## Build 1.3 — Gossip (`phase1/gossip.py`)

Nobody announces anything to everyone. Each node that knows a
rumour picks a random peer each round and tells them.

```
 round 0:  n0 knows            1 knower
 round 1:  n0 -> n7            2 knowers
 round 2:  n0 -> n3, n7 -> n9  4 knowers
 round 3:  ...                 8 knowers
 round 4:  ...                 9 knowers (n5 is dead)
```

Knowers roughly double each round, so a cluster of N nodes
converges in about log2(N) rounds — 10 nodes in ~6 rounds with
fanout 1 and seed 3 (a higher fanout converges faster), 1000
nodes in ~10. No leader, no broadcast list, no single point of
failure. The Chunk 3 run, reproduced by `simulate()`:

```python
simulate()  # 10 nodes, n0 starts, n5 dead, seed 3
# {'rounds': 6, 'history': [1, 2, 4, 6, 7, 8, 9],
#  'known': 9, 'live': 9, 'converged': True}
```

Three variants, and when each wins:

| Variant | How it works | Fast when | Slow when |
|---|---|---|---|
| **push** | knowers tell random peers | few knowers | most already know (wasted pushes) |
| **pull** | non-knowers ask random peers | most know | few know (mostly empty asks) |
| **push-pull** | both, each round | always | costs 2x the messages |

**Dedup is the whole trick.** Every node keeps `seen_ids` —
the set of rumour IDs it has already heard. A rumour delivered
twice is ignored after the first. Without dedup, a node would
re-forward the same rumour forever and the network would never
go quiet; with dedup, gossip *terminates* — once everyone
knows, pushes land on nodes that already know and die there.

**Use cases:** Cassandra and Dynamo use gossip for membership
and failure detection ("is n5 still alive?"); Consul and Serf
use it to spread cluster state; Bitcoin uses it to spread
transactions. Anywhere you need "eventually everyone knows",
without anyone being in charge, it is gossip underneath.

**Failure modes:**

- **Dead node (n5):** it never forwards and never receives.
  The rumour routes around it, because each round picks random
  peers. Nothing needs to notice n5 is dead, and nothing needs
  to re-route — randomness *is* the re-routing.
- **Message loss (the break-it test):** drop 20% of messages
  at random and the cluster still converges — it just takes
  more rounds, because the same rumour is pushed again next
  round. Loss slows gossip; it does not stop it.
- **Duplicate delivery (the break-it test):** deliver every
  message twice and nothing changes, because `seen_ids`
  ignores the second copy. On a real network, duplicates are
  normal (retries, retransmissions) — a protocol that breaks
  on duplicates is a protocol that breaks in production.

**What breaks if you remove it:** remove randomness and pick
a fixed peer, and one dead peer partitions the cluster.
Remove dedup and the network never quiets. Remove the
round-based re-push and one dropped message loses the rumour
forever.

**Try it:**

```python
from phase1.gossip import simulate
simulate(drop_rate=0.2, max_rounds=50)   # still converges
simulate(duplicate=True)                 # dedup keeps it correct
simulate(mode="push-pull")               # both directions
```

---

## Build 1.4 — Logical clocks (`phase1/clocks.py`)

Wall clocks lie. One node's clock can be minutes ahead of
another's, and NTP can move a clock *backwards*. So nodes stop
asking "what time did it happen?" and ask "what happened
before what?" — which is all most systems actually need.

### Lamport clock — one number per node

```
 tick:    clock += 1                       (before a local event)
 receive: clock = max(local, received) + 1 (on getting a message)
```

```
 n0: --(1)-----(2)----> sends "2"
 n1: --(1)-- receives "2" -> max(1,2)+1 = 3 --(4)-->
```

The guarantee is one-directional: **if A happened before B,
then clock(A) < clock(B).** The converse is false — a bigger
number does not prove A caused B. Two nodes ticking
independently can produce any pair of numbers.

**The break-it test:** put a node's wall clock 5 minutes
ahead. Lamport ordering does not change at all — the Lamport
clock never reads the wall clock. Ordering comes from messages,
not from time. (That is also why the Snowflake failure mode in
Build 1.2 is a real problem: Snowflake *does* trust the wall
clock, and pays for it when the clock lies.)

### Vector clock — one counter per node

```
 n0 ticks its own entry:   (0, 0) -> (1, 0)
 n1 receives, then ticks:  max((0,0), (1,0)) = (1,0), tick own -> (1, 1)
```

Now two clocks can be compared entry by entry. If every entry
of A is <= the matching entry of B (and at least one is
smaller), A happened before B. And now the case Lamport cannot
detect becomes visible:

```
 (1, 0)  vs  (0, 1)   — CONCURRENT
  n0 did something      n1 did something
  n1 did nothing        n0 did nothing
  Neither caused the other. No single number can say that.
```

**Use cases:** Dynamo and Riak use vector clocks as *version
vectors* — when two replicas hold concurrent versions of the
same key, the vector clock proves neither overwrote the other,
so the system keeps both and lets the application (or the user)
reconcile them. Git's history is the same idea: a merge commit
has two parents because two branches happened concurrently.
Causal ordering in chat and collaborative editing is vector
clocks in disguise.

**Failure modes:**

- **Lamport, alone:** it orders events but cannot detect
  concurrency, so two conflicting writes look like one
  happened first — and the "later" one silently wins, losing
  the other write. That is a lost update, not a resolution.
- **Vector clocks, at scale:** the clock is one entry per
  node, so it grows with the cluster. A 1000-node cluster
  carries a 1000-entry clock on every message. Real systems
  prune entries for nodes that have not been heard from, or
  switch to dotted version vectors.
- **A node that never ticks:** its entry stays 0 forever, so
  everything it does looks concurrent with everything else.
  Tick before every local event, without exception.

**What breaks if you remove it:** without logical clocks,
"which write is newer?" can only be answered by wall-clock
time — and a node 5 minutes ahead wins every conflict, even
for writes that happened after its own. Ordering by wall
clock is ordering by whoever's clock is most wrong.

**Try it:**

```python
from phase1.clocks import LamportClock, VectorClock, are_concurrent
a = VectorClock("n0", ["n0", "n1"]); b = VectorClock("n1", ["n0", "n1"])
a.tick(); b.tick()
are_concurrent(a, b)  # True — (1, 0) vs (0, 1)
```

---

## How the four builds fit together

```
 1.1 echo node      nodes can talk, replies match requests
       |
 1.2 unique IDs     every message / record gets a name that never collides
       |
 1.3 gossip         news spreads to everyone with no broadcaster
       |
 1.4 logical clocks events get an order everyone can agree on
```

Phase 2 builds on all four: a replicated log needs IDs for its
entries (1.2), gossip to spread them (1.3), clocks to order
them (1.4), and the echo node's request/reply shape to serve
them (1.1). Remove any one piece and the log either loses
entries, duplicates them, or orders them wrong.

---

## Phase 1 checkpoint

Run the tests, then answer this — out loud, with a sketch,
not from memory:

> **"Quiz me on Phase 1" — explain with a sketch why ordering
> matters more than wall-clock time.**

A good answer draws two nodes, n0 and n1, with n1's wall clock
5 minutes ahead; shows n0 sending a message stamped 12:00 and
n1 receiving it at "12:05" and replying; shows wall-clock
ordering claiming the reply happened *before* the message it
answers; then shows the Lamport stamps (1, 2, 3) getting the
order right, and the vector clocks (1, 0) vs (0, 1) catching
the case where two events are concurrent and neither caused
the other. If the sketch needs wall-clock time anywhere to
make its point, the answer is not there yet.
