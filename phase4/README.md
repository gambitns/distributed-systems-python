# Phase 4 — Scaling Out: Sharding, Caching, Queues, Load Balancing, Transactions

*Reading chunks, not homework. Read a build, run its tests, look at the
code it points to. Nothing here asks you to write code back.*

Phases 1–3 taught you how one node talks, agrees, and remembers.
Phase 4 asks the next question: **what breaks when there are a million
users instead of ten?** Each build is one answer, and each answer has
a price. The pattern of the whole phase is: *the thing that makes you
fast also makes you inconsistent, and the thing that makes you safe
also makes you slow.* Keep that sentence in your head while you read.

```
one user                          a million users
  |                                     |
  v                                     v
+--------+                       +-----------+
|  app   |                       |  gateway  |  <-- auth, rate limit, fan-out
|  + DB  |                       |  balancer |  <-- spread load, drop the dead
+--------+                       +-----+-----+
                                  /    |     \
                           shard1 shard2 shard3   <-- split the data
                              |      |      |
                           cache  queue  queue    <-- absorb bursts, decouple
```

---

## Build 4.1 — Sharding with consistent hashing (`sharding.py`)

### The problem
One database holds everything. It fills up, and it cannot take more
writes per second than one machine can do. So split the data: keys
live on different shards (machines). The question is *which* shard a
key lives on — and what happens when you add a shard.

### The naive answer, and why it hurts

```
shard = hash(key) % n
```

Cheap, even, and catastrophic on resize. When `n` goes from 3 to 4,
`hash(key) % 3` and `hash(key) % 4` disagree for ~75% of keys. Adding
capacity means moving almost all your data — a migration that takes
days, during which the system is half-moved and slow.

### Consistent hashing: a ring

```
hash space: 0 ------------------------------ 2^128
             ^       ^        ^        ^       ^
            s1#0    s2#0     s1#1     s3#0     (wrap -> s1#0)
             |<-- s1 -->|<-- s2 -->|<- s1 ->|<- s3 ->|
                          ^
                     key "user:42" hashes here
                     -> first vnode clockwise is s2#0 -> shard s2
```

Every shard owns many *virtual nodes* — points on the ring. A key
belongs to the first virtual node clockwise from the key's hash.
Add a shard and you add its points; only the keys between those
points and their predecessors change owner — about `1/n` of keys.

Virtual nodes are not decoration. With one point per shard, a shard
can by luck own a huge slice of the ring and drown while another
idles. With 100 points each, the slices even out.

### What the code does, step by step
1. `ConsistentHashRing` — sorted list of `(position, node)`; `get_node`
   is a binary search for the first position `>= hash(key)`, wrapping
   to the start. `add_node` / `remove_node` add or drop virtual nodes.
2. `ShardedKV` — a dict per shard; `put`/`get` ask the ring, never
   scan. `add_shard` snapshots all keys, re-places them on the new
   ring, and reports `{moved, total, fraction_moved}`.
3. `DirectoryService` — the lookup table clients ask ("which shard
   has key X?"). A rebalance updates the directory, not every client.

### Real world
Dynamo (Amazon), Cassandra, and most distributed caches use exactly
this ring. A Cassandra "token ring" is a consistent-hash ring; adding
a node moves ~`1/n` of tokens, not everything.

### Failure modes — what breaks if the piece is removed
- **No virtual nodes:** one shard gets 60% of keys by luck. Hot shard,
  cold shards, and no amount of adding machines fixes the imbalance.
- **Naive modulo instead of a ring:** every scale-up is a full data
  migration. Teams end up *not* scaling because scaling is too painful.
- **No directory service:** every client hard-codes the shard map.
  A rebalance means redeploying every client — or clients reading
  from the wrong shard and getting "not found" for data that exists.
- **A shard dies with no replication:** its keys are simply gone.
  Sharding splits data; it does not copy it. (Replication is a later
  phase's job — notice the gap, don't paper over it.)

---

## Build 4.2 — Cache in front of a slow store (`cache.py`)

### The honest rule first
**Decide what stale means before you cache.** A cache does not remove
the question "how old may this answer be?" — it makes you answer it
implicitly, with a TTL you picked while not thinking about it. Every
choice in this build is a different answer to that question. Pick it
per key, on purpose, before the cache goes live.

### The pieces
- **TTL (time to live):** after it, the entry is expired and the next
  reader goes to the store. Short TTL = fresher, more store load.
  Long TTL = cheaper, staler.
- **LRU eviction, by hand:** a dict for O(1) lookup plus a doubly-linked
  list, most-recently-used at the head. A hit moves the node to the
  head; an insert at capacity evicts the tail. The code uses no
  `OrderedDict` so you can see the moving parts:

```
head <-> [k3] <-> [k1] <-> [k2] <-> tail
  ^ MRU                              LRU ^
  get(k1):  head <-> [k1] <-> [k3] <-> [k2] <-> tail
  put(k4) at capacity 3: evict tail (k2)
```

### The stampede (thundering herd)

```
time ──────────────────────────────────────────────>
cache:  [ hot key valid ][ expires at T ]
                                     T
threads:  *  *  *  *  *  *  *  *  *  *   (20 arrive at once)
           \  \  \  \  \  \  \  \  \  \
store:      X  X  X  X  X  X  X  X  X  X   <- 20 hits, not 1
```

A hot key expires, 20 threads miss at once, all hit the slow store.
The cache that was *protecting* the store now *causes* the overload.
The tests prove it: naive `get` under a 20-thread burst makes ≥10
store hits; each fix makes exactly 1.

### Three fixes, three different staleness deals
| Fix | How | Cost |
|---|---|---|
| **Single-flight (locking)** | Per-key lock: one thread loads, the rest wait, then share it | Waiters block for one store round-trip; no stale data |
| **Early refresh** | Reload shortly *before* expiry, so nobody ever sees a miss | Extra store hits for keys nobody reads again; `refresh_before` must be smaller than the TTL, or a freshly refreshed entry still looks "near expiry" and refreshes again |
| **Stale-while-revalidate** | Serve the stale value now, refresh once in the background | Readers knowingly get old data — which is why you decided what stale means *first* |

### Real world
Any hot key anywhere: a celebrity's profile, a front-page article, a
config value read a thousand times a second. Every CDN, every
application cache, and every "why did the site die at 9am?" story is
this build.

### Failure modes — what breaks if the piece is removed
- **No TTL:** the first value cached is the value forever. A price
  change, a name change, a deleted account — none of it ever shows up.
- **No eviction bound:** the cache grows until the process dies of
  out-of-memory. An unbounded cache is a memory leak with a nicer name.
- **No stampede fix:** the cache works perfectly until the one moment
  it matters most — expiry of the hottest key under peak load — and
  then it takes the store down with it. (See the checkpoint below.)
- **Cache-aside without invalidation on write:** you update the DB,
  the cache still serves the old row, and two users see different
  truths. The cache and the store must agree on who is authoritative.

---

## Build 4.3 — Message queue (`queue.py`)

### The problem
A producer and a consumer should not have to be alive at the same
time, or run at the same speed. The queue sits between them:

```
producer ──> [ msg msg msg msg ] ──> consumer A
              [ msg msg msg    ] ──> consumer B   (competing consumers:
              ^ bounded buffer       each message to one worker)
              |
         backpressure: full? producer waits / sheds load
```

### The three mechanisms
1. **Acknowledgements + redelivery.** A consumer takes a message
   *invisibly* for a visibility timeout. Ack in time and it is gone
   for good. Crash, or take too long, and the message becomes visible
   again and another consumer gets it. Delivery is therefore
   **at-least-once**: a message may arrive twice, so consumers must
   be idempotent (doing it twice = doing it once).
2. **Competing consumers.** Many workers pull from the same queue;
   each message goes to exactly one worker at a time. Add workers,
   drain faster — up to the point the work itself is the bottleneck.
3. **Bounded buffer + backpressure.** The queue has a max size. When
   full, `publish(timeout=0)` refuses immediately (shed load) and
   `publish(timeout=2)` waits for space. A fast producer plus a slow
   consumer then slows gracefully instead of the queue growing until
   the process dies. *Slowing down is the feature.*

### What the code does, step by step
- `publish(body, timeout)` — appends to the ready deque, or returns
  `None` / raises `QueueFull` when full and no space appears in time.
- `consume(timeout)` — pops from the ready deque, records the message
  in-flight with a deadline of `now + visibility_timeout`, and bumps
  `attempts` (so redelivery is visible).
- `ack(id)` — deletes the message for good and wakes blocked producers.
- `nack(id)` — makes it visible again immediately.
- `_requeue_expired()` — runs on every consume/publish: timed-out
  in-flight messages go back to the *front* of the ready queue
  (they are the oldest work).

### Real world
Kafka, SQS, RabbitMQ. An order placed on a website goes on a queue;
payment, inventory, and shipping each consume it at their own pace.
If shipping is down for an hour, orders pile up in the queue instead
of being lost — and the queue being bounded is what stops the pile-up
from killing the order service.

### Failure modes — what breaks if the piece is removed
- **No ack / no visibility timeout:** a consumer that crashes mid-job
  takes the message to the grave with it. Work silently disappears.
- **No redelivery:** same thing, slower. "At most once" sounds tidy
  and loses data.
- **No idempotency on the consumer side:** at-least-once delivery plus
  a non-idempotent consumer = charging a customer twice. The queue
  cannot fix this; the consumer must.
- **Unbounded queue:** a fast producer + slow consumer fills memory
  until the process is killed. The system dies *because* it accepted
  work it could not do. Backpressure is the queue saying "not yet".

---

## Build 4.4 — Load balancing + API gateway (`load_balancing.py`)

### The problem
One public address, several backends. Spread the requests, and never
send traffic to a dead backend.

```
clients ──> [ gateway: auth, rate limit, fan-out ]
                 |
            [ load balancer ]
            /       |       \
        backend1 backend2 backend3   (health checks drop the dead)
```

### Three routing strategies
- **Round-robin:** fair, simple, best when backends are equal and
  requests cost about the same.
- **Least-connections:** send work to whoever is least busy *right
  now*. Best when requests take uneven time — a 10-second report and
  a 10-ms lookup should not count the same.
- **Consistent-hash:** the same key always goes to the same backend,
  so per-user caches and sessions stay warm. It reuses the Build 4.1
  ring idea, so a backend joining or leaving moves few keys.

### Health checks — the part that actually matters
A balancer without health checks is a traffic cop directing cars
into a collapsed bridge. `health_check()` pings every backend and
marks the dead ones unhealthy; `pick()` only ever returns a healthy
one. Two flags are kept separate on purpose in `Backend`: `up` is the
truth (is the process running?), `alive` is what the balancer believes
after its last check. A crash flips `up`; only a check flips `alive`.
That gap — between dying and being *noticed* dead — is real, and it is
why checks run on a loop, not once.

### The API gateway on top
The balancer spreads load; the gateway is the front door:
1. **Auth check** — a token not in the valid set gets `Unauthorized`
   before any service is touched.
2. **Rate limit** — a fixed window per client (`RateLimiter`): at most
   N requests per window. A burst straddling a window boundary can
   pass 2× the limit — the code says so in its docstring, because real
   gateways use sliding windows or token buckets for exactly this reason.
3. **Fan-out** — one client request calls several services and merges
   their answers under their names. One service failing does not sink
   the whole response: its slot records the error and the rest still
   arrive.

### Real world
nginx, Envoy, AWS ALB for balancing; Kong, AWS API Gateway for the
front door. Every "the site stayed up while a server died" story is a
health check doing its job; every "one bad deploy took down the whole
page" story is a fan-out without isolation.

### Failure modes — what breaks if the piece is removed
- **No health checks:** traffic keeps going to a dead backend; users
  get errors in proportion to the dead backend's share, forever.
- **Round-robin with unequal backends:** the slow backend gets the
  same share as the fast ones and becomes the bottleneck for everyone.
- **No rate limit:** one abusive or buggy client can starve every
  other client. The limit protects the *other* users, not the abuser.
- **Fan-out without isolation:** one slow service makes the gateway
  wait, and the gateway's slowness becomes every client's slowness.
  (A timeout per service is the usual next step.)

---

## Build 4.5 — Distributed transactions, honestly (`transactions.py`)

### Two-phase commit (2PC): atomic, and it blocks

```
coordinator                participant A     participant B
    |---- prepare? ---------->|                 |
    |<------- yes ------------|                 |
    |---- prepare? ---------------------------->|
    |<------- yes ------------------------------|
    |---- commit ------------>|                 |
    |  *** DIES HERE ***     |                 |
    |                         | committed       | prepared, waiting...
    |                         |                 | ...forever?
```

Phase 1: ask everyone "can you commit?" Phase 2: if all said yes,
tell them all to commit; if any said no, all abort. It is atomic —
but if the coordinator dies after some participants committed and
before telling the rest, the rest **cannot decide anything**. Commit
unilaterally and you may contradict a participant that aborted;
abort and you may contradict one that committed. They must wait for
the coordinator to come back. That is not a bug in this code; it is
the protocol. `execute_with_crash()` demonstrates it: after the
crash, the uncommitted participants sit in state `"uncertain"`, and
there is no method on them that resolves it — that absence *is* the
demonstration.

### Saga: give up atomicity, keep progress
Do a sequence of *local* transactions, each with a **compensating
action** that undoes it. If step 3 fails, run the compensations of
steps 1–2 in reverse:

```
reserve stock ──> charge payment ──> book shipment   (fails!)
      ^                |
      | compensations run in reverse:
      +── release stock <── refund payment
result: stock 10, balance 100, shipment None — exactly as before.
```

The system is eventually consistent and never blocked — but the
compensations must exist and must be correct, and there is a window
where some steps have happened and others have not. A customer can
observe "charged but not shipped" for a moment; the saga's job is to
make that window short and the ending consistent.

### Event sourcing: state as the fold of a log
Instead of storing current state, store the *events* that produced
it in an append-only log. Current state is the fold (reduce) of the
log:

```
log:    opened(Nisith) -> +200 -> +50 -> -70
fold:   balance = 0 + 200 + 50 - 70 = 180
```

`EventSourcedAccount` keeps a live projection and can throw it away
and rebuild it from scratch by replaying the log — the test proves
both agree. If a projection is ever corrupt, replay it. If you need
to know *why* a balance is what it is, the log is the audit trail;
a bare "current balance" column can never answer that.

### Real world
2PC: classic databases (Postgres/XA) inside one system, where a
coordinator can be made highly available. Sagas: microservices —
booking a trip across flights, hotels, and cars, where no single
database owns all three. Event sourcing: banking ledgers, audit logs,
and systems like EventStoreDB; Kafka as a log is the same idea at
infrastructure scale.

### Failure modes — what breaks if the piece is removed
- **2PC without a recovery path for the coordinator:** the block in
  the diagram above becomes permanent. Real systems log the decision
  to disk and elect a new coordinator; this code shows you the wound
  before showing you the bandage.
- **Saga without a compensation:** a failed step leaves the earlier
  steps done and nobody to undo them. Money charged, stock reserved,
  shipment never booked — permanently.
- **Saga compensation that can fail:** compensations must be retried
  until they succeed, or you need a human queue for the leftovers.
- **Event log that allows edits:** rewrite history and the rebuild
  disagrees with the live state. Append-only is the whole guarantee;
  break it and the audit trail is fiction.
- **Projection rebuilt from a different event order:** a fold is only
  meaningful in order. Reordering deposits and withdrawals changes
  nothing for a sum, but it changes everything for "was the account
  overdrawn at step 3?" — order is part of the data.

---

## 2PC vs saga — the comparison to keep

```
                2PC                          Saga
atomicity       yes, all-or-nothing          no — eventually consistent
blocking        yes, on coordinator death    no — always makes progress
needs           a coordinator everyone       a compensation for every
                trusts + can reach           step, and the discipline
                                             to write it
right when      one system, one database     many services, no shared
                family, coordinator can      database, partial
                be made highly available     failure is normal
```

---

## Phase 4 checkpoint — a scaling incident

> **"p99 latency tripled after we added a cache."** Diagnose it from
> your Build 4.2 logs, in a five-line incident note:

```
Symptom:    p99 latency tripled the morning after the cache went live; store CPU saturated at peak.
Cause:      The hottest key's TTL expired at peak; 20 threads missed at once and stampeded the store
            (Build 4.2 logs: store hits spiked ~20x per expiry instead of 1x) — the cache caused the
            overload it was meant to prevent.
Fix:        Single-flight loads for the hot key (one store hit per expiry) + early refresh before expiry.
Prevention: Load-test every hot key through a TTL expiry under concurrent load, and alert on
            store-hits-per-expiry > 1 before it ships, not after.
```

The general lesson of the checkpoint: **a cache is not a performance
feature you add; it is a staleness decision you make.** The latency
tripled not because caching is bad, but because nobody had decided
what stale meant for that key, or what should happen in the second
it expired. The fix is one line of mechanism; the prevention is a
habit — expire it on purpose, under load, before your users do it
for you.

---

## How to run it

```bash
cd ~/workspace/ds-course
.venv/bin/python -m pytest tests/test_phase4.py -q
```

33 tests: sharding fractions (consistent ~1/4 moved vs naive ~3/4),
stampede before/after (≥10 store hits naive, exactly 1 per fix),
queue redelivery + backpressure, balancer dropping a dead backend,
2PC blocking on coordinator death, saga compensation restoring the
store exactly, event-sourced rebuild equalling live state.
