# Phase 5 — The Real Systems

> Reading chunks, not homework. Read each build top to bottom:
> the idea, the code shape, the real system it mirrors, what
> breaks when it fails, and what breaks if you remove the piece
> entirely. Run the tests to see each failure mode happen.

Phase 5 is where the course stops building *mechanisms* and
starts building *systems you recognise*. Phases 1–4 gave you
the pieces: nodes that talk (Phase 1), agreement (Phase 2
Raft), a durable log (Phase 3, the pylog lineage), and sharding
(Phase 4). Phase 5 assembles those pieces the way the industry
does — a streaming log, a coordination service, a search engine
— and then sketches four more famous systems as labs.

```
Phase 1  nodes + messages          (how anything talks)
Phase 2  Raft consensus            (how anything agrees)
Phase 3  durable log on disk       (how anything survives a crash)
Phase 4  sharding                  (how anything scales out)
Phase 5  Kafka / etcd / search ... (how the pieces become products)
```

---

## Build 5.1 — The streaming log (`streaming_log.py`)

**Real system:** Apache Kafka (also: AWS Kinesis, Redpanda, NATS JetStream).

### The idea

A log is an append-only list. A *streaming* log is a log you
can subscribe to: producers append, consumers read, and the log
keeps the records around after they are read — so a new consumer
can start from the beginning and a crashed one can re-read what
it missed.

```
producers                topic "orders" (3 partitions)
  order service --\       partition 0: [o0, o3, o6, ...]
  payments ------+----->  partition 1: [o1, o4, o7, ...]
  web shop ------/       partition 2: [o2, o5, o8, ...]

consumer group "billing" tracks one offset per partition:
  partition 0: committed = 7   ("processed everything before 7")
  partition 1: committed = 5
  partition 2: committed = 9
```

Three details matter:

1. **Partitioning by key.** The record's key decides its
   partition (same key → same partition, via a stable hash).
   All events for one order land in one partition, in order —
   so "order created, then paid, then shipped" is never seen
   out of order. Different keys spread across partitions, so
   throughput scales by adding partitions.
2. **Offsets, not acknowledgements.** A consumer does not tell
   the log "I got record 42"; it commits an *offset* — "I am
   done with everything before 42". Replay is then trivial:
   set the offset back and read again. There is no separate
   replay mechanism; replay is just reading from an earlier
   offset.
3. **Poll → process → commit, in that order.** Commit only
   after processing. If the consumer crashes between processing
   and committing, the next consumer re-reads the record. That
   is a duplicate delivery — and it is *expected*.

### At-least-once, honestly

This build promises **at-least-once delivery + idempotent
processing**, and explicitly does *not* claim exactly-once.
Processing a record and committing its offset are two separate
steps, and a crash can land between them:

```
process(record)     <-- crash here -->     commit(offset)
   done, effect made            offset never advanced
   => record delivered again on restart
```

No consumer-side trick closes that gap; exactly-once needs
transactions (Kafka's transactional producer, or writing the
result *and* the offset in one atomic store write). What closes
it in practice is idempotency: the consumer remembers which
records it already processed — by record id, or by
(producer id, sequence number) — and skips redeliveries. The
record may be *delivered* twice, but its *effect* happens once.
`IdempotentConsumer.process_once` is that memory, and it lives
in the shared `GroupState` so it survives the consumer object
being rebuilt after a crash. (In a real system that set lives
in the same database as the processing result, so "mark as
processed" is atomic with the result itself.)

### Use cases

- **Event streaming / audit trail:** every order, click, or
  payment is a record; billing, search indexing, and fraud
  detection are independent consumer groups reading the same
  topic at their own pace.
- **Microservice decoupling:** services never call each other
  directly; they publish events and other services react.
  A slow consumer does not slow the producer — the log buffers.
- **Replay / reprocessing:** deploy a fixed billing service and
  rewind its offsets to re-process last week's orders. The log
  is the system of record, so history is re-runnable.

### Failure modes

| Failure | What happens |
|---|---|
| Consumer crashes before commit | Records re-delivered; idempotent consumer skips them. No loss, no double effect. |
| Consumer crashes after commit, before finishing side work | The side work is lost unless it was part of the processed step — commit placement is a correctness decision, not bookkeeping. |
| Producer appends twice (retry after timeout) | Duplicate records in the log; the (producer id, sequence) check dedupes them downstream. |
| A partition's consumer is slow | That partition lags; other partitions are unaffected. Lag *is* the monitoring signal. |
| The log itself is lost | Everything is lost. Real Kafka replicates each partition to 3 brokers; this build has one in-memory copy, on purpose — replication is Phase 2's job, not this build's. |

### What breaks if you remove it

Remove the log and services must talk directly (RPC): a slow
or dead downstream service blocks or loses the call, there is
no replay, and adding a new consumer means changing the
producer. The log is what turns point-to-point calls into a
system where producers and consumers evolve independently.

---

## Build 5.2 — The coordination service (`coordination.py`)

**Real system:** etcd (Kubernetes' brain), ZooKeeper (Kafka's
old brain, Hadoop's), Consul.

### The idea

A tiny tree of nodes that every server can read and watch, kept
strongly consistent so all servers see the same tree. Three
primitives do almost all coordination work:

```
/
└── shards/
    ├── 0/
    │   └── leader  ->  "node-A"    (ephemeral, lease 10s)
    └── 1/
        └── leader  ->  "node-B"    (ephemeral, lease 10s)
```

1. **Watches.** "Tell me when this path changes." A server
   watches `/shards/0/leader`; when the leader's node
   disappears, the watch fires and a standby takes over. No
   polling loop, no missed change — the notification *is* the
   mechanism. (Watches here are persistent, etcd-style; a real
   ZooKeeper watch fires once and must be re-registered.)
2. **Ephemeral nodes.** A node that exists only while its
   owner's lease is alive. The leader creates its leader node
   as ephemeral; if it crashes, the node vanishes by itself.
   Death detection falls out of the data model — application
   code never writes a heartbeat check.
3. **Leases.** A time-boxed claim, renewable by a heartbeat
   (`keep_alive`). Stop renewing and the lease lapses, its
   ephemeral nodes are deleted, and its locks are released. A
   slow or dead holder cannot squat on leadership forever.

### What it is not

The real etcd/ZooKeeper replicates this tree across machines
with Raft (your Phase 2): every write goes through the
replicated log, so all replicas apply writes in the same order.
This module keeps the tree in one process and applies writes
through `_ReplicatedLogStub` — a *teaching stub* that keeps the
append-then-apply shape (the log is the source of truth) without
replicating anywhere. Kill this process and the log is gone.
Plugging a real Phase 2 Raft in place of the stub would not
change the API above it — that is the point.

Time is a logical clock (`advance(seconds)`) so tests can expire
leases deterministically instead of sleeping. A real service
uses wall-clock time and heartbeats.

### The integration: the Phase 4 shard directory

Phase 4's sharded store needed a directory — "which node owns
shard 0, and who is its leader?" A hardcoded config is the
obvious fake, and it goes stale the first time a leader dies.
`ShardDirectory` puts the directory in the coordination service
instead:

```
register_leader(0, "node-A", lease)   ->  create /shards/0/leader (ephemeral)
leader_of(0)                          ->  "node-A"
watch_leader(0, callback)             ->  fires when node-A dies
```

A dead leader's entry deletes itself, a watcher notices, and a
standby registers. The store no longer has a config file to go
stale. That integration — not the tree itself — is the lesson.

### Use cases

- **Leader election:** the leader holds an ephemeral node;
  whoever creates it first wins, everyone else watches.
- **Service discovery:** servers register ephemeral nodes
  under `/services/api/`; clients list the children to find
  live instances. Dead instances disappear automatically.
- **Distributed locks:** one holder per lock path; the lock
  frees itself when the holder's lease expires, so a crashed
  holder cannot deadlock the system.
- **Configuration:** every server watches `/config/...`; a
  config change fires the watch and all servers pick it up
  together, consistently.

### Failure modes

| Failure | What happens |
|---|---|
| Leader crashes | Its lease lapses, its ephemeral node is deleted, watchers fire, a standby takes over. |
| Leader is slow (GC pause) but alive | Its lease may expire *while it still thinks it is leader* — the classic fencing problem. Real systems pair the lease with a fencing token (a monotonically increasing number) so a stale leader's writes are rejected. |
| The coordination service itself dies | No new elections, no new locks; existing servers keep running on their last-known state. This is why etcd runs 3 or 5 nodes — the service is a single point of failure unless replicated. |
| A watch callback is slow | Notifications queue behind it; keep watch handlers short. |
| Clock skew (real systems) | Leases are time-based, so a clock that jumps forward can expire a healthy lease. Logical clocks in tests dodge this; production uses bounded skew + heartbeats well inside the TTL. |

### What breaks if you remove it

Without a coordination service, every server keeps its own
opinion about who the leader is, and two servers can both
believe they are leader (split brain) or nobody can tell a dead
leader from a slow one. You end up re-implementing watches,
leases, and consensus badly, per service, instead of once.

---

## Build 5.3 — Distributed mini-search (`search.py`)

**Real system:** Elasticsearch / Apache Lucene, Solr.

### The idea

Split the *index*, not the query. Each node holds a slice of an
inverted index; a query fans out to all of them, and the results
are merged and ranked.

```
documents                     index nodes
"the cat sat"  --hash--> node 0: {"cat": {doc1: 1}, "sat": {doc1: 1, ...}}
"the dog sat"  --hash--> node 1: {"dog": {doc2: 1}, "sat": {doc2: 1, ...}}
"cats and dogs" --hash-> node 2: {"cats": {doc3: 1}, ...}

query "cat sat" ──fan out──> node 0: doc1 scores 2
                             node 1: doc2 scores 1
                             node 2: nothing
                  ──merge + rank──> [doc1 (2), doc2 (1)]
```

An *inverted index* maps each word to the documents containing
it (`term -> {doc_id: term frequency}`). That is the inverse of
a normal table, which maps each document to its words — hence
"inverted". Searching is a dictionary lookup per word, not a
scan of every document.

Scoring here is deliberately simple — a document's score is the
sum of the term frequencies of the query words in it. Real
Lucene uses TF-IDF / BM25, which additionally down-weights
words that appear in *every* document ("the" tells you nothing)
and normalises for document length. The fan-out / merge / rank
shape is identical; only the scoring formula changes.

### Graceful degradation

If an index node dies, search does **not** fail. The query still
fans out to the live nodes and returns what they have — but the
result carries `degraded=True` and names the missing shards:

```
search("cat") -> SearchResult(results=[...], degraded=True,
                              missing_shards=[1])
```

A missing shard means "some matching documents may be absent",
never "here are all the matches". The flag is the contract:
callers must show it (or retry, or fail loudly) rather than
silently present partial results as complete. Replication — one
extra copy of each shard — is what would remove the gap; this
build has none, on purpose, so the degraded path is visible
instead of hidden behind a replica.

### B-tree index vs inverted index — same data, different question

Both index the same documents, but each answers one kind of
question well and the other badly:

| | B-tree index | Inverted index |
|---|---|---|
| Good at | "find the document with this exact key / key range" — `doc_id = 42`, "created between Mon and Fri" | "which documents contain this word" — `"cat"` → {doc1, doc5, doc9} |
| How | Keys kept sorted; point lookup / range scan is O(log n) | Term → posting list; O(1) lookup per term |
| Bad at | "which docs contain 'cat'" — the word is *inside* the text, not a key, so it must scan every row | "give me doc 42" (no doc-id ordering) and range queries over a field |
| Real use | Database primary/secondary indexes | Search engines (Lucene), full-text search |

Rule of thumb: B-tree = "find this row"; inverted index =
"find rows containing this word". Real systems build both: a
database is B-trees underneath with an inverted index added for
full-text search; a search engine is an inverted index with
B-tree-like structures added for sorting and filtering.

### Use cases

- **Full-text search:** the obvious one — docs, logs, products.
- **Log search:** index log lines by their words; "which
  requests mentioned `timeout` in the last hour" is a fan-out
  query over time-sharded indexes.
- **Faceted browsing / filtering:** the same fan-out shape,
  merging counts per facet instead of ranked documents.

### Failure modes

| Failure | What happens |
|---|---|
| An index node dies | Search degrades (`degraded=True`, shard named); results are partial but labelled. Adding a document whose shard is down raises — it has nowhere to go without replication. |
| A node is slow | The fan-out waits for it (or, in a real system, times out and treats it as down — same degraded path). |
| Skewed terms | A very common word ("the") has a huge posting list on one shard; that shard does most of the work. Real systems cap this with stop-words and per-term limits. |
| Index and documents disagree | A document added but not yet indexed is invisible to search. Real systems accept this (near-real-time search) or wait for a refresh. |

### What breaks if you remove it

Remove the inverted index and every search scans every
document — O(documents) per query, which is fine at a hundred
docs and dead at a hundred million. The index is what makes
search sub-linear; sharding it is what makes it scale past one
machine.

---

## Lab (a) — DHT: Kademlia-flavoured lookup (`labs.py`)

**Real system:** Kademlia, BitTorrent's DHT (Mainline), IPFS.

The problem: a million peers share files with no central server
to ask "who has file X?" The answer: put the peers and the keys
in the *same* ring (ids `0 .. 2**m - 1`) and store a key on the
first node at or after the key's id going clockwise — its
*successor*. Then any node can find any key by walking the ring.

The trick that makes it fast is the **finger table**: node `n`
keeps, for `i = 0..m-1`, the successor of `(n + 2**i) mod 2**m`.
Those fingers point exponentially further around the ring, so
each hop at least halves the remaining distance — the same
reason binary search is fast. Lookup is iterative: ask the
closest node you know, it points you closer, repeat until you
arrive — O(log n) hops, and no node ever needs a list of all
nodes.

```
ring (m = 4, ids 0..15):   0 -- 3 -- 7 -- 11 -- (back to 0)
key 9 hashes to 9 -> successor is 11 -> stored on node 11
lookup from node 0:  finger jumps 0 -> 7 -> 11  (2 hops)
```

Kademlia's real routing table is k-buckets (up to `k` nodes per
distance range, for redundancy); this demo keeps one finger per
range so the shape stays readable. What the demo omits, and a
real DHT needs: nodes joining/leaving (rebuilding fingers),
replication of keys onto successors (so a dead node does not
lose its keys), and protection against nodes that lie about
their position.

**Failure mode:** a node dies and its keys vanish unless they
were replicated; a lookup still terminates, it just finds
nothing. Churn — nodes joining and leaving constantly — is the
normal operating condition, not an exception.

---

## Lab (b) — Miniature MapReduce (`labs.py`)

**Real system:** Hadoop MapReduce, and its descendants (Spark,
Flink batch mode).

A job splits into map → shuffle → reduce:

```
split 1 ----> map worker 1 ----\
split 2 ----> map worker 2 ----+--> shuffle (group by word)
split 3 ----> map worker 3 ----/       |
                                            v
                                      reduce: sum the counts
```

The fault-tolerance trick is that *map output is deterministic
and its input is just a split of the data*: if a worker dies
mid-map, the master re-runs that one split on another worker.
Nothing else is redone, and the reduce phase never sees the
failure — it just waits for all map outputs to arrive. That is
why MapReduce can run on thousands of cheap, unreliable
machines: a dead worker costs one re-run split, not the job.

The demo runs word count across three workers, kills one
mid-map, and still returns the right answer — the re-run split
produces exactly the same map output, because map is a pure
function of its split. That purity is a requirement, not an
accent: a map step with side effects (or randomness, or a
clock) cannot be safely re-run, and the whole trick collapses.

**Failure mode:** the master dying is the hard one (it holds
the job state); real systems persist it or restart the job.
A reduce worker dying is the same trick again — re-run its
partition of the shuffle.

---

## Lab (c) — Durable workflow (`labs.py`)

**Real system:** Temporal, Cadence, AWS Step Functions — and the
seed of the Mini-Temporal capstone.

A workflow is a list of steps ("charge the card", "book the
room", "send the email"). Run it in plain code and a crash
mid-way leaves you not knowing what ran: re-running from the
start double-charges the card.

The durable-execution fix is to persist *each step's
completion* to a log **before** moving on. On restart, the
workflow replays the log, skips the steps already recorded as
done, and resumes at the first unfinished step:

```
step 1: charge card   -> journal {"step": "charge", ...}  -> ok
step 2: book room     -> journal {"step": "book", ...}    -> ok
                       *** CRASH ***
restart: replay log -> charge ✓, book ✓ -> resume at step 3
step 3: send email    -> journal ...                       -> ok
```

The log is a file of one JSON object per line, so it survives
the process dying — that is the whole point of putting it on
disk instead of in memory. Each step must still be idempotent
(or recorded atomically with its effect): the log tells you what
*finished*, and a step that crashed halfway is re-run, so a
non-idempotent step would run twice. Same at-least-once lesson
as Build 5.1, one level up.

A real Temporal adds timers, retries with backoff, and a worker
that picks workflows up — but the log-and-resume shape is
already here. That is why this lab is the capstone seed: the
capstone is this workflow + a Phase 2 log + a Phase 5.2
coordination service deciding which worker owns it.

**Failure mode:** the log file itself is lost (disk failure)
and the workflow's memory is gone — real systems replicate the
log, which is exactly what Phase 3 built.

---

## Lab (d) — BFT discussion (`labs.py`)

**Real system:** PBFT, HotStuff, Tendermint — the consensus
under most blockchains and some safety-critical systems.

Byzantine fault tolerance is agreement when some participants
are not just crashed but *actively lying* — sending different
answers to different people. Raft (Phase 2) assumes a node is
either honest or silent; BFT assumes a node can be malicious,
which is why blockchains need it and ordinary databases do not.

The classic result, modelled in code (not built as a system):

- Tolerate `f` Byzantine nodes → need **`n = 3f + 1`** nodes.
- A decision needs a quorum of **`2f + 1`** matching votes.
- Why: any two quorums of 2f+1 out of 3f+1 overlap in at least
  f+1 nodes, so they overlap in at least one *honest* node —
  and that honest node is in both quorums, so two quorums cannot
  certify two different decisions. And a 2f+1 quorum contains at
  least f+1 honest votes even if all f faulty nodes voted for it.

**Stated plainly: no full BFT system is built here.** A real
one needs view changes, signed messages, a three-phase commit
(pre-prepare / prepare / commit), and leader rotation for when
the leader itself is Byzantine. That is a course of its own.
What is here is the arithmetic plus a vote-counting model
(`bft_nodes_needed`, `bft_quorum`, `bft_can_commit`,
`simulate_bft_vote`), so the 3f+1 rule is something you can
check in code rather than take on faith — and so you can see
exactly where the model stops and the real protocol starts.

---

## How the builds connect

```
5.1 streaming log ──> events flow between services
        │   (records are the facts; consumers are the views)
5.2 coordination ──> who is leader, who is alive, who owns what
        │   (the shard directory for Phase 4 lives here now)
5.3 search ────────> one read model built from the log's events
        │   (index the log's records; a query fans out, merges, ranks)
labs ──────────────> DHT (find without a directory),
                     MapReduce (re-run the dead split),
                     durable workflows (resume from the log),
                     BFT (what agreement costs when nodes lie)
```

One sentence per build, for the checkpoint: the log is the
*truth* (append-only, replayable), coordination is the
*agreement about the present* (who leads, who lives), search
is a *derived view* (an index built from the truth, allowed to
be partial as long as it says so).

---

## Phase 5 checkpoint

Pick any real system you actually use — Kafka, etcd, or
Elasticsearch are the obvious ones, but Postgres, Redis, or
even WhatsApp's message pipeline work too — and map its
features onto your builds in one page:

- **"Their partitions are my 5.1 partitions."** How does the
  real system split its data? What is its partition key, and
  what ordering guarantee does that key buy?
- **"Their consensus is my Phase 2, but with…"** What does
  the real system use to agree — Raft, Paxos, a single
  primary, gossip? What did it add that your Phase 2 does
  not have (snapshots? membership changes? fencing tokens?),
  and what breaks without each addition?
- **"Their coordination is my 5.2…"** Where does the real
  system keep its leader / membership / config — an etcd
  cluster, a ZooKeeper ensemble, a gossip protocol, a
  hardcoded config? What happens in that system when the
  coordination layer itself is down?
- **"Their index is my 5.3…"** What index does it keep
  (B-tree? inverted? LSM-tree?), and which questions is that
  index good and bad at? When does it return partial results,
  and does it tell you?
- **"Their failure mode I have now seen is…"** Name one
  failure from this phase — a consumer crash before commit,
  a lease expiring under a slow leader, a dead index shard —
  and say what the real system does about it that your build
  does not (replication, fencing, transactions, replicas).

One page, five mappings, one named gap per mapping. If you can
write it, you can read any distributed system's architecture
page and know which of your builds you are looking at.
