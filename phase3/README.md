# Phase 3 — Storage Engines: WAL, B-tree, LSM, Bloom Filter, Redis-style Store

Reading chunk — read and understand, no homework. Every build is a
small, runnable piece of a real database. The code is in this folder
(`wal.py`, `btree.py`, `lsm.py`, `bloom.py`, `redis_store.py`); the
tests in `tests/test_phase3.py` are the executable version of this
document — run them and read the printed numbers.

One honest note up front: this Python code is *much* slower than a
production engine written in Rust, Go or C++. That is not the point.
The point is the *shape* of the trade-offs — where the work happens,
what a crash loses, what a read costs. Those shapes are identical
in Postgres and in this folder; only the constants differ.

---

## 3.1 — Write-ahead log (WAL): `wal.py`

### The problem

Memory is fast and forgetful; disk is slow and (mostly) remembers.
A database keeps its working state in memory, so a crash wipes it.
How do you get the state back?

### The idea

Before you apply *any* change, write down what you are about to do
in an append-only log — and `fsync` it, so the operating system
really puts it on disk — *then* apply the change in memory.

```
  client: SET balance = 100
                |
                v
  1. append to WAL:  {"op": "set", "key": "balance", "value": 100}
  2. fsync          <-- the change is durable NOW
  3. apply in memory:  balance = 100
                |
                v
           reply OK
     ... CRASH ...
                |
                v
  restart: replay the WAL, in order  -->  balance = 100 again
```

The order of steps 2 and 3 is the whole idea. If you apply first
and log second, a crash between them loses a change you already
acknowledged. "Write-*ahead*" means the log entry is ahead of the
change, always.

### The record format

```
  +----------------+----------------+------------------+
  | length (4 B)   | CRC32 (4 B)    | payload (N bytes)  |
  +----------------+----------------+------------------+
```

Length tells the reader where the record ends; CRC32 tells it
whether the payload survived intact. Both matter, because of the
failure mode below.

### The failure mode: a torn write

A crash can happen *in the middle of writing a record*. The file
then ends with half a header, half a payload, or a payload whose
CRC does not match. The tempting bug is to trust the file and
replay garbage. The correct behaviour — what `replay()` does — is
to **stop at the first bad record and report it** (`torn=True`).
Everything before it is a correct prefix of history; everything
after it never happened. `truncate_torn_tail()` then cuts the
garbage off so new records can be appended cleanly.

```
  WAL on disk after a crash mid-write:

  [record 0][record 1][record 2][rec...   <-- torn tail
                                  ^
                          replay stops here
                          recovers records 0-2, reports torn
```

### What breaks if you remove it

Remove the WAL and a crash loses every write since the last
checkpoint — silently. Remove the CRC and a torn write replays as
corrupt data that *looks* valid. Remove the fsync and the WAL is a
polite fiction: the OS may still have the bytes in a buffer when
the power goes.

### Real-world use

PostgreSQL's WAL and SQLite's WAL mode are this exact design, at
scale. Redis's append-only file (AOF) is the same idea applied to
a key-value store — see Build 3.5, which uses this very `wal.py`.

---

## 3.2 — B-tree: `btree.py`

### The problem

You have 100,000 keys on disk and need to find one. Scanning is
100,000 reads. A binary tree is ~17 levels deep — 17 disk reads.
Can we do better?

### The idea

Make each node *wide*: hold up to 63 keys per node instead of 1.
Then the tree is shallow, and each level is one disk read.

```
  min_degree = 32  -->  fan-out 64  -->  up to 63 keys per node

  depth 1:   [      root: 63 keys      ]          63 keys
            /     |     ...      \
  depth 2:  [64 nodes x 63 keys]              ~4,000 keys
            /  |  ...
  depth 3:  [4,096 nodes x 63 keys]         ~258,000 keys
```

Fan-out is the lever: a binary tree's fan-out is 2, so it needs
~17 levels for 100,000 keys; a fan-out-64 B-tree needs **4 in
practice** (3 at absolute maximum capacity — a split leaves each
half-node only about half full, so a real tree sits one level
deeper than the "every node full" maths). That is the difference
between a handful of disk reads and 17 per lookup, or 100,000
for a scan. Bigger fan-out means shallower trees and fewer reads
— paid for with more work *inside* each node (scanning up to 63
keys), which is cheap because the node is already in memory.

The test measures this directly: depth 2 at 1,000 keys, depth 4
at 100,000 keys (run the tests and look for the printed depths).
Depth grew by 2 while keys grew 100x: logarithmic growth.

### How it stays balanced

When a node fills up, it *splits*: the median key moves up to the
parent, and the node becomes two half-full nodes.

```
  full node (63 keys) splits:
  [k0..k30 | k31 | k32..k62]   -->   [k0..k30]  +  k31 goes up  +  [k32..k62]
```

Splits propagate upward only when needed, so the tree stays
balanced — every leaf is the same depth from the root, and depth
grows only logarithmically with the number of keys.

### The operation a B-tree is *for*: range scans

Keys are sorted in the tree, so a range scan is one in-order walk,
not a sort of the whole dataset. `range_scan(start, end)` returns
every key in `[start, end)` in order. This is why indexes exist:
"all orders from March" is a range scan, not a full-table scan.

### What breaks if you remove it

Without the index, every lookup is a scan. Without splits, the
tree degenerates into a linked list and lookups go linear. Without
balance, depth — and therefore disk reads per lookup — grows
unpredictably.

### Real-world use

PostgreSQL and MySQL indexes are B-trees. An index lookup is a
walk down 3–4 levels, each level one page read. That is the
performance story of almost every relational database.

### Simplification, stated honestly

Nodes here live in memory; a real engine writes each node as one
page in a file (the shape is identical, only the storage differs).
`save`/`load` persist the tree with `pickle` as a stand-in for
page writes. And `delete` rebuilds the tree from the surviving
keys — correct and simple, but O(n) per delete, so it is fine for
teaching and wrong for a delete-heavy workload. Inserts, lookups
and range scans are the real algorithm.

---

## 3.3 — LSM tree: `lsm.py`

### The problem

B-trees pay for every write: walk down, possibly split nodes,
rewrite pages — random I/O, in place. What if writes dominate,
like log ingestion or metrics, where data arrives in a flood and
is rarely updated?

### The idea

Never update in place. Buffer writes in memory, flush them as a
whole sorted file, and merge files in the background.

```
  put(k, v)
      |
      v
  +------------------+       memtable full?
  |   memtable       |  -------------------> flush
  |  (sorted dict,   |                       |
  |   in memory)     |                       v
  +------------------+              +------------------+
      ^                         +--> | SSTable-1 (sorted)|
      | get: check here first   |    +------------------+
      |                         +--> | SSTable-2 (sorted)|
                                     +------------------+
                                     | SSTable-3 (sorted)|
                                     +------------------+

  get(k): memtable, then SSTables NEWEST first
  (the first version found is the newest — older ones are stale)

  compact(): merge all SSTables into one
             newest value wins, tombstones + superseded values dropped
```

### Deletes need tombstones

An SSTable is immutable — you cannot go back and erase a value
from a file written last week. So a delete writes a *marker*,
a tombstone, saying "this key is deleted". Reads treat a
tombstone as "not found". Only compaction, which sees *all*
versions of a key, can finally drop both the tombstone and the
value it hides. A tombstone disappears only once compaction has
merged every SSTable that could contain an older value.

```
  SSTable-1 (old):  a=1, b=1
  SSTable-2 (new):  a=TOMBSTONE        <-- delete(a) flushed
  get(a) -> checks SSTable-2 first -> tombstone -> "not found"
  compact() -> merges both -> a is gone entirely, b=1 survives
```

### The price of fast writes: reads check many files

A key may live in any SSTable, so a read may have to check them
all. That is the LSM trade, and it is why each SSTable carries a
Bloom filter (Build 3.4): if the filter says "definitely not
here", the file is never opened. `read_stats()` reports the
measured payoff — in the tests, over 90% of file opens are avoided
for absent keys.

### What breaks if you remove it

Remove the memtable and every write hits disk. Remove compaction
and SSTables accumulate until every read checks dozens of files.
Remove tombstones and deletes either corrupt old data (by erasing
a file you cannot rewrite) or resurrect deleted keys after a
merge. Remove the "newest first" rule and reads return stale values.

### Real-world use

RocksDB, LevelDB, Cassandra, ScyllaDB. The write-heavy workloads
— log ingestion, metrics, time series, chat messages — are where
LSMs win. Read-heavy workloads pay for it in file checks, which
is why the Bloom filter matters so much.

### Simplification, stated honestly

SSTables here are JSON-lines files loaded whole into memory on
first access. A production SSTable is a binary format with an
in-memory index of block offsets, so a read loads one block, not
the file. The merge logic, tombstones and Bloom-filter gating are
the real LSM shape.

---

## 3.4 — Bloom filter: `bloom.py`

### The problem

The LSM has ten SSTables and you want a key that exists in none
of them. Must you open all ten files to find that out?

### The idea

A bit array with `k` hash functions. Add a key by setting its
`k` bits; test a key by checking those bits.

```
  add("apple"):  h1 -> bit 12, h2 -> bit 87, h3 -> bit 301 ... set them

  contains("apple"):   bits 12, 87, 301 all set?  -> MAYBE present
  contains("banana"):  bit 44 is 0                -> DEFINITELY absent
```

The asymmetry is the whole point:

* **No false negatives, ever.** A bit is only set by adding a key.
  If any of the key's bits is 0, the key was never added.
* **False positives are possible.** Other keys may coincidentally
  have set all `k` of this key's bits. Then you open the file and
  find nothing — a wasted read, not a wrong answer.

### Tuning it

For `n` expected keys and a target false-positive rate `p`:

```
  m = -n * ln(p) / (ln 2)^2    bits
  k = (m / n) * ln 2            hash functions
```

More bits per key and the right `k` make collisions rarer. The
filter here uses double hashing — one SHA-256 gives two seeds,
and position `i` is `(h1 + i*h2) % m` — a standard stand-in for
`k` independent hash functions.

### Measured, not quoted

The docstring formula is a *prediction* that assumes the hashes
behave randomly. The test measures the real thing: insert 1,000
keys, test 1,000 absent keys, and assert the observed rate is
below 0.05 (designed for 0.01; the test prints the actual number).
A quoted rate is marketing; a measured rate is engineering.

### What breaks if you remove it

Nothing breaks *correctly* — the LSM still returns right answers.
It just gets slow: every absent-key read opens every SSTable.
The filter is a pure optimisation, and a safe one, because a
false positive costs a read while a false negative is impossible.

### Real-world use

Cassandra and RocksDB put a Bloom filter in front of every
SSTable — exactly what `lsm.py` does. It is also how databases
avoid disk reads for keys that were never written.

---

## 3.5 — Redis-style store: `redis_store.py`

### The problem

You have the durability of a WAL (3.1) and the structures of a
database (3.2–3.4). What does the thing users actually talk to
look like?

### The idea

Keep everything in memory for speed — strings, lists, hashes,
key expiry — and make it survive a crash by logging every change
to the WAL *before* applying it (the 3.1 rule). The store is two
layers:

```
  +-------------------------------+      +------------------+
  |  RedisStore (persistence)     |      |  Store (memory)  |
  |  - mode="aof": log to WAL,    |----->|  strings, lists, |
  |    fsync, then apply          |      |  hashes, expiry  |
  |  - mode="snapshot": memory    |      +------------------+
  |    only; snapshot() dumps all |             |
  +-------------------------------+             v
           |                          TCP server (thread,
           v                          ephemeral port in tests)
     WAL file / snapshot file        line protocol: SET/GET/LPUSH/...
```

Data types, in one line each: strings are `SET`/`GET`; lists are
ordered collections with `LPUSH`/`RPUSH`/`LPOP`/`RPOP`/`LRANGE`;
hashes are field maps (`HSET`/`HGET`/`HGETALL`); expiry is lazy —
a key is checked on access, and `purge_expired` sweeps the rest.
`EXPIRE` sets a TTL in seconds; `TTL` reports `-1` (no expiry)
or `-2` (no such key).

The TCP server speaks a tiny line protocol (one command per line),
deliberately *not* Redis's RESP protocol: the point here is the
store and its persistence, not wire compatibility. `RedisServer`
runs in a thread on an ephemeral port; `Store` is the same logic
in-process, usable without any socket.

### The trade-off, measured: snapshot vs append-only

This is the build's central question, and the test answers it
with a crash, not an opinion:

```
  Crash under load: 50 writes, then drop the store without closing.

  mode="snapshot":  snapshot after 20 writes, then 30 more, then crash
                    -> recovered 20, LOST 30 (everything since the snapshot)
  mode="aof":       50 writes, then crash
                    -> recovered 50, LOST 0 (every write was fsynced first)
```

That pair of numbers *is* the decision: how much data can you
afford to lose, versus how much latency can you afford per write?
AOF pays one fsync per write and loses nothing acknowledged;
snapshots pay nothing per write and lose everything since the
last dump. Redis offers both, for exactly this reason — and its
real deployments usually run both at once (snapshot for fast
restart, AOF for the tail).

### What breaks if you remove it

Remove the WAL and a crash empties the store. Remove the fsync
and the WAL is a buffer that dies with the process. Remove
snapshots and restart means replaying a WAL that grows forever.
Remove expiry and dead keys accumulate until memory runs out.

### Real-world use

Redis — the in-memory store this build imitates, including its
two persistence modes (AOF and RDB snapshots) and its data types.

---

## B-tree vs LSM vs in-memory + WAL

| | B-tree (`btree.py`) | LSM (`lsm.py`) | In-memory + WAL (`redis_store.py`) |
|---|---|---|---|
| **Write path** | Walk down, maybe split nodes, rewrite pages in place | Dict assignment; flush whole sorted file when full | Dict assignment + one WAL fsync |
| **Why writes cost that** | Random I/O: the write goes where the key sorts | Sequential I/O: appends only, nothing rewritten | Memory speed, plus durability cost of the fsync |
| **Read path** | Walk down 2–4 levels, one page per level | Memtable, then SSTables newest-first (Bloom-gated) | Dict lookup — O(1) |
| **What reads pay** | ~4 page reads, always | Checking several files; more files = slower reads | Nothing — until a crash, when replay costs time |
| **Range scan** | Native: one in-order walk | Merge across files, newest wins | Sort the keys (no index) |
| **Deletes** | Remove in place (here: rebuild) | Tombstone; really gone only after compaction | Remove from memory (+ WAL record) |
| **Crash loses** | Nothing committed (pages + WAL in real engines) | Memtable since last flush, unless a WAL fronts it | AOF: nothing. Snapshot: since last snapshot |
| **Best for** | Mixed read/write, point lookups, ranges | Write-heavy ingestion, rarely-updated data | Ephemeral / cache data, hot working sets |
| **Real engine** | Postgres / MySQL indexes | RocksDB / Cassandra | Redis |

The pattern to notice: **every design moves work between writes
and reads**. The B-tree pays at write time to keep reads cheap.
The LSM pays at read time (and at compaction time) to keep writes
cheap. In-memory + WAL pays nothing at read time and pays for
durability at write time — and pays in *lost data* if it skips
the WAL. There is no engine that is cheapest at everything; there
is only the workload you actually have.

---

## Phase 3 checkpoint

Given a workload, pick an engine and defend it *from your own
measurements* — not from this README's claims. Run the tests,
read the printed numbers, and use them.

1. **Write-heavy log ingestion** — millions of small events
   arriving in order, rarely read back, almost never updated.
   Which engine, and what does the LSM's flush/compaction
   behaviour buy you that the B-tree's splits cost you?
2. **Read-heavy catalogue** — a product catalogue, read thousands
   of times per write, with frequent range queries ("all items in
   this category, sorted by price"). Which engine, and what would
   the LSM's multi-file reads cost you per query?
3. **Ephemeral cache** — session data that must be fast, may be
   rebuilt from the source of truth, and where losing the last
   minute of writes is annoying but not catastrophic. AOF or
   snapshot — and how large is the loss window you are accepting?
   (Hint: the crash test's "lost 30" *is* that window, measured.)

For each one, name the engine, name what it costs (write latency,
read latency, or data loss on crash), and quote a number from the
test output that backs you up. If you cannot quote a number, you
are guessing — go and measure it.
