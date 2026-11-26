# Distributed Systems in Python — for Nisith

A personalised, Python-only course: understand distributed systems by
building them, then breaking them on purpose. Based on the handbook
`Distributed Systems in Python` (6 phases, 18 builds, ~12 weeks).
This is a reading course as well as a code course: every phase has a
README written to be read, with ASCII diagrams, real-world use cases,
failure modes, and a checkpoint question. There is no homework unless
you ask for it — read a chunk, read the code, ask Muse questions.

## How to read this repo

Each phase is one folder, each build is one small module:

```
phase1/  Thinking distributed — echo node, unique IDs, gossip, logical clocks
phase2/  Agreement — naive leader election, CRDTs, Raft, linearizable KV
phase3/  Storage — WAL, B-tree, mini LSM, Bloom filter, Redis-style store
phase4/  Scaling — consistent-hash sharding, cache, queue, load balancing, transactions
phase5/  Real systems — Kafka-style log, coordination service, mini-search, labs
phase6/  Running it — retries, circuit breaker, tracing, migrations, leases, chaos
```

Every module has a short docstring explaining the idea in plain
English. Every phase has a `README.md` with diagrams, use cases, and
its checkpoint. Start with `phase1/README.md` and read in order —
each phase reuses the instincts of the one before it.

```
How a chunk works
  Intuition  ->  Tiny lab  ->  Build (tests first)  ->  Break it
  (why it exists)   (30-60 lines)   (the real build)   (kill a node, drop
                                                    messages, split the net)
```

A module is "done" when you can answer, without notes: what problem
does this solve? What breaks if I remove it? What does my code do
when a node dies mid-operation?

## How to run the tests

Python 3.12 only. The virtual environment is already set up:

```bash
cd ~/workspace/ds-course
.venv/bin/python -m pytest -q
```

Expected result: **162 passed** (about 3 seconds). Run one phase
with e.g. `.venv/bin/python -m pytest tests/test_phase3.py -q`.
The chaos exercise also runs standalone:

```bash
.venv/bin/python -m phase6.chaos
```

## Course map

| Phase | Builds | You will be able to explain |
|---|---|---|
| 1. Thinking distributed | Echo node, unique IDs, gossip, Lamport + vector clocks | Why "at the same time" does not exist; ordering, loss, duplication |
| 2. Agreement | Leader election, CRDTs, Raft, linearizable KV | Quorums, terms, commit; strong vs eventual consistency |
| 3. Storage | WAL, B-tree, mini LSM, Bloom filter, Redis-style store | Why databases are a log plus an index; crash recovery |
| 4. Scaling | Sharded KV, cache, queue, load balancing, 2PC vs saga | Consistent hashing, cache stampedes, flow control |
| 5. Real systems | Streaming log, coordination, mini-search, DHT/MapReduce/workflow/BFT labs | How Kafka, etcd and search recombine Phases 1-4 |
| 6. Running it | Retries, circuit breaker, tracing, migrations, leases, chaos | Idempotency, circuit breakers, observability |

Capstones (pick two, after Phase 6): Mini-etcd first (recommended),
then Mini-Dynamo — together they force the CP vs AP contrast.
Mini-Kafka, Mini-Spanner (lite), Mini-Temporal and Mini-VectorDB
are the other options. "Finished" means: code, tests including a
partition or crash test, a resilience note, and a README with a
diagram and your trade-offs. Capstone code is **not** in this repo
yet — that is the next step, not a gap in the phases.

## Toolkit — deliberately small

`asyncio`, sockets, `json`, `struct`, `hashlib`, `zlib`,
`dataclasses`, `typing`, `pytest`. No web framework, no ORM, no
external KV store — if a library does the thing you are learning,
you do not use the library yet. The only dependency beyond the
standard library is `pytest` (9.2.0, in `.venv`).

## Honest Python limits

This code is slower than production Rust/Go engines, on purpose:
you are measuring the *shape* of trade-offs (how costs grow), not
chasing benchmarks. The one place Python's speed genuinely limits
scale is Mini-VectorDB — keep datasets small there and say so in
the README. The teaching simulations are also mostly in-process
and tick-driven rather than real multi-process networks, so tests
stay deterministic and fast; the ideas (terms, quorums, commit
index, dedup by ID) are the real ones.

## What is simplified (and where it is stated)

Each module's docstring and phase README say what was simplified:

- **Phase 1:** gossip is a synchronous round-based simulation, not
  real sockets; Snowflake raises on sequence overflow instead of
  waiting for the next millisecond (the production choice is
  documented). There is **no TCP echo server / gRPC lab** in this
  build — the handbook's one-off gRPC comparison lab was left out
  rather than adding a `grpcio` dependency; see "Still missing".
- **Phase 2:** Raft membership is add-only via a committed
  `("add_node", id)` log entry (no joint consensus, no removal);
  persistence is JSON, written atomically.
- **Phase 3:** B-tree `delete` rebuilds from surviving keys
  (correct, O(n)); SSTables are JSON-lines files loaded whole;
  the Redis-style server speaks a tiny line protocol, not RESP.
- **Phase 4:** 2PC's block is demonstrated by participants stuck
  `"uncertain"` with no way to resolve without the coordinator.
- **Phase 5:** no replication anywhere in Phase 5 on purpose —
  the log is single-copy, the coordination tree is single-process
  (labelled teaching stub), search shards have no replicas. Each
  module names this gap and points at Phase 2 Raft as the fix.
  The BFT lab is a 3f+1 vote model only — no full BFT system.
- **Phase 6:** the chaos store is in-memory (no disk log), so
  all-3-nodes-dying loses state; the report says so and points
  at the Phase 3 durable log as the fix. TLS is out of scope,
  named as a next step.

## Still missing

- The Phase 1 TCP echo server / tiny gRPC comparison lab
  (handbook Build 1.4 tail). Deliberately omitted to keep the
  repo dependency-free; it can be added later as an optional
  lab with `grpcio` clearly marked optional.
- Capstone builds (Mini-etcd, Mini-Dynamo, etc.) — not started;
  they reuse the phase builds and are the next step after Phase 6.
- No GitHub remote is configured in this local repo. The empty
  public repo `gambitns/distributed-systems-python` already
  exists on GitHub (created 2026-11-27); pushing this code there
  is a separate step for the parent agent, not done here.
