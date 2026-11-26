# Phase 6 — Hardening: Make It Survive the Real World

*Reading chunk — read and understand; there is no homework. Run the
tests (` .venv/bin/python -m pytest tests/test_phase6.py -q`) and the
chaos script (` .venv/bin/python -m phase6.chaos`) to see each idea
working, then read the code it points to.*

Phases 1–5 built a system that works when everything works. Phase 6
is about what happens when things don't — because in production,
they won't, usually at 3am. Four builds, one exercise:

1. **Resilience** (`phase6/resilience.py`) — retries, circuit breaker, bulkhead
2. **Observability** (`phase6/observability.py`) — logs, metrics, traces
3. **Migration** (`phase6/migration.py`) — expand, migrate, contract
4. **Trust** (`phase6/trust.py`) — token-checked RPC, leased job scheduler
5. **The hardening exercise** (`phase6/chaos.py`) — break it on purpose

> **TLS is out of scope** for this teaching code except as a named
> next step. The token check in `trust.py` shows the *shape* of
> authentication (check first, then dispatch); real services do
> this with mutual TLS and short-lived certificates. No TLS
> dependency has been added. Next step when you want it: put the
> RPC layer behind TLS with per-service certificates, and replace
> the static tokens with something that expires.

---

## Build 1 — Resilience: retries, circuit breaker, bulkhead

### The problem

```
  client ──> service B ──> service C
                │  (C is slow / down)
                ▼
           client waits... waits... retries... retries...
           every client does this at once → B dies too
```

One slow dependency can kill its callers, and their callers, all the
way up. Three tools stop the cascade, each doing a different job.

### Step 1: retries with exponential backoff + jitter

A failed call is often transient — a blip, a restart, a dropped
packet — so retrying is reasonable. But *how* you retry decides
whether you help or hurt.

```
  attempt 1 fails ── wait 0.1s ──► attempt 2 fails ── wait 0.2s ──► attempt 3
```

Waiting longer each time (exponential backoff: 0.1, 0.2, 0.4, …)
gives the struggling service breathing room. `retry()` in
`resilience.py` does this, with the sleep injectable so tests run
instantly.

### Step 2: jitter, or why backoff alone is not enough

Imagine 50 clients all fail at the same instant. With plain
backoff they all wait exactly 0.1s — and all retry at the *same*
instant. The service that just recovered gets hit by 50 requests
in one millisecond, falls over again, and the cycle repeats. That
is a **thundering herd**: a synchronised retry spike.

```
  NO JITTER — all 50 retries land on one instant:

  requests
    ^
  50│ █
    │ █
    └──────────► time
              0.1s

  WITH JITTER — the same 50 retries spread across the window:

  requests
    ^
    │ ▂ ▃ ▂ ▄ ▃ ▂ ▄ ▂ ▃
    └──────────► time
              0 ──── 0.1s
```

Jitter ("full jitter": pick a uniform random wait in `[0, cap]`)
keeps the same average wait but spreads retries out. The test
`test_jitter_spreads_retries_out` proves it: without jitter, 50
simulated clients produce exactly 1 distinct retry time; with
jitter, 50 distinct times spread across the window. Same code,
one random number — the difference between a second outage and a
recovery.

**Real-world use:** any microservice client (HTTP, gRPC). Every
serious client library has this: AWS SDKs, gRPC retries, Kubernetes
controllers.

### Step 3: circuit breaker

Retries help when failures are rare. When a service is *down*,
retrying is just hammering a corpse — and each attempt holds a
thread, a connection, and a caller's patience. The circuit breaker
stops calling at all for a while:

```
  CLOSED ── N failures in a row ──► OPEN ── timeout ──► HALF-OPEN
     ▲                                  │  (one probe call)
     │                                  ├─ probe succeeds ──► CLOSED
     └──── probe succeeds ───────────────┘
     └──── probe fails ──► OPEN again
```

- **Closed:** calls pass through; failures count.
- **Open:** calls fail fast with `CircuitOpenError` — the function
  is never even invoked, so no thread waits on a dead service.
- **Half-open:** after the recovery timeout, one probe is allowed
  through. Success closes the breaker; failure re-opens it.

`CircuitBreaker.call()` takes an injectable clock, so the tests
move time forward by hand instead of sleeping. The key test:
after 3 failures the breaker opens and the next call is refused
*without the function running at all* — count the calls and see.

**Failure mode if removed:** a dead dependency turns into a
thread-pool exhaustion outage in its callers. The breaker is what
turns "service C is down" into "service C is down" instead of
"everything is down".

### Step 4: bulkhead

Even with a breaker, a *slow* (not dead) dependency can hurt you:
each call waits the full timeout, and enough concurrent slow calls
eat every thread in your pool. The bulkhead gives each dependency
its own small pool of slots — watertight compartments in a ship:

```
  pool:  [ slow-db: 2 slots ]  [ fast-cache: 10 slots ]

  slow-db fills its 2 slots → next slow call fails FAST
  fast-cache still has all 10 slots → healthy traffic unaffected
```

`Bulkhead.run(name, fn)` raises `BulkheadFullError` immediately
when that dependency's pool is full. It never queues and never
borrows slots from another pool. The test holds slow-db's only
slot and shows a second slow call rejected while fast-cache still
answers.

**Real-world use:** thread pools and connection pools per
downstream service — this is why libraries let you configure a
pool *per host*, not one global pool.

---

## Build 2 — Observability: logs, metrics, traces

### The problem

```
  "It was slow yesterday at 3am."
  Which request? Which service? Slow where — network, DB, or queue?
```

Without observability you are guessing. Three tools answer three
different questions, and you need all three:

| Tool | Question it answers |
|------|---------------------|
| Structured logs | What happened to *this one* request? |
| Metrics | How is the system doing *in aggregate*? |
| Traces | Where did the time go *across services*? |

### Step 1: structured logs + request ID propagation

A log line should be one JSON object, not a sentence humans have
to parse — machines grep JSON, humans grep sentences and miss
things. And every line carries a `request_id`:

```
  {"service": "gateway", "event": "request received", "request_id": "req-123"}
  {"service": "orders",  "event": "order created",   "request_id": "req-123"}
```

One ID follows the request across services: the gateway creates
it (or takes it from an incoming header), passes it in outgoing
headers (`inject_headers` / `extract_headers`), and every service
logs under it. Grep one ID, get the whole journey.

`RequestContext` uses a `contextvars.ContextVar`, so the ID
follows async tasks too — a plain global would leak between
concurrent requests, and a thread-local would not follow `asyncio`
tasks that hop threads. The test runs a two-service call chain
and checks both services' log lines carry the same ID, and that
the ID disappears outside the context instead of leaking into
unrelated work.

### Step 2: metrics — counters and hand-computed histograms

- **Counter:** a number that only goes up — requests served,
  errors seen. The alert math below is built on counters.
- **Histogram:** latency samples with percentiles computed by
  hand. There is no magic here, and that is the point: keep every
  sample, sort them, take the value at the percentile's position.
  p50 is the middle sample, p99 the sample 99% of the way up.
  Production systems bucket samples to save memory; the idea is
  identical. `Histogram.percentile()` shows the whole trick in
  four lines.

Why percentiles, not averages? An average hides the users who
suffered: if 99 requests take 10ms and 1 takes 10 seconds, the
average is ~110ms ("fine") while p99 is 10 seconds ("one user in
a hundred had a terrible time"). Always alert on p99, never on
the mean.

### Step 3: distributed tracing — one real trace

A trace is one request's journey drawn as a tree of spans:

```
  gateway:handle request [12.4ms]
    orders:create order [8.1ms]
      db:insert order [5.2ms]
    payments:charge card [3.0ms]
```

`Tracer` keeps spans in memory: each span has a `trace_id`
(shared by the whole tree), a `span_id`, and a `parent_id`
linking it to its parent. `trace_tree()` rebuilds the tree,
`render()` prints it as above. This is the small version of what
OpenTelemetry + Jaeger do in production — same concepts
(trace/span/parent), no agent, no collector, no network. The test
builds a two-span trace and checks the parent/child link, the
shared trace ID, and the rendered tree.

### Two alerts that would wake someone (and stay quiet on noise)

These live in the `observability.py` docstring too:

1. **Error rate:** `errors / requests > 5% over 10 minutes AND
   at least 100 requests`. The volume floor is the whole trick:
   2 errors out of 3 requests is 66% but means nothing. Page
   only when both conditions fire.
2. **Latency:** `p99 latency > 1s for 10 consecutive minutes` on
   a user-facing endpoint. A single slow request, or one bad
   minute, is noise; ten bad minutes is a real regression or
   overload.

Neither fires on a deploy blip, a single timeout, or a quiet
overnight service with three requests — which is the difference
between an alert and an alarm clock you learn to ignore.

**Failure mode if removed:** you find out about outages from
users, and you debug them by guessing. Observability is not
polish; it is how you know whether the other three builds are
even working.

---

## Build 3 — Migration: expand, migrate, contract

### The problem

During a rolling deploy, old and new code run side by side:

```
  time ──►
  [v1 v1 v1] ──► [v1 v1 v2] ──► [v1 v2 v2] ──► [v2 v2 v2]
                  ▲ mixed-version window ▲
```

If v2 writes a message v1 cannot read, or v1 writes one v2
cannot read, the deploy breaks live traffic. The safe order is
always **expand → migrate → contract**:

### Step 1: EXPAND — add the new field, keep the old one

Writers write *both* fields; readers tolerate both (old readers
ignore keys they don't know; new readers fall back to the old
field). Old and new nodes can now run together — this is the
mixed-version window, and the test
`test_mixed_version_old_and_new_nodes_together` lives in it.

### Step 2: MIGRATE — backfill the stored data

Old stored records get the new field filled in. Nothing changes
shape; data just catches up. Idempotent: running it twice changes
nothing the second time (the test checks this).

### Step 3: CONTRACT — only now, remove the old field

Only once no old reader is left. Do it early and an old reader
crashes or silently reads the wrong value.

### The worked example: v1 → v2 for an "order" message

```
  v1: {"version": 1, "id": "ord-1", "amount": 12.34}
         dollars as a float — floats and money are a bad mix

  v2 (expanded): {"version": 2, "id": "ord-1", "amount": 12.34,
                  "amount_cents": 1234, "currency": "USD"}

  v2 (contracted): {"version": 2, "id": "ord-1",
                    "amount_cents": 1234, "currency": "USD"}
```

`read_old()` needs `amount` and ignores the rest;
`read_new()` prefers `amount_cents` and falls back to `amount`
for pre-migration records. The test that matters most is
`test_skipping_contract_step_breaks_old_readers`: contract the
field while a v1 reader is still running and it raises
`OldReaderError` — the failure is included on purpose, so you
can *see* the skipped step break instead of taking it on trust.

**Real-world use:** any rolling deploy — database columns
(add nullable → backfill → make non-null / drop old), API
versions, Protobuf/Avro schema evolution, Kafka message formats.
The rule never changes: readers must tolerate both shapes before
writers are allowed to produce only the new one.

**Failure mode if removed:** deploys become big-bang events
(stop everything, migrate, start everything) — or worse, rolling
deploys that corrupt data for the users who happen to hit a
mixed-version pair.

---

## Build 4 — Trust: token-checked RPC + leased job scheduler

### Step 1: token-checked RPC

Every call between nodes must carry a valid token; a missing or
wrong token is rejected *before* the handler runs:

```
  client ── call("add", token=?) ──► server
                                      ├─ token valid? ──► handler runs
                                      └─ token bad/missing? ──► AuthError
```

`TokenStore` issues and revokes tokens; `RpcServer.call()`
validates first, then dispatches; `RpcClient` always sends its
token, so a caller cannot forget to. The test checks all four
cases: valid token works, missing token rejected, forged token
rejected, revoked token rejected.

This is deliberately a teaching stand-in, not production auth:
a shared static token is not mutual TLS, tokens here do not
expire, and there is no per-service identity. The *shape* —
authenticate first, then dispatch, never the other way round —
is the same shape real systems use. TLS is the named next step
(see the note at the top of this file).

### Step 2: a job scheduler that never double-runs a job

Some jobs must run exactly once at a time — "send the nightly
report", "rebuild the index". Two schedulers alive at once (a
deploy overlap, a restart) must not both run it. The answer is a
**lease**: an exclusive lock with an expiry.

```
  scheduler A ── acquire("nightly-report", ttl=30s) ──► runs the job
  scheduler B ── acquire("nightly-report", ttl=30s) ──► NO (held) → skips
  scheduler A crashes mid-run ──► lease expires after 30s ──► B may take over
```

The expiry (TTL) is what saves you when a holder crashes
without releasing: the job is delayed, not wedged forever. The
lease survives a restart because `LeaseStore` persists leases to
a JSON file in a directory passed in (atomically — write a temp
file, then rename — so a crash mid-write cannot corrupt it), and
expiry uses wall-clock time so a lease outlives its process.
The store is labelled what it is: a teaching stand-in for the
Phase 5 coordination service (etcd / ZooKeeper / Consul), which
does the same job with consensus instead of a file.

The test `test_scheduler_never_double_runs_across_restart`
simulates the crash exactly: scheduler 1 takes the lease and
never releases it, a fresh scheduler is built over the *same*
directory, and it must refuse to run the job — then, after a
short TTL expires, it may. A second test races two schedulers
in threads and asserts the job ran exactly once.

**Real-world use:** cron with leases, Temporal / Cadence
workflows, Kubernetes CronJobs with concurrency policies,
leader-elected schedulers. Anywhere "run this, but only once".

**Failure mode if removed:** duplicate reports, double charges,
two index rebuilds fighting over the same tables. The lease is
cheap; the duplicate is expensive.

---

## The hardening exercise — chaos.py

`python -m phase6.chaos` runs a scripted chaos scenario against a
small in-process replicated store (3 nodes, majority writes,
idempotent messages) and prints a one-page resilience report.
`run_chaos()` returns the same report as a dict, so pytest can
check it — the report is the deliverable, not the code.

The scenario, in order:

```
  baseline write → random node kill → 200ms delay → duplicated
  message → reordered message → FULL PARTITION → heal →
  majority down → restart
```

A typical run reports 6 things stayed correct, 1 degraded,
3 broke:

- **Stayed correct:** acknowledged writes survive a node kill
  and the restarted node catches up; a duplicated message
  applies exactly once (dedup by message ID); a stale reordered
  write does not overwrite a newer version; after a heal the
  minority node catches up; a write rejected during the outage
  retries cleanly afterwards.
- **Degraded:** the 200ms-delayed write still landed, just
  slowly — slowness by design, not failure.
- **Broke:** (1) during the partition, a read served by the
  minority node returned stale data — *accepted consciously*,
  because reads are served locally for availability; the fix
  would be majority-reads at latency cost. (2) With 2 of 3 nodes
  down, writes were rejected — the store was unavailable, not
  incorrect; *accepted*, because a 3-node majority cannot survive
  2 failures (the fix is 5 nodes). (3) If all 3 nodes die at once,
  in-memory state is lost — the fix is the durable log from
  Phase 3, not more chaos.

### What we guarantee, what we do not, and what it costs

| | |
|---|---|
| **We guarantee** | An acknowledged write is never lost and never applied twice. A write with no majority is rejected, never half-applied. |
| **We do NOT guarantee** | Availability without a majority; fresh reads from a partitioned minority; durability if all nodes die at once. |
| **What it costs** | Majority writes (slower than one node, and unavailable when a majority is down); message IDs and versions on every write (storage + code); the operational burden of watching the alerts in Build 2 so you *know* when the breaker opens. |

That last row is the point of the exercise: every hardening
choice is a trade. The report forces the trade to be written
down — what stayed correct *with the line that proves it*, what
degraded and whether that was the design or a surprise, what
broke and the fix or the conscious decision to accept it. A
resilience claim without a proof line is a hope; the report is
what turns it into a guarantee you can point at.

---

## How the pieces fit together

```
  request ──► [bulkhead + breaker + retry] ──► downstream service
                  │                    │
                  ▼                    ▼
              metrics + traces + structured logs (request_id)
                  │
                  ▼
              alerts fire only on real problems
                  │
  deploys ──► [expand → migrate → contract] ──► no mixed-version breakage
  jobs ────► [leases] ──► never twice at once, even across restarts
  trust ───► [token-checked RPC] ──► strangers cannot call your nodes
  proof ───► [chaos report] ──► what survives, what doesn't, what it costs
```

## Files

- `phase6/resilience.py` — retries + jitter, circuit breaker, bulkhead
- `phase6/observability.py` — structured logs, request ID, metrics, tracer
- `phase6/migration.py` — expand / migrate / contract, v1 → v2 orders
- `phase6/trust.py` — token-checked RPC, persisted lease store, scheduler
- `phase6/chaos.py` — the hardening exercise (`python -m phase6.chaos`)
- `tests/test_phase6.py` — 20 tests covering every build above
