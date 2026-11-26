"""Phase 6 tests — run: .venv/bin/python -m pytest tests/test_phase6.py -q

Covers every build: jitter vs no-jitter retry spread, circuit
breaker opening + half-open recovery, bulkhead isolation, request
ID propagation, histogram metrics, mixed-version migration,
token rejection, scheduler never double-running across a restart,
and the chaos report.
"""
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from phase6 import chaos as chaos_mod
from phase6.chaos import ReplicatedStore, run_chaos
from phase6.migration import (
    OldReaderError, contract, expand, expand_migrate_contract,
    migrate, mixed_version_roundtrip, read_new, read_old,
    write_v1, write_v2, write_v2_expanded,
)
from phase6.observability import (
    Histogram, Metrics, RequestContext, StructuredLogger, Tracer,
    extract_headers, get_request_id, inject_headers,
)
from phase6.resilience import (
    Bulkhead, BulkheadFullError, CircuitBreaker, CircuitOpenError,
    retry, retry_delays, simulate_retry_spike,
)
from phase6.trust import (
    AuthError, JobScheduler, LeaseStore, RpcClient, RpcServer,
    TokenStore,
)


# ------------------------------------------------------------------ retries
def test_no_jitter_retries_are_synchronised():
    """No jitter: 50 clients failing together all retry at t=0.1s."""
    times = simulate_retry_spike(n_clients=50, jitter=False)
    assert len(set(times)) == 1  # one single instant: the herd
    assert times[0] == pytest.approx(0.1)


def test_jitter_spreads_retries_out():
    """With jitter the same 50 clients spread across the window."""
    times = simulate_retry_spike(n_clients=50, jitter=True)
    assert len(set(times)) == 50  # no two retry at the same instant
    assert min(times) >= 0.0
    assert max(times) <= 0.1
    assert max(times) - min(times) > 0.05  # genuinely spread, not clumped
    assert statistics.pstdev(times) > 0.02


def test_retry_delays_double_each_time():
    assert retry_delays(3, base=0.1, jitter=False) == \
        pytest.approx([0.1, 0.2, 0.4])


def test_retry_succeeds_after_failures_and_gives_up():
    attempts = []

    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise ValueError("not yet")
        return "ok"

    assert retry(flaky, max_attempts=5, base_delay=0.01,
                 sleep=lambda s: None) == "ok"
    assert len(attempts) == 3

    def always_fails():
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        retry(always_fails, max_attempts=2, base_delay=0.01,
              sleep=lambda s: None)


# ---------------------------------------------------------- circuit breaker
class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_circuit_breaker_opens_after_threshold_and_fails_fast():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=10.0,
                             clock=clock)
    calls = []

    def failing():
        calls.append(1)
        raise RuntimeError("down")

    for _ in range(3):
        with pytest.raises(RuntimeError):
            breaker.call(failing)
    assert breaker.state == CircuitBreaker.OPEN
    # Open: the call is refused without even trying the function.
    with pytest.raises(CircuitOpenError):
        breaker.call(failing)
    assert len(calls) == 3


def test_circuit_breaker_half_open_probe_recovers():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=5.0,
                             clock=clock)
    with pytest.raises(RuntimeError):
        breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("down")))
    assert breaker.state == CircuitBreaker.OPEN
    clock.now += 6.0  # recovery timeout passes -> half-open probe
    assert breaker.call(lambda: "back") == "back"
    assert breaker.state == CircuitBreaker.CLOSED
    # And a failed probe re-opens it.
    with pytest.raises(RuntimeError):
        breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("down")))
    assert breaker.state == CircuitBreaker.OPEN


# ------------------------------------------------------------------ bulkhead
def test_bulkhead_isolates_slow_dependency():
    bulkhead = Bulkhead({"slow-db": 1, "fast-cache": 2})
    # The slow dependency fills its only slot...
    with bulkhead.hold("slow-db"):
        assert bulkhead.available("slow-db") == 0
        # ...so a second slow call is rejected immediately...
        with pytest.raises(BulkheadFullError):
            bulkhead.run("slow-db", lambda: "never runs")
        # ...but the healthy dependency is untouched.
        assert bulkhead.run("fast-cache", lambda: "ok") == "ok"
        assert bulkhead.available("fast-cache") == 2
    assert bulkhead.available("slow-db") == 1


# -------------------------------------------------------------- observability
def test_request_id_follows_a_call_chain():
    """One ID set at the edge shows up in every service's log line."""
    logs_a, logs_b = [], []
    logger_a = StructuredLogger(sink=logs_a, service="gateway")
    logger_b = StructuredLogger(sink=logs_b, service="orders")

    def downstream(headers):
        # The downstream service picks the ID out of the headers
        # and logs under it — the same ID, not a new one.
        with RequestContext(extract_headers(headers)):
            logger_b.log("order created")

    with RequestContext("req-123") as rid:
        logger_a.log("request received")
        downstream(inject_headers())
        assert get_request_id() == rid == "req-123"

    assert logs_a[0]["request_id"] == "req-123"
    assert logs_b[0]["request_id"] == "req-123"
    assert logs_a[0]["service"] == "gateway"
    assert logs_b[0]["service"] == "orders"
    # Outside the context, there is no ID to leak into other work.
    assert get_request_id() is None


def test_histogram_percentiles_computed_by_hand():
    hist = Histogram()
    for value in range(1, 101):  # 1..100ms
        hist.observe(value)
    assert hist.count == 100
    assert hist.mean == pytest.approx(50.5)
    assert hist.p50 == 50
    assert hist.p90 == 90
    assert hist.p99 == 99
    assert Histogram().p99 is None  # empty histogram: no percentile


def test_metrics_registry_counts_and_times():
    metrics = Metrics()
    metrics.counter("requests").inc()
    metrics.counter("requests").inc(2)
    metrics.histogram("latency").observe(0.05)
    assert metrics.counter("requests").value == 3
    assert metrics.histogram("latency").count == 1


def test_trace_links_parent_child_and_shares_trace_id():
    tracer = Tracer()
    with tracer.span("handle request", service="gateway") as root:
        with tracer.span("db query", parent=root, service="db") as child:
            time.sleep(0.001)
            assert child.trace_id == root.trace_id
            assert child.parent_id == root.span_id
            assert child.span_id != root.span_id
        assert root.parent_id is None
    assert root.duration is not None and root.duration >= 0
    tree = tracer.trace_tree(root.trace_id)
    assert len(tree) == 1
    assert tree[0]["name"] == "handle request"
    assert len(tree[0]["children"]) == 1
    assert tree[0]["children"][0]["name"] == "db query"
    rendered = tracer.render(root.trace_id)
    assert "handle request" in rendered and "db query" in rendered


# ----------------------------------------------------------------- migration
def test_mixed_version_old_and_new_nodes_together():
    """During EXPAND, old and new nodes read each other's writes."""
    # Old node writes v1; new node reads it (fallback to dollars).
    old_written = write_v1("ord-1", 12.34)
    assert read_new(old_written)["amount_cents"] == 1234
    # New node writes expanded v2; old node reads it (ignores extras).
    new_written = write_v2_expanded("ord-2", 9.99)
    assert read_old(new_written)["amount_cents"] == 999
    # Both readers agree on every expanded record.
    for old, new in mixed_version_roundtrip([old_written, new_written]):
        assert old["amount_cents"] == new["amount_cents"]


def test_skipping_contract_step_breaks_old_readers():
    """Contract too early: a v1 reader gets a record it can't read."""
    records = [write_v1("ord-1", 12.34)]
    expanded = expand(records)          # step 1: both fields present
    assert read_old(expanded[0])["amount_cents"] == 1234  # still fine
    contracted = contract(expanded)     # step 3 WITHOUT waiting
    with pytest.raises(OldReaderError):
        read_old(contracted[0])
    # The new reader is unaffected — the breakage is one-sided,
    # which is exactly why the step order matters.
    assert read_new(contracted[0])["amount_cents"] == 1234


def test_expand_migrate_contract_end_to_end_is_idempotent():
    records = [write_v1("ord-1", 12.34), write_v1("ord-2", 0.99)]
    done = expand_migrate_contract(records)
    assert all("amount" not in r for r in done)
    assert [read_new(r)["amount_cents"] for r in done] == [1234, 99]
    assert [r["currency"] for r in done] == ["USD", "USD"]
    # Migrating twice changes nothing the second time.
    assert migrate(migrate(records)) == migrate(records)
    # Final v2 writes carry only the new shape.
    assert write_v2("ord-3", 500) == {
        "version": 2, "id": "ord-3",
        "amount_cents": 500, "currency": "USD"}


# ---------------------------------------------------------------------- trust
def test_token_checked_rpc_rejects_missing_and_invalid_tokens():
    tokens = TokenStore()
    server = RpcServer(tokens)
    server.register("add", lambda a, b, principal: a + b)
    good = tokens.issue("node-a")

    assert RpcClient(server, good).call("add", a=2, b=3) == 5
    with pytest.raises(AuthError):
        server.call("add", token=None, a=2, b=3)          # missing
    with pytest.raises(AuthError):
        server.call("add", token="tok-forged", a=2, b=3)  # invalid
    tokens.revoke(good)
    with pytest.raises(AuthError):
        RpcClient(server, good).call("add", a=2, b=3)     # revoked


def test_scheduler_never_double_runs_across_restart(tmp_path):
    """A lease held by a crashed scheduler blocks a new scheduler."""
    store = LeaseStore(tmp_path)
    runs = []
    scheduler1 = JobScheduler(store, owner="sched-1")
    # Simulate scheduler-1 crashing mid-run: it takes the lease and
    # never releases it (no try_run finally-block runs).
    assert store.acquire("nightly-report", "sched-1", ttl_seconds=60)
    # A fresh scheduler process, same persisted lease directory...
    store2 = LeaseStore(tmp_path)  # re-opened, as after a restart
    scheduler2 = JobScheduler(store2, owner="sched-2")
    assert scheduler2.try_run("nightly-report",
                              lambda: runs.append(1)) is False
    assert runs == []  # the job did NOT run twice at once
    assert store2.holder("nightly-report") == "sched-1"

    # ...and once the crashed holder's lease expires, it may run.
    assert store.acquire("quick-job", "sched-1", ttl_seconds=0.05)
    time.sleep(0.1)
    assert scheduler2.try_run("quick-job",
                              lambda: runs.append(1)) is True
    assert runs == [1]


def test_two_schedulers_racing_run_job_only_once(tmp_path):
    store = LeaseStore(tmp_path)
    runs = []

    def job():
        runs.append(1)
        time.sleep(0.2)  # hold the lease long enough that the
        # racing scheduler's acquire lands while it is still held

    results = []
    threads = [
        threading.Thread(
            target=lambda s=JobScheduler(store, owner=f"s-{i}"):
            results.append(s.try_run("job", job)))
        for i in range(2)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert runs == [1]  # exactly one run, despite the race


# ---------------------------------------------------------------------- chaos
def test_chaos_report_has_all_three_sections():
    report = run_chaos(seed=42)
    assert report["correct"], "nothing stayed correct?"
    assert report["degraded"], "nothing degraded?"
    assert report["broken"], "nothing broke — suspicious for chaos"
    for section in ("correct", "degraded", "broken"):
        for item in report[section]:
            assert item["what"] and item["proof"]  # proof, not vibes
    assert "summary" in report
    assert report["seed"] == 42


def test_chaos_invariants_hold_after_everything():
    """The store's own guarantees, checked after the full scenario."""
    store = ReplicatedStore()
    assert store.put("x", 1, version=1, msg_id="a") == "applied"
    assert store.put("x", 1, version=1, msg_id="a") == "duplicate-ignored"
    store.set_partition([{0, 1}, {2}])
    assert store.put("x", 2, version=2, msg_id="b") == "applied"
    store.heal()
    assert store.get("x", node=2) == 2


def test_chaos_runs_as_a_script():
    proc = subprocess.run(
        [sys.executable, "-m", "phase6.chaos"],
        capture_output=True, text=True, timeout=30,
        cwd=str(Path(chaos_mod.__file__).resolve().parent.parent),
    )
    assert proc.returncode == 0, proc.stderr
    assert "RESILIENCE REPORT" in proc.stdout
    assert "STAYED CORRECT" in proc.stdout
    assert "BROKE" in proc.stdout
