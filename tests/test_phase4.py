"""Phase 4 tests -- sharding, cache stampede, queue, load balancing, transactions.

Run: .venv/bin/python -m pytest tests/test_phase4.py -q
"""
import threading
import time

import pytest

from phase4.sharding import (
    ConsistentHashRing,
    DirectoryService,
    ShardedKV,
    naive_moved_fraction,
    naive_shard,
)
from phase4.cache import LRUCache, SlowStore, simulate_concurrent_gets
from phase4.queue import MessageQueue, QueueFull
from phase4.load_balancing import (
    ApiGateway,
    Backend,
    LoadBalancer,
    NoHealthyBackend,
    RateLimited,
    RateLimiter,
    Unauthorized,
)
from phase4.transactions import (
    CoordinatorCrashed,
    EventLog,
    EventSourcedAccount,
    Participant,
    Saga,
    SagaStep,
    TransactionCoordinator,
    fold_events,
    order_saga,
)

KEYS = [f"user:{i}" for i in range(2000)]


# ------------------------------------------------------------ 4.1 sharding
def test_ring_assigns_same_key_to_same_node_and_covers_all_keys():
    ring = ConsistentHashRing(["s1", "s2", "s3"])
    assert ring.get_node("user:42") == ring.get_node("user:42")
    owners = {ring.get_node(k) for k in KEYS}
    assert owners == {"s1", "s2", "s3"}


def test_ring_balanced_with_virtual_nodes():
    ring = ConsistentHashRing(["s1", "s2", "s3"], virtual_nodes=100)
    counts = {n: 0 for n in ("s1", "s2", "s3")}
    for k in KEYS:
        counts[ring.get_node(k)] += 1
    # Each shard should hold roughly a third; allow generous slack.
    assert max(counts.values()) / min(counts.values()) < 1.5


def test_consistent_hashing_moves_far_fewer_keys_than_naive_modulo():
    moved_consistent = ShardedKV(["s1", "s2", "s3"])
    for k in KEYS:
        moved_consistent.put(k, k)
    report = moved_consistent.add_shard("s4")
    # Adding a 4th shard should move ~1/4 of keys, not ~3/4.
    assert report["total"] == 2000
    assert 0.10 < report["fraction_moved"] < 0.40, report
    # No key lost or duplicated in the move.
    assert sorted(moved_consistent.keys()) == sorted(KEYS)
    assert all(moved_consistent.get(k) == k for k in KEYS[:50])

    naive = naive_moved_fraction(KEYS, 3, 4)
    assert naive > 0.6, naive
    assert report["fraction_moved"] < naive


def test_naive_modulo_moves_almost_all_keys():
    assert naive_moved_fraction(KEYS, 3, 4) > 0.6
    assert naive_moved_fraction(KEYS, 4, 5) > 0.6
    # And it is deterministic per key.
    assert naive_shard("user:1", 3) == naive_shard("user:1", 3)


def test_sharded_kv_put_get_delete_and_remove_shard():
    kv = ShardedKV(["a", "b"])
    kv.put("k1", "v1")
    kv.put("k2", "v2")
    assert kv.get("k1") == "v1"
    assert kv.get("missing") is None
    assert kv.delete("k1") is True
    assert kv.get("k1") is None
    assert kv.delete("k1") is False
    # Removing a shard re-homes its keys; nothing is lost.
    shard_of_k2 = kv.shard_for("k2")
    other = "b" if shard_of_k2 == "a" else "a"
    kv.remove_shard(shard_of_k2)
    assert kv.get("k2") == "v2"
    assert kv.ring.nodes == [other]


def test_directory_service_lookup_and_add_shard():
    directory = DirectoryService(["s1", "s2"])
    directory.put("user:7", "data")
    assert directory.lookup("user:7") in ("s1", "s2")
    assert directory.get("user:7") == "data"
    report = directory.add_shard("s3")
    assert "s3" in directory.shards()
    assert directory.get("user:7") == "data"
    assert report["fraction_moved"] < 0.5


# -------------------------------------------------------------- 4.2 cache
def _hot_cache(ttl=0.05, latency=0.01):
    store = SlowStore({"hot": "value"}, latency=latency)
    cache = LRUCache(store, capacity=10, default_ttl=ttl)
    assert cache.get("hot") == "value"
    return store, cache


def test_cache_hit_miss_and_ttl_expiry():
    store, cache = _hot_cache(ttl=0.05)
    assert cache.get("hot") == "value"  # hit
    assert cache.stats()["hits"] >= 1
    time.sleep(0.07)
    assert cache.get("hot") == "value"  # expired -> reload from store
    assert store.hits >= 2


def test_lru_eviction_is_hand_rolled_and_evicts_least_recently_used():
    store = SlowStore({f"k{i}": f"v{i}" for i in range(5)}, latency=0)
    cache = LRUCache(store, capacity=3, default_ttl=60)
    cache.put("k1", "v1")
    cache.put("k2", "v2")
    cache.put("k3", "v3")
    cache.get("k1")  # k1 now most recently used; k2 is LRU
    cache.put("k4", "v4")  # capacity exceeded -> evict k2, not k1
    assert len(cache) == 3
    assert cache.stats()["evictions"] == 1
    assert "k2" not in cache.keys_mru_first()
    assert "k1" in cache.keys_mru_first()
    assert cache.keys_mru_first()[0] == "k4"


def test_stampede_naive_get_hits_store_many_times():
    store, cache = _hot_cache(ttl=0.05, latency=0.01)
    time.sleep(0.07)  # hot key expires
    store.reset_hits()
    hits, results = simulate_concurrent_gets(cache, "get", "hot", n_threads=20)
    assert results == ["value"] * 20
    assert hits >= 10, f"expected a stampede, got only {hits} store hits"


def test_stampede_single_flight_hits_store_once():
    store, cache = _hot_cache(ttl=0.05, latency=0.01)
    time.sleep(0.07)
    hits, results = simulate_concurrent_gets(
        cache, "get_single_flight", "hot", n_threads=20)
    assert results == ["value"] * 20
    assert hits == 1, hits


def test_stampede_early_refresh_hits_store_once():
    store = SlowStore({"hot": "value"}, latency=0.01)
    cache = LRUCache(store, capacity=10, default_ttl=0.30)
    assert cache.get("hot") == "value"
    time.sleep(0.15)  # ~0.15s left of a 0.30s TTL: inside refresh window (0.20s)
    # refresh_before must be smaller than the TTL, or a freshly
    # refreshed entry still looks "near expiry" and refreshes again.
    hits, results = simulate_concurrent_gets(
        cache, "get_early_refresh", "hot", n_threads=20, refresh_before=0.20)
    assert results == ["value"] * 20
    assert hits == 1, hits


def test_stampede_stale_while_revalidate_hits_store_once():
    store, cache = _hot_cache(ttl=0.05, latency=0.01)
    time.sleep(0.07)  # expired, but well within the 30s stale window
    hits, results = simulate_concurrent_gets(
        cache, "get_stale_while_revalidate", "hot", n_threads=20)
    assert results == ["value"] * 20
    assert hits == 1, hits


def test_cache_docstring_states_the_stale_rule():
    import phase4.cache as cache_mod
    assert "decide what stale means before you cache" in cache_mod.__doc__


# -------------------------------------------------------------- 4.3 queue
def test_queue_publish_consume_ack():
    q = MessageQueue(max_size=10, visibility_timeout=30)
    msg = q.publish("hello")
    assert msg is not None
    got = q.consume(timeout=1)
    assert got.body == "hello"
    assert q.ack(got.id) is True
    assert q.consume(timeout=0.05) is None
    assert q.ack(got.id) is False  # already acked


def test_queue_competing_consumers_get_different_messages():
    q = MessageQueue(max_size=10)
    for i in range(6):
        q.publish(f"job-{i}")
    seen = []
    for _ in range(6):
        seen.append(q.consume(timeout=1).body)
    assert sorted(seen) == [f"job-{i}" for i in range(6)]
    assert q.consume(timeout=0.05) is None


def test_queue_unacked_message_is_redelivered_after_timeout():
    q = MessageQueue(max_size=10, visibility_timeout=0.05)
    q.publish("important")
    first = q.consume(timeout=1)
    assert first.body == "important"
    assert first.attempts == 1
    # No ack: consumer crashed. After the visibility timeout it returns.
    time.sleep(0.08)
    second = q.consume(timeout=1)
    assert second is not None
    assert second.id == first.id
    assert second.attempts == 2
    assert q.stats()["redelivered"] >= 1
    assert q.ack(second.id) is True


def test_queue_nack_requeues_immediately():
    q = MessageQueue(max_size=10, visibility_timeout=30)
    q.publish("retry-me")
    msg = q.consume(timeout=1)
    assert q.nack(msg.id) is True
    again = q.consume(timeout=1)
    assert again.id == msg.id
    assert again.attempts == 2


def test_queue_backpressure_refuses_when_full_and_unblocks_when_space_frees():
    q = MessageQueue(max_size=2, visibility_timeout=30)
    assert q.publish("a") is not None
    assert q.publish("b") is not None
    # Full: non-blocking publish refuses instead of growing memory.
    assert q.publish("c", timeout=0) is None
    with pytest.raises(QueueFull):
        q.publish_or_raise("c", timeout=0)
    # A blocked producer waits, then succeeds once a consumer acks.
    result = {}

    def slow_producer():
        result["msg"] = q.publish("c", timeout=2)

    t = threading.Thread(target=slow_producer)
    t.start()
    time.sleep(0.05)
    assert t.is_alive()  # still blocked: queue is full
    msg = q.consume(timeout=1)
    q.ack(msg.id)
    t.join(timeout=2)
    assert result["msg"] is not None
    assert result["msg"].body == "c"


# --------------------------------------------------- 4.4 load balancing
def _backends():
    return [Backend("b1"), Backend("b2"), Backend("b3")]


def test_round_robin_spreads_evenly():
    lb = LoadBalancer(_backends(), strategy="round_robin")
    names = [lb.pick().name for _ in range(6)]
    assert names == ["b1", "b2", "b3", "b1", "b2", "b3"]


def test_least_connections_picks_least_busy():
    b1, b2, b3 = _backends()
    b1.connections = 5
    b2.connections = 1
    b3.connections = 3
    lb = LoadBalancer([b1, b2, b3], strategy="least_connections")
    assert lb.pick().name == "b2"


def test_consistent_hash_same_key_same_backend():
    lb = LoadBalancer(_backends(), strategy="consistent_hash")
    assert lb.pick(key="user:9").name == lb.pick(key="user:9").name
    # Different keys spread across backends.
    assert len({lb.pick(key=f"user:{i}").name for i in range(30)}) > 1


def test_health_check_removes_dead_backend_and_it_gets_no_traffic():
    b1, b2, b3 = _backends()
    lb = LoadBalancer([b1, b2, b3], strategy="round_robin")
    b2.simulate_crash()  # backend died; balancer still believes it is alive
    removed = lb.health_check()  # ...until the health check finds out
    assert removed == ["b2"]
    names = [lb.pick().name for _ in range(6)]
    assert "b2" not in names
    assert set(names) == {"b1", "b3"}
    # Recovery: it passes a check again and returns to rotation.
    b2.simulate_recovery()
    assert lb.health_check() == []
    assert "b2" in [lb.pick().name for _ in range(6)]


def test_load_balancer_all_backends_down_raises():
    lb = LoadBalancer(_backends())
    for b in lb.backends:
        b.simulate_crash()
    lb.health_check()
    with pytest.raises(NoHealthyBackend):
        lb.pick()


def test_gateway_auth_and_rate_limit():
    services = {
        "profile": lambda req: {"name": "Nisith"},
        "orders": lambda req: {"count": 2},
    }
    gw = ApiGateway({"good-token"}, rate_limiter=RateLimiter(2, window=60),
                    services=services)
    out = gw.handle({"q": 1}, token="good-token", client_id="c1",
                    service_names=["profile", "orders"])
    assert out == {"profile": {"name": "Nisith"}, "orders": {"count": 2}}
    with pytest.raises(Unauthorized):
        gw.handle({}, token="bad-token", client_id="c1", service_names=["profile"])
    # Two requests allowed, third is rate-limited.
    gw.handle({}, token="good-token", client_id="c1", service_names=["profile"])
    with pytest.raises(RateLimited):
        gw.handle({}, token="good-token", client_id="c1", service_names=["profile"])


def test_gateway_fan_out_merges_and_isolates_a_failing_service():
    def boom(req):
        raise RuntimeError("orders is down")

    gw = ApiGateway({"t"}, services={
        "profile": lambda req: {"name": "Nisith"},
        "orders": boom,
    })
    out = gw.fan_out({}, ["profile", "orders", "missing"])
    assert out["profile"] == {"name": "Nisith"}
    assert "error" in out["orders"]
    assert "error" in out["missing"]


# ----------------------------------------------------- 4.5 transactions
def test_2pc_commits_when_all_prepare_yes():
    parts = [Participant("db1"), Participant("db2"), Participant("db3")]
    coord = TransactionCoordinator(parts)
    assert coord.execute() == "committed"
    assert all(p.state == "committed" for p in parts)


def test_2pc_aborts_when_one_votes_no():
    parts = [Participant("db1"), Participant("db2", fail_prepare=True)]
    coord = TransactionCoordinator(parts)
    assert coord.execute() == "aborted"
    assert all(p.state == "aborted" for p in parts)


def test_2pc_blocks_when_coordinator_dies_mid_commit():
    parts = [Participant("db1"), Participant("db2"), Participant("db3")]
    coord = TransactionCoordinator(parts)
    with pytest.raises(CoordinatorCrashed):
        coord.execute_with_crash(crash_after=1)
    # The committed participant cannot be un-committed; the rest
    # cannot decide commit or abort on their own: they are blocked.
    assert parts[0].state == "committed"
    assert coord.alive is False
    assert [p.state for p in parts[1:]] == ["uncertain", "uncertain"]
    assert all(p.is_blocked for p in parts[1:])
    assert not parts[0].is_blocked
    # There is no local way out: no participant method resolves
    # "uncertain" without the coordinator's decision. That is the block.


def test_saga_compensates_and_restores_consistency():
    store = {"stock": 10, "balance": 100, "shipment": None}
    result = order_saga(store, fail_at="shipment")
    assert result["status"] == "compensated"
    assert result["failed_step"] == "shipment"
    assert result["compensated"] == ["payment", "stock"]
    # Stock and balance are exactly as before: consistency restored.
    assert result["store"] == {"stock": 10, "balance": 100, "shipment": None}


def test_saga_completes_when_nothing_fails():
    store = {"stock": 10, "balance": 100, "shipment": None}
    result = order_saga(store)
    assert result["status"] == "completed"
    assert result["store"] == {"stock": 9, "balance": 80, "shipment": "booked"}


def test_saga_generic_reverse_order_compensation():
    log = []

    def ok(name):
        return lambda: log.append(f"do:{name}")

    def undo(name):
        return lambda: log.append(f"undo:{name}")

    saga = Saga([
        SagaStep("a", ok("a"), undo("a")),
        SagaStep("b", ok("b"), undo("b")),
        SagaStep("c", lambda: (_ for _ in ()).throw(RuntimeError("boom")), undo("c")),
    ])
    result = saga.run()
    assert result["status"] == "compensated"
    assert result["failed_step"] == "c"
    assert log == ["do:a", "do:b", "undo:b", "undo:a"]


def test_event_sourcing_fold_and_rebuild_equal_live_state():
    log = EventLog()
    log.append("account_opened", {"owner": "Nisith"})
    log.append("deposited", {"amount": 100})
    log.append("deposited", {"amount": 50})
    log.append("withdrew", {"amount": 30})
    state = fold_events(log.events())
    assert state == {"balance": 120, "owner": "Nisith", "events_applied": 4}
    # The log is append-only: events keep sequence numbers, in order.
    assert [e["seq"] for e in log.events()] == [1, 2, 3, 4]


def test_event_sourced_account_rebuild_equals_live():
    acct = EventSourcedAccount("Nisith")
    acct.deposit(200)
    acct.deposit(50)
    acct.withdraw(70)
    assert acct.balance == 180
    assert acct.owner == "Nisith"
    rebuilt = acct.rebuild()
    assert rebuilt["balance"] == acct.balance == 180
    assert rebuilt["owner"] == "Nisith"
    # More events after a rebuild still agree.
    acct.deposit(20)
    assert acct.rebuild()["balance"] == acct.balance == 200
    with pytest.raises(ValueError):
        acct.withdraw(9999)
