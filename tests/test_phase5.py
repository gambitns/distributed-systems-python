"""Tests for Phase 5: streaming log, coordination, search, labs.

All on-disk state (the durable-workflow log) uses tmp_path.
Everything else is in-memory. No network, no wall-clock sleeps:
coordination uses a logical clock, so lease expiry is
deterministic.
"""

import pytest

from phase5.streaming_log import (
    Consumer,
    GroupState,
    IdempotentConsumer,
    StreamingLog,
)
from phase5.coordination import (
    CoordinationService,
    LeaseExpiredError,
    ShardDirectory,
)
from phase5.search import DistributedSearch, InvertedIndexShard
from phase5.labs import (
    DHTNetwork,
    DurableWorkflow,
    WorkflowCrashed,
    bft_can_commit,
    bft_honest_overlap,
    bft_nodes_needed,
    bft_quorum,
    map_reduce,
    simulate_bft_vote,
)


# ----------------------------------------------------------------------
# Build 5.1 — streaming log
# ----------------------------------------------------------------------

def test_same_key_same_partition_order_preserved():
    log = StreamingLog()
    log.create_topic("orders", num_partitions=3)
    records = [log.append("orders", key="order-7", value=f"v{i}")
               for i in range(5)]
    partitions = {r.partition for r in records}
    assert len(partitions) == 1
    assert [r.offset for r in records] == [0, 1, 2, 3, 4]


def test_different_keys_spread_across_partitions():
    log = StreamingLog()
    log.create_topic("events", num_partitions=3)
    partitions = {log.append("events", key=f"k{i}", value=i).partition
                  for i in range(30)}
    assert len(partitions) > 1


def test_offset_replay_reads_from_earlier_offset():
    log = StreamingLog()
    log.create_topic("t", num_partitions=1)
    for i in range(5):
        log.append("t", key=None, value=i)
    assert [r.value for r in log.read("t", 0, 0)] == [0, 1, 2, 3, 4]
    assert [r.value for r in log.read("t", 0, 2)] == [2, 3, 4]
    assert log.read("t", 0, 99) == []


def test_consumer_crash_resume_no_loss_no_double_processing():
    """Crash between processing and commit -> redelivery, but the
    idempotent consumer skips the duplicates: every record's
    effect happens exactly once."""
    log = StreamingLog()
    log.create_topic("orders", num_partitions=1)
    for i in range(6):
        log.append("orders", key="k", value=f"order-{i}",
                   producer_id="p1", sequence=i)

    state = GroupState()
    effects = []

    # Consumer 1: poll 3, process them, then "crash" before commit.
    c1 = IdempotentConsumer(log, state)
    batch = c1.poll("orders", 0, max_records=3)
    assert [r.value for r in batch] == ["order-0", "order-1", "order-2"]
    for record in batch:
        c1.process_once(record, lambda r: effects.append(r.value))
    # No commit: crash. A fresh consumer takes over with same state.
    c2 = IdempotentConsumer(log, state)
    processed = c2.consume_batch("orders", 0, lambda r: effects.append(r.value),
                                 max_records=10)
    # Re-polled from offset 0: first 3 are duplicates (skipped),
    # last 3 are new. All 6 effects exist exactly once.
    assert sorted(effects) == [f"order-{i}" for i in range(6)]
    assert len(effects) == 6
    assert [r.value for r in processed] == ["order-3", "order-4", "order-5"]
    assert state.committed_offset("orders", 0) == 6


def test_consumer_seek_replays_from_start():
    log = StreamingLog()
    log.create_topic("t", num_partitions=1)
    for i in range(3):
        log.append("t", key=None, value=i)
    state = GroupState()
    consumer = Consumer(log, state)
    assert [r.value for r in consumer.poll("t", 0)] == [0, 1, 2]
    consumer.commit("t", 0, 3)
    assert consumer.poll("t", 0) == []
    consumer.seek("t", 0, 0)
    assert [r.value for r in consumer.poll("t", 0)] == [0, 1, 2]


def test_duplicate_producer_sequence_deduped():
    """Same (producer_id, sequence) appended twice is processed once."""
    log = StreamingLog()
    log.create_topic("t", num_partitions=1)
    log.append("t", key="k", value="x", producer_id="p", sequence=0)
    log.append("t", key="k", value="x", producer_id="p", sequence=0)
    state = GroupState()
    consumer = IdempotentConsumer(log, state)
    seen = []
    consumer.consume_batch("t", 0, lambda r: seen.append(r.value),
                           max_records=10)
    assert seen == ["x"]


def test_create_duplicate_topic_raises():
    log = StreamingLog()
    log.create_topic("t")
    with pytest.raises(ValueError):
        log.create_topic("t")


# ----------------------------------------------------------------------
# Build 5.2 — coordination
# ----------------------------------------------------------------------

def test_watch_fires_on_create_set_delete():
    svc = CoordinationService()
    events = []
    svc.watch("/config/mode", lambda p, e, v: events.append((e, v)))
    svc.create("/config/mode", "a")
    svc.set("/config/mode", "b")
    svc.delete("/config/mode")
    assert events == [("created", "a"), ("changed", "b"), ("deleted", None)]


def test_ephemeral_node_disappears_on_lease_expiry():
    svc = CoordinationService()
    lease = svc.grant_lease(ttl_seconds=10)
    svc.create("/shards/0/leader", "node-A", ephemeral=True, lease_id=lease)
    assert svc.exists("/shards/0/leader")
    svc.advance(9)
    assert svc.exists("/shards/0/leader")  # still alive just before expiry
    svc.advance(1)  # lease lapses at t=10
    assert not svc.exists("/shards/0/leader")


def test_keep_alive_extends_lease():
    svc = CoordinationService()
    lease = svc.grant_lease(ttl_seconds=10)
    svc.create("/n", "v", ephemeral=True, lease_id=lease)
    svc.advance(9)
    svc.keep_alive(lease, ttl_seconds=10)
    svc.advance(9)
    assert svc.exists("/n")
    svc.advance(1)
    assert not svc.exists("/n")


def test_ephemeral_node_needs_live_lease():
    svc = CoordinationService()
    lease = svc.grant_lease(ttl_seconds=5)
    svc.advance(6)
    with pytest.raises(LeaseExpiredError):
        svc.create("/n", "v", ephemeral=True, lease_id=lease)
    with pytest.raises(LeaseExpiredError):
        svc.create("/n2", "v", ephemeral=True, lease_id=None)


def test_lock_exclusivity_and_release():
    svc = CoordinationService()
    assert svc.acquire_lock("/locks/db", "node-A") is True
    assert svc.acquire_lock("/locks/db", "node-B") is False
    assert svc.lock_holder("/locks/db") == "node-A"
    assert svc.release_lock("/locks/db", "node-B") is False  # not holder
    assert svc.release_lock("/locks/db", "node-A") is True
    assert svc.acquire_lock("/locks/db", "node-B") is True


def test_lock_freed_when_holder_lease_expires():
    svc = CoordinationService()
    lease = svc.grant_lease(ttl_seconds=5)
    assert svc.acquire_lock("/locks/db", "node-A", lease_id=lease) is True
    svc.advance(6)
    assert svc.lock_holder("/locks/db") is None
    assert svc.acquire_lock("/locks/db", "node-B") is True


def test_shard_directory_leader_registers_and_watch_fires():
    svc = CoordinationService()
    directory = ShardDirectory(svc, num_shards=2)
    events = []
    directory.watch_leader(0, lambda p, e, v: events.append((e, v)))

    lease_a = svc.grant_lease(ttl_seconds=10)
    assert directory.register_leader(0, "node-A", lease_a) is True
    assert directory.leader_of(0) == "node-A"
    # A second leader cannot take a live shard. (node-B's lease is
    # long-lived so it survives node-A's expiry below.)
    lease_b = svc.grant_lease(ttl_seconds=30)
    assert directory.register_leader(0, "node-B", lease_b) is False
    assert directory.leader_of(0) == "node-A"

    # node-A dies: its entry deletes itself, the watch fires,
    # and node-B can take over.
    svc.advance(11)
    assert directory.leader_of(0) is None
    assert ("deleted", None) in events
    assert directory.register_leader(0, "node-B", lease_b) is True
    assert directory.leader_of(0) == "node-B"


def test_shard_for_key_is_stable():
    svc = CoordinationService()
    directory = ShardDirectory(svc, num_shards=4)
    assert directory.shard_for_key("user-1") == directory.shard_for_key("user-1")
    assert 0 <= directory.shard_for_key("anything") < 4


# ----------------------------------------------------------------------
# Build 5.3 — distributed search
# ----------------------------------------------------------------------

def test_search_fans_out_merges_and_ranks():
    search = DistributedSearch(num_shards=3)
    search.add_document("doc1", "the cat sat on the mat")
    search.add_document("doc2", "the dog sat")
    search.add_document("doc3", "cats and dogs")
    result = search.search("cat sat")
    assert result.degraded is False
    assert result.missing_shards == []
    # doc1 has "cat" once + "sat" once = 2; doc2 has "sat" once = 1.
    assert result.results[0] == ("doc1", 2)
    assert ("doc2", 1) in result.results
    # "cats" does not match the term "cat": exact-term matching.
    assert all(doc != "doc3" for doc, _ in result.results)


def test_search_degrades_on_node_loss_with_flag():
    search = DistributedSearch(num_shards=3)
    search.add_document("doc1", "alpha beta")
    search.add_document("doc2", "alpha gamma")
    search.add_document("doc3", "alpha delta")
    search.add_document("doc4", "alpha epsilon")
    full = search.search("alpha")
    assert len(full.results) == 4 and not full.degraded

    # Kill the shard holding doc1 (find which one it is).
    victim = next(
        shard.node_id for shard in search.shards
        if "doc1" in shard.docs
    )
    doomed = {doc for shard in search.shards
              if shard.node_id == victim for doc in shard.docs}
    search.kill_node(victim)
    result = search.search("alpha")
    assert result.degraded is True
    assert result.missing_shards == [victim]
    # Fewer results: exactly the docs that were on the dead node
    # are gone, and the rest are all still there.
    assert len(result.results) == 4 - len(doomed)
    assert all(doc not in doomed for doc, _ in result.results)
    assert all(doc in ("doc1", "doc2", "doc3", "doc4")
               for doc, _ in result.results)
    # Revive: full results return, flag clears.
    search.revive_node(victim)
    again = search.search("alpha")
    assert again.degraded is False and len(again.results) == 4


def test_add_document_to_dead_shard_raises():
    search = DistributedSearch(num_shards=1)
    search.kill_node(0)
    with pytest.raises(RuntimeError):
        search.add_document("doc1", "hello world")


def test_inverted_index_term_lookup_and_removal():
    shard = InvertedIndexShard(0)
    shard.add_document("d1", "cat cat dog")
    shard.add_document("d2", "dog bird")
    assert shard.search_term("cat") == {"d1": 2}
    assert shard.search_term("dog") == {"d1": 1, "d2": 1}
    shard.remove_document("d1")
    assert shard.search_term("cat") == {}
    assert shard.search_term("dog") == {"d2": 1}


def test_empty_query_returns_no_results_not_degraded():
    search = DistributedSearch(num_shards=2)
    search.add_document("d1", "hello world")
    result = search.search("zzz-no-such-term")
    assert result.results == [] and result.degraded is False


# ----------------------------------------------------------------------
# Lab (a) — DHT
# ----------------------------------------------------------------------

def test_dht_put_and_lookup_without_central_directory():
    net = DHTNetwork([0, 3, 7, 11], m=4)
    owner = net.put("report.pdf", "contents")
    assert owner in (0, 3, 7, 11)
    # Look up from every node: same value, converges in few hops.
    for start in (0, 3, 7, 11):
        value, hops, path = net.lookup("report.pdf", start)
        assert value == "contents"
        assert path[0] == start and path[-1] == owner
        assert hops <= 3


def test_dht_lookup_missing_key_returns_none():
    net = DHTNetwork([0, 3, 7, 11], m=4)
    value, _, _ = net.lookup("never-stored", 0)
    assert value is None


def test_dht_finger_table_jumps_exponentially():
    net = DHTNetwork([0, 3, 7, 11], m=4)
    fingers = net.nodes[0].finger_table()
    starts = [start for start, _ in fingers]
    assert starts == [1, 2, 4, 8]  # 0 + 2**i


# ----------------------------------------------------------------------
# Lab (b) — MapReduce
# ----------------------------------------------------------------------

def test_mapreduce_word_count():
    docs = ["the cat sat", "the dog sat", "the cat ran"]
    assert map_reduce(docs) == {
        "the": 3, "cat": 2, "sat": 2, "dog": 1, "ran": 1,
    }


def test_mapreduce_survives_worker_death_mid_map():
    docs = ["a b c", "d e f", "g h i", "j k l", "m n o", "p q r"]
    result = map_reduce(docs, num_workers=3,
                        fail_worker=1, fail_after=1)
    expected = {w: 1 for doc in docs for w in doc.split()}
    assert result == expected


def test_mapreduce_worker_dying_immediately_still_completes():
    docs = ["x y", "z w"]
    result = map_reduce(docs, num_workers=3,
                        fail_worker=0, fail_after=None)
    assert result == {"x": 1, "y": 1, "z": 1, "w": 1}


# ----------------------------------------------------------------------
# Lab (c) — durable workflow
# ----------------------------------------------------------------------

def _steps(calls):
    return [
        ("charge", lambda: calls.append("charge") or "charged"),
        ("book", lambda: calls.append("book") or "booked"),
        ("email", lambda: calls.append("email") or "sent"),
    ]


def test_durable_workflow_resumes_after_crash(tmp_path):
    log_path = tmp_path / "workflow.log"
    calls = []
    wf = DurableWorkflow(_steps(calls), log_path)
    with pytest.raises(WorkflowCrashed):
        wf.run(crash_after=2)
    assert calls == ["charge", "book"]  # crashed after step 2

    # A new process, same log file: resumes at step 3 only.
    calls2 = []
    wf2 = DurableWorkflow(_steps(calls2), log_path)
    result = wf2.run()
    assert calls2 == ["email"]
    assert result == {"charge": "charged", "book": "booked",
                      "email": "sent"}
    # Re-running a finished workflow does nothing at all.
    calls3 = []
    wf3 = DurableWorkflow(_steps(calls3), log_path)
    assert wf3.run() == result
    assert calls3 == []


def test_durable_workflow_log_survives_on_disk(tmp_path):
    log_path = tmp_path / "w.log"
    calls = []
    with pytest.raises(WorkflowCrashed):
        DurableWorkflow(_steps(calls), log_path).run(crash_after=1)
    assert calls == ["charge"]
    assert log_path.exists()
    assert len(log_path.read_text().splitlines()) == 1


def test_durable_workflow_no_crash_runs_all_steps(tmp_path):
    calls = []
    result = DurableWorkflow(_steps(calls), tmp_path / "w.log").run()
    assert calls == ["charge", "book", "email"]
    assert result == {"charge": "charged", "book": "booked",
                      "email": "sent"}


# ----------------------------------------------------------------------
# Lab (d) — BFT vote model
# ----------------------------------------------------------------------

def test_bft_arithmetic():
    assert bft_nodes_needed(0) == 1
    assert bft_nodes_needed(1) == 4
    assert bft_nodes_needed(2) == 7
    assert bft_quorum(1) == 3
    assert bft_quorum(2) == 5
    # Two quorums overlap in f+1 nodes, at least one honest.
    assert bft_honest_overlap(1) == 2
    assert bft_honest_overlap(2) == 3


def test_bft_vote_needs_quorum():
    assert bft_can_commit(3, f=1) is True
    assert bft_can_commit(2, f=1) is False  # 2 votes could be 1 honest + 1 liar
    decision, count, _ = simulate_bft_vote(
        1, {"n1": "A", "n2": "A", "n3": "A", "n4": "B"})
    assert decision == "A" and count == 3
    decision, _, _ = simulate_bft_vote(
        1, {"n1": "A", "n2": "A", "n3": "B", "n4": "B"})
    assert decision is None  # split vote, no quorum


def test_bft_negative_f_rejected():
    with pytest.raises(ValueError):
        bft_nodes_needed(-1)
    with pytest.raises(ValueError):
        bft_quorum(-1)


# ----------------------------------------------------------------------
# Import hygiene: no side effects on import
# ----------------------------------------------------------------------

def test_modules_import_cleanly():
    import phase5.coordination
    import phase5.labs
    import phase5.search
    import phase5.streaming_log
    assert phase5.streaming_log.StreamingLog is not None
    assert phase5.coordination.CoordinationService is not None
    assert phase5.search.DistributedSearch is not None
    assert phase5.labs.DHTNetwork is not None
