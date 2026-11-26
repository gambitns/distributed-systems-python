"""Phase 2 tests -- leader election, CRDTs, Raft, and the KV stores.

Everything here is tick-driven: no wall-clock sleeps, no network,
no flaky timing. A "bounded time" bound is a number of simulated
ticks, and a whole election normally finishes in a few dozen.

Run: .venv/bin/python -m pytest tests/test_phase2.py -q
"""
import itertools
import random

import pytest

from phase2.crdts import GCounter, ORSet, merge_all
from phase2.kv import NotPrimary, PrimaryBackupKV, RaftKV, Unavailable
from phase2.leader_election import NaiveCluster, demo_split_brain
from phase2.raft import Cluster


# ----------------------------------------------------------------------
# Build 2.1 -- naive leader election (the broken version)
# ----------------------------------------------------------------------

def test_naive_elects_single_leader_when_healthy():
    cluster = NaiveCluster(["n1", "n2", "n3"], timeout=3)
    cluster.tick(5)
    assert cluster.leaders() == ["n1"]


def test_naive_split_brain_two_leaders():
    result = demo_split_brain()
    assert result["before"] == ["n1"]
    # The 3/2 partition leaves one leader on EACH side: split-brain.
    assert len(result["during_partition"]) == 2
    assert result["during_partition"] == ["n1", "n5"]
    # Healing merges them again (highest id wins) -- but any writes
    # the two sides accepted while split are already in conflict.
    assert result["after_heal"] == ["n5"]


def test_naive_leader_death_re_elects():
    cluster = NaiveCluster(["n1", "n2", "n3", "n4", "n5"], timeout=3)
    cluster.tick(5)
    assert cluster.leader() == "n1"
    cluster.kill("n1")
    cluster.tick(3)
    # The flaw, visible immediately: EVERY follower times out at once
    # and claims leadership. More than one leader, same cluster.
    assert len(cluster.leaders()) > 1
    cluster.tick(3)
    # With the network whole, the highest-id heartbeat wins it back.
    assert cluster.leaders() == ["n5"]


# ----------------------------------------------------------------------
# Build 2.2 -- CRDTs
# ----------------------------------------------------------------------

def test_gcounter_counts_and_merges():
    a = GCounter("a")
    b = GCounter("b")
    a.increment(3)
    b.increment(5)
    assert a.value == 3
    a.merge(b)
    assert a.value == 8
    assert a.counts == {"a": 3, "b": 5}
    # Merging the same state again changes nothing (idempotent).
    a.merge(b)
    assert a.value == 8


def test_gcounter_merge_any_order_agrees():
    replicas = []
    for name, amount in [("a", 2), ("b", 4), ("c", 1)]:
        counter = GCounter(name)
        counter.increment(amount)
        replicas.append(counter)
    results = set()
    for order in itertools.permutations(replicas):
        merged = merge_all([c.copy() for c in order])
        results.add(merged.value)
        assert merged.counts == {"a": 2, "b": 4, "c": 1}
    assert results == {7}  # every order lands on the same total


def test_orset_add_remove_basics():
    s = ORSet("a")
    s.add("x").add("y")
    assert s.elements() == {"x", "y"}
    s.remove("x")
    assert "x" not in s
    assert s.elements() == {"y"}
    # Removing something absent is a no-op, not an error.
    s.remove("zzz")
    assert s.elements() == {"y"}


def test_orset_concurrent_add_wins_over_remove():
    # Replica A sees "x" and removes it. Replica B, concurrently,
    # adds "x" again with a tag A never saw. Merge: "x" is back.
    # That is the correct OR-set outcome, not a bug.
    a = ORSet("a")
    b = ORSet("b")
    a.add("x")          # tag "a:1"
    b.merge(a)          # b now knows about "x" (tag "a:1")
    a.remove("x")       # a tombstones "a:1"
    b.add("x")          # b adds a FRESH tag "b:1" -- concurrent with the remove
    merged = a.merged(b)
    assert "x" in merged
    assert merged.elements() == {"x"}
    # And the merge is symmetric.
    assert b.merged(a).elements() == {"x"}


def test_orset_merge_any_order_agrees():
    a, b, c = ORSet("a"), ORSet("b"), ORSet("c")
    a.add("x").add("y")
    b.merge(a)
    b.remove("x")
    c.add("z")
    c.merge(a)
    replicas = [a, b, c]
    results = set()
    for order in itertools.permutations(replicas):
        merged = merge_all([s.copy() for s in order])
        results.add(frozenset(merged.elements()))
    # Every merge order agrees: x was removed, y and z survive.
    assert results == {frozenset({"y", "z"})}


# ----------------------------------------------------------------------
# Build 2.3 -- Raft
# ----------------------------------------------------------------------

def elect(cluster, max_ticks=200):
    """Tick until the cluster has exactly one leader; return its id."""
    assert cluster.run_until(lambda: cluster.leader() is not None,
                             max_ticks=max_ticks), "no leader elected"
    return cluster.leader()


def commit(cluster, command, max_ticks=200):
    """Submit a command and wait until it commits; return its index.

    Waits for a leader first: right after a kill or a restart there
    may not be one yet, and that is normal -- the client retries.
    """
    assert cluster.run_until(lambda: cluster.leader() is not None,
                             max_ticks=max_ticks), "no leader to accept the command"
    index = cluster.submit(command)
    assert index is not None, "no leader to accept the command"
    assert cluster.run_until(lambda: cluster.entry_committed(index),
                             max_ticks=max_ticks), f"{command} never committed"
    return index


def test_raft_elects_exactly_one_leader():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    leader = elect(cluster)
    cluster.tick(30)
    assert cluster.leaders() == [leader]


def test_raft_one_leader_per_term():
    cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=2)
    seen_terms = {}  # term -> set of leaders observed in that term
    for _ in range(120):
        cluster.tick()
        for leader in cluster.leaders():
            term = cluster.nodes[leader].current_term
            seen_terms.setdefault(term, set()).add(leader)
        if cluster.now == 60 and cluster.leader() is not None:
            cluster.kill(cluster.leader())  # force a new term mid-run
    for term, leaders in seen_terms.items():
        assert len(leaders) == 1, f"term {term} had leaders {leaders}"


def test_raft_log_replication_all_nodes_apply_same_state():
    cluster = Cluster(["n1", "n2", "n3"], seed=3)
    elect(cluster)
    commit(cluster, ("set", "a", 1))
    commit(cluster, ("set", "b", 2))
    commit(cluster, ("cas", "a", 1, 10))
    cluster.tick(10)
    for sm in cluster.state_machines().values():
        assert sm == {"a": 10, "b": 2}


def test_raft_leader_killed_new_leader_elected_bounded():
    cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=4)
    old_leader = elect(cluster)
    cluster.kill(old_leader)
    # A new leader must appear within 100 ticks, and be a different node.
    assert cluster.run_until(
        lambda: cluster.leader() is not None and cluster.leader() != old_leader,
        max_ticks=100), "no new leader within 100 ticks"
    cluster.tick(20)
    assert len(cluster.leaders()) == 1


def test_raft_five_nodes_random_kills_committed_entries_never_disappear():
    rng = random.Random(42)
    cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=7)
    elect(cluster)
    committed = {}
    for round_no in range(6):
        commit(cluster, ("set", f"k{round_no}", round_no))
        committed[f"k{round_no}"] = round_no
        victim = rng.choice(sorted(cluster.alive))
        cluster.kill(victim)
        cluster.tick(10)
        elect(cluster)  # a leader again, promptly, even if it was the victim
        cluster.restart(victim)
        # The restarted node must catch up to every committed entry.
        assert cluster.run_until(
            lambda: all(cluster.nodes[victim].sm.get(k) == v
                        for k, v in committed.items()),
            max_ticks=200), f"{victim} never caught up after restart"
    cluster.heal()
    cluster.tick(50)
    for node_id, sm in cluster.state_machines().items():
        assert sm == committed, f"{node_id} lost committed entries: {sm}"


def test_raft_restart_mid_election_rejoins_without_corrupting_log():
    cluster = Cluster(["n1", "n2", "n3"], seed=8)
    elect(cluster)
    commit(cluster, ("set", "before", 1))
    leader = cluster.leader()
    cluster.kill(leader)
    # Let an election actually start before bringing the old leader back.
    assert cluster.run_until(
        lambda: any(n.state == "candidate" for n in cluster.nodes.values()
                    if n.id in cluster.alive),
        max_ticks=100), "no election started after killing the leader"
    cluster.restart(leader)
    elect(cluster)
    commit(cluster, ("set", "after", 2))
    cluster.tick(20)
    for sm in cluster.state_machines().values():
        assert sm == {"before": 1, "after": 2}
    # All live logs agree, including the restarted node's.
    logs = cluster.logs()
    assert len({tuple(log) for log in logs.values()}) == 1


def test_raft_persistence_across_restart(tmp_path):
    cluster = Cluster(["n1", "n2", "n3"], seed=5, data_dir=tmp_path)
    elect(cluster)
    for i in range(3):
        commit(cluster, ("set", f"k{i}", i))
    node = cluster.nodes["n2"]
    term_before = node.current_term
    log_before = [(e.term, e.command) for e in node.log]
    cluster.kill("n2")
    cluster.restart("n2")  # fresh object, state reloaded from disk
    node = cluster.nodes["n2"]
    assert node.current_term == term_before
    assert [(e.term, e.command) for e in node.log] == log_before
    assert node.sm == {"k0": 0, "k1": 1, "k2": 2}
    # And it still works: the next entry replicates to it.
    commit(cluster, ("set", "k3", 3))
    cluster.tick(10)
    assert cluster.nodes["n2"].sm["k3"] == 3


def test_raft_snapshot_compacts_log_but_keeps_state(tmp_path):
    cluster = Cluster(["n1", "n2", "n3"], seed=6, data_dir=tmp_path)
    elect(cluster)
    for i in range(6):
        commit(cluster, ("set", f"s{i}", i))
    leader = cluster.nodes[cluster.leader()]
    assert leader.take_snapshot()
    assert leader.last_included_index == 6
    assert len(leader.log) == 1  # only the dummy boundary entry remains
    assert leader.sm == {f"s{i}": i for i in range(6)}
    # Restarting from disk keeps the snapshot: state survives, log stays compact.
    cluster.kill(leader.id)
    cluster.restart(leader.id)
    node = cluster.nodes[leader.id]
    assert node.last_included_index == 6
    assert node.sm == {f"s{i}": i for i in range(6)}
    # New writes still work after the snapshot.
    elect(cluster)
    commit(cluster, ("set", "s6", 6))
    cluster.tick(10)
    for sm in cluster.state_machines().values():
        assert sm["s6"] == 6


def test_raft_snapshot_repairs_a_node_behind_the_snapshot(tmp_path):
    cluster = Cluster(["n1", "n2", "n3"], seed=9, data_dir=tmp_path)
    elect(cluster)
    cluster.kill("n3")  # n3 misses everything that follows
    for i in range(6):
        commit(cluster, ("set", f"s{i}", i))
    leader = cluster.nodes[cluster.leader()]
    assert leader.take_snapshot()
    commit(cluster, ("set", "s6", 6))
    cluster.restart("n3")  # empty log, far behind a snapshotted leader
    # The leader must fall back to InstallSnapshot; n3 catches up fully.
    assert cluster.run_until(
        lambda: cluster.nodes["n3"].sm == {f"s{i}": i for i in range(7)},
        max_ticks=300), "n3 never caught up via snapshot"
    assert cluster.nodes["n3"].last_included_index == 6


def test_raft_add_node_catches_up_and_participates():
    cluster = Cluster(["n1", "n2", "n3"], seed=10)
    elect(cluster)
    commit(cluster, ("set", "a", 1))
    cluster.add_node("n4")
    # The new node catches up through normal replication...
    assert cluster.run_until(
        lambda: cluster.nodes["n4"].sm.get("a") == 1, max_ticks=200)
    # ...and then takes part: a write after it joins reaches it too.
    commit(cluster, ("set", "b", 2))
    cluster.tick(10)
    assert cluster.nodes["n4"].sm == {"a": 1, "b": 2}
    # Killing the old leader still leaves a working majority (n4 votes).
    cluster.kill(cluster.leader())
    elect(cluster)
    commit(cluster, ("set", "c", 3))
    cluster.tick(10)  # let the new leader's heartbeats carry the commit out
    assert cluster.nodes["n4"].sm["c"] == 3


def test_raft_minority_side_cannot_commit():
    cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=11)
    old_leader = elect(cluster)
    commit(cluster, ("set", "shared", 1))
    minority = {"n4", "n5"}
    cluster.partition([{"n1", "n2", "n3"}, minority])
    minority_commit = cluster.nodes["n4"].commit_index
    cluster.tick(30)
    # The majority side elects exactly one leader and keeps working.
    majority_leaders = [n for n in ("n1", "n2", "n3")
                        if cluster.nodes[n].state == "leader"]
    assert len(majority_leaders) == 1
    commit(cluster, ("set", "majority_only", 2))
    assert cluster.nodes["n1"].sm.get("majority_only") == 2
    # The minority side commits nothing new for the whole partition.
    cluster.tick(30)
    assert cluster.nodes["n4"].commit_index == minority_commit
    assert cluster.nodes["n5"].commit_index == minority_commit
    # If the old leader was stranded in the minority, an entry it
    # accepts into its log can never commit -- no majority will
    # ever store it.
    if old_leader in minority:
        stranded = cluster.nodes[old_leader].append_command(
            ("set", "stranded", 1))
        assert not cluster.run_until(
            lambda: cluster.entry_committed(stranded), max_ticks=50)
        cluster.heal()
        elect(cluster)
        commit(cluster, ("set", "after_heal", 3))
        cluster.tick(20)
        for sm in cluster.state_machines().values():
            assert "stranded" not in sm


# ----------------------------------------------------------------------
# Build 2.4 -- KV stores
# ----------------------------------------------------------------------

def test_raft_kv_set_get_cas():
    kv = RaftKV(["n1", "n2", "n3"], seed=12)
    assert kv.set("name", "pylog")
    assert kv.get("name") == "pylog"
    assert kv.get("missing") is None
    assert kv.cas("name", "pylog", "raft") is True
    assert kv.get("name") == "raft"
    assert kv.cas("name", "pylog", "nope") is False  # wrong expected value
    assert kv.get("name") == "raft"
    assert kv.delete("name")
    assert kv.get("name") is None


def test_raft_kv_survives_leader_kill():
    kv = RaftKV(["n1", "n2", "n3", "n4", "n5"], seed=13)
    assert kv.set("a", 1)
    kv.kill(kv.leader())
    assert kv.set("b", 2)  # re-election happens inside the wait
    assert kv.get("a") == 1
    assert kv.get("b") == 2


def test_raft_kv_minority_side_refuses_writes():
    kv = RaftKV(["n1", "n2", "n3", "n4", "n5"], seed=14)
    assert kv.set("good", 1)
    leader = kv.leader()
    # Partition so the CURRENT leader is stranded in the minority.
    minority = {leader, "n4" if leader != "n4" else "n5"}
    majority = [n for n in ["n1", "n2", "n3", "n4", "n5"] if n not in minority]
    kv.partition([majority, sorted(minority)])
    # A client that can only reach the stranded leader offers it a
    # write. The leader accepts it into its log -- and it can never
    # commit, so the store refuses instead of pretending it worked.
    with pytest.raises(Unavailable):
        kv.set_via(leader, "minority_write", 99)
    kv.heal()
    assert kv.set("after_heal", 2)
    assert kv.get("after_heal") == 2
    # The refused write never appears anywhere, on any node.
    kv.tick(30)
    for sm in kv.cluster.state_machines().values():
        assert "minority_write" not in sm


def test_primary_backup_normal_replication():
    pb = PrimaryBackupKV(["p1", "b2", "b3"])
    pb.write("x", 1)
    pb.tick(2)
    assert pb.read("x", "b2") == 1
    assert pb.read("x", "b3") == 1


def test_primary_backup_diverges_and_loses_writes_under_partition():
    pb = PrimaryBackupKV(["p1", "b2", "b3"])
    pb.write("x", 0)
    pb.tick(2)
    pb.partition([{"p1"}, {"b2", "b3"}])
    # Majority side fails over to b2; the old primary is never told.
    assert pb.failover() == "b2"
    # A stale client keeps writing to the old primary: accepted!
    pb.write("x", 1, via="p1")
    # The new primary takes a conflicting write for the same key.
    pb.write("x", 2)
    pb.tick(2)
    # Before healing, the two sides genuinely disagree: split-brain.
    assert pb.read("x", "p1") == 1
    assert pb.read("x", "b2") == 2
    assert pb.read("x", "b3") == 2
    pb.heal()
    # After healing, the failover winner's value survives and the
    # old primary's write is silently lost -- that is the data loss
    # Raft's refusal (previous test) exists to prevent.
    assert pb.read("x") == 2
    assert pb.read("x", "p1") == 2


def test_imports_have_no_side_effects():
    # Importing the modules must not start clusters, threads, or I/O.
    import phase2.crdts
    import phase2.kv
    import phase2.leader_election
    import phase2.raft
    assert phase2.raft.Cluster is not None
    assert phase2.kv.RaftKV is not None
    assert phase2.leader_election.NaiveCluster is not None
    assert phase2.crdts.GCounter is not None
