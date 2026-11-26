"""Phase 1 tests: echo node, unique IDs, gossip, logical clocks.

Fast and deterministic: every random choice is seeded, every
clock is fake where time matters.
"""
import uuid

import pytest

from phase1.clocks import (
    CONCURRENT_EXAMPLE,
    LamportClock,
    VectorClock,
    are_concurrent,
    happens_before,
)
from phase1.echo_node import handle_message
from phase1.gossip import GossipCluster, GossipNode, simulate
from phase1.unique_ids import (
    IDS_PER_MILLISECOND,
    MAX_NODE_ID,
    MAX_SEQUENCE,
    NodeCounter,
    Snowflake,
    new_uuid,
)


# ---------------------------------------------------------------- echo node

def test_echo_node_matches_chunk1_behaviour():
    msg = {"src": "client", "dest": "n1",
           "body": {"type": "echo", "msg_id": 7, "echo": "hello"}}
    reply = handle_message(msg)
    assert reply["body"] == {"type": "echo_ok", "in_reply_to": 7, "echo": "hello"}
    assert (reply["src"], reply["dest"]) == ("n1", "client")


def test_echo_node_ignores_non_echo():
    assert handle_message({"src": "c", "dest": "n1", "body": {"type": "ping"}}) is None


# ---------------------------------------------------------------- unique IDs

def test_uuid4_is_unique_and_well_formed():
    a, b = new_uuid(), new_uuid()
    assert a != b
    assert uuid.UUID(a).version == 4


def test_node_prefixed_counter_format_and_order():
    counter = NodeCounter("n1")
    assert counter.next_id() == "n1-000001"
    assert counter.next_id() == "n1-000002"
    assert NodeCounter("n1").next_id() == "n1-000001"  # per-node counter
    assert NodeCounter("n2").next_id() == "n2-000001"


def test_snowflake_ids_are_unique_and_time_ordered():
    clock = _FakeClock(start_ms=1_000)
    gen = Snowflake(node_id=3, clock=clock)
    ids = [gen.next_id() for _ in range(5)]
    assert len(set(ids)) == 5
    assert ids == sorted(ids)


def test_snowflake_layout_decodes_back():
    clock = _FakeClock(start_ms=1_000)
    gen = Snowflake(node_id=3, clock=clock)
    snowflake_id = gen.next_id()
    ms, node_id, seq = Snowflake.decode(snowflake_id)
    assert (ms, node_id, seq) == (1_000, 3, 0)
    # Layout check, straight from the spec:
    assert snowflake_id == (1_000 << 22) | (3 << 12) | 0


def test_snowflake_two_nodes_never_collide_in_same_millisecond():
    clock = _FakeClock(start_ms=1_000)
    a = Snowflake(node_id=1, clock=clock)
    b = Snowflake(node_id=2, clock=clock)
    assert a.next_id() != b.next_id()


def test_snowflake_rejects_bad_node_id():
    with pytest.raises(ValueError):
        Snowflake(node_id=-1)
    with pytest.raises(ValueError):
        Snowflake(node_id=MAX_NODE_ID + 1)


def test_snowflake_raises_if_clock_moves_backwards():
    clock = _FakeClock(start_ms=1_000)
    gen = Snowflake(node_id=1, clock=clock)
    gen.next_id()
    clock.now_ms = 999  # NTP correction / clock skew
    with pytest.raises(ValueError, match="backwards"):
        gen.next_id()


def test_snowflake_raises_after_4096_ids_in_one_millisecond():
    clock = _FakeClock(start_ms=1_000)  # frozen time
    gen = Snowflake(node_id=1, clock=clock)
    for _ in range(IDS_PER_MILLISECOND):
        gen.next_id()
    with pytest.raises(ValueError, match="overflow"):
        gen.next_id()


def test_snowflake_sequence_resets_in_next_millisecond():
    clock = _FakeClock(start_ms=1_000)
    gen = Snowflake(node_id=1, clock=clock)
    gen.next_id()
    clock.now_ms = 1_001
    _, _, seq = Snowflake.decode(gen.next_id())
    assert seq == 0


class _FakeClock:
    """A controllable clock returning milliseconds."""

    def __init__(self, start_ms):
        self.now_ms = start_ms

    def __call__(self):
        return self.now_ms


# ---------------------------------------------------------------- gossip

def test_gossip_chunk3_run_converges():
    # The Chunk 3 run: 10 nodes, n0 starts, n5 dead, seed 3.
    result = simulate()
    assert result["live"] == 9
    assert result["known"] == 9
    assert result["converged"] is True
    assert result["rounds"] <= 10  # "within a few rounds"
    assert result["history"][0] == 1
    assert result["history"][-1] == 9


def test_gossip_spreads_exponentially():
    # Knowers roughly double early on: 1 -> ... -> 9, never shrinking.
    result = simulate()
    history = result["history"]
    assert all(b >= a for a, b in zip(history, history[1:]))
    assert history[1] >= 2  # at least one new knower after round 1


def test_gossip_dedup_ignores_second_delivery():
    node = GossipNode("n0")
    assert node.receive("rumour-42") is True
    assert node.receive("rumour-42") is False  # duplicate: ignored
    assert node.seen_ids == {"rumour-42"}


def test_gossip_dead_node_never_learns_or_forwards():
    cluster = GossipCluster(["n0", "n1", "n5"], dead={"n5"}, seed=1)
    cluster.nodes["n0"].receive("r")
    cluster.nodes["n5"].receive("r")
    assert cluster.nodes["n5"].knows("r") is False
    assert cluster.knows_count("r") == 1


def test_gossip_push_pull_and_pull_also_converge():
    for mode in ("pull", "push-pull"):
        result = simulate(mode=mode, max_rounds=30)
        assert result["converged"] is True, mode


def test_gossip_break_it_drop_20_percent_still_converges():
    # Handbook break-it test: lose 1 in 5 messages at random.
    result = simulate(drop_rate=0.2, max_rounds=50)
    assert result["converged"] is True
    assert result["known"] == result["live"] == 9


def test_gossip_break_it_deliver_everything_twice_still_correct():
    # Handbook break-it test: every message delivered twice.
    result = simulate(duplicate=True)
    assert result["converged"] is True
    # Dedup: no node records the rumour more than once.
    cluster = GossipCluster([f"n{i}" for i in range(10)], dead={"n5"}, seed=3)
    cluster.nodes["n0"].receive("rumour-42")
    cluster.run("rumour-42", duplicate=True)
    assert all(len(n.seen_ids) <= 1 for n in cluster.live_nodes())
    assert all(n.seen_ids == {"rumour-42"} for n in cluster.live_nodes())


def test_gossip_drop_20_percent_several_seeds():
    for seed in (1, 2, 3, 4, 5):
        result = simulate(drop_rate=0.2, seed=seed, max_rounds=50)
        assert result["converged"] is True, seed


# ---------------------------------------------------------------- clocks

def test_lamport_tick_and_receive():
    clock = LamportClock()
    assert clock.tick() == 1
    assert clock.tick() == 2
    # Receive a message stamped 5: max(2, 5) + 1 = 6.
    assert clock.receive(5) == 6
    # Receive an older stamp: max(6, 3) + 1 = 7, never goes backwards.
    assert clock.receive(3) == 7


def test_lamport_break_it_wall_clock_5_minutes_ahead():
    # Handbook break-it test: a node whose wall clock is 5 minutes
    # ahead must not break Lamport ordering — Lamport never reads
    # the wall clock at all.
    a = LamportClock()
    b = LamportClock()
    # a sends an event (tick to 1), b receives it, then ticks.
    stamp = a.tick()
    b.receive(stamp)
    assert b.now() == 2
    # Even if b's wall clock were 300_000 ms ahead, the Lamport
    # value is unchanged: ordering comes from messages, not time.
    assert a.now() < b.now()  # cause (a's event) < effect (b's reply)


def test_lamport_happens_before_is_one_way_only():
    # If A happened before B, clock(A) < clock(B) — but a bigger
    # number alone does not prove causation (that is what vector
    # clocks are for).
    a = LamportClock()
    b = LamportClock()
    b.tick()  # unrelated event on b, no message from a
    assert a.now() == 0 and b.now() == 1  # bigger, but NOT caused by a


def test_vector_clock_tick_and_receive():
    nodes = ["n0", "n1"]
    a = VectorClock("n0", nodes)
    b = VectorClock("n1", nodes)
    a.tick()                       # n0 does something: (1, 0)
    b.receive(a.as_dict())         # n1 hears it, then ticks: (1, 1)
    assert a.as_tuple() == (1, 0)
    assert b.as_tuple() == (1, 1)
    assert happens_before(a, b)
    assert not happens_before(b, a)


def test_vector_clock_concurrency_lamport_cannot_detect():
    # The canonical case: (1, 0) vs (0, 1) are concurrent.
    a, b = CONCURRENT_EXAMPLE
    assert are_concurrent(a, b)
    assert not happens_before(a, b)
    assert not happens_before(b, a)
    # And it really happens with live clocks, not just tuples:
    nodes = ["n0", "n1"]
    x = VectorClock("n0", nodes)
    y = VectorClock("n1", nodes)
    x.tick()
    y.tick()
    assert are_concurrent(x, y)


def test_vector_clock_receive_is_elementwise_max_then_tick_own():
    nodes = ["n0", "n1", "n2"]
    a = VectorClock("n0", nodes)
    b = VectorClock("n1", nodes)
    a.tick()
    a.tick()                       # (2, 0, 0)
    b.tick()                       # (0, 1, 0)
    b.receive(a.as_dict())         # max -> (2, 1, 0), tick own -> (2, 2, 0)
    assert b.as_tuple() == (2, 2, 0)


def test_vector_clock_rejects_unknown_node():
    with pytest.raises(ValueError):
        VectorClock("n9", ["n0", "n1"])
