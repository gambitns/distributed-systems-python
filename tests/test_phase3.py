"""Tests for Phase 3: WAL, B-tree, LSM, Bloom filter, Redis-style store.

All on-disk state lives under ``tmp_path``; nothing writes to the
repo. The 100k-key B-tree test is inserts only and stays fast
because a fan-out-64 tree is 3 levels deep.
"""

import gc
import json
import time

import pytest

from phase3.bloom import BloomFilter, measure_false_positive_rate
from phase3.btree import BTree
from phase3.lsm import LSMTree
from phase3.redis_store import RedisServer, RedisStore, Store, dispatch, send_command
from phase3.wal import WriteAheadLog, replay_wal


# ------------------------------------------------------------------- WAL


def test_wal_append_and_replay(tmp_path):
    path = tmp_path / "test.wal"
    with WriteAheadLog(path) as wal:
        wal.append(b"set a=1")
        wal.append(b"set b=2")
        wal.append(b"delete a")
    records, torn = replay_wal(path)
    assert torn is False
    assert records == [b"set a=1", b"set b=2", b"delete a"]


def test_wal_rejects_empty_and_non_bytes(tmp_path):
    with WriteAheadLog(tmp_path / "x.wal") as wal:
        with pytest.raises(ValueError):
            wal.append(b"")
        with pytest.raises(TypeError):
            wal.append("not bytes")


def test_wal_crash_mid_write_recovers_prefix(tmp_path):
    """Simulate a crash mid-write: truncate the tail of the last record."""
    path = tmp_path / "crash.wal"
    with WriteAheadLog(path) as wal:
        for i in range(5):
            wal.append(f"record-{i}".encode())
    good_size = path.stat().st_size
    # Chop the file in the middle of the last record (header + half payload).
    with open(path, "r+b") as f:
        f.truncate(good_size - 3)
    records, torn = replay_wal(path)
    assert torn is True
    assert records == [f"record-{i}".encode() for i in range(4)]
    # And the log is usable again after dropping the torn tail.
    wal = WriteAheadLog(path)
    records, torn = wal.replay()
    assert wal.truncate_torn_tail() is True
    wal.append(b"record-4-redone")
    wal.close()
    records, torn = replay_wal(path)
    assert torn is False
    assert records[-1] == b"record-4-redone"
    assert len(records) == 5


def test_wal_corrupt_crc_is_detected_not_trusted(tmp_path):
    """Flip a payload byte: the CRC must catch it, not return bad data."""
    path = tmp_path / "corrupt.wal"
    with WriteAheadLog(path) as wal:
        wal.append(b"good-record")
        wal.append(b"second-record")
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF  # corrupt the last payload byte
    path.write_bytes(bytes(data))
    records, torn = replay_wal(path)
    assert torn is True
    assert records == [b"good-record"]


def test_wal_torn_header_only(tmp_path):
    path = tmp_path / "header.wal"
    with WriteAheadLog(path) as wal:
        wal.append(b"one")
    with open(path, "ab") as f:
        f.write(b"\x00\x00")  # two stray bytes: a torn header
    records, torn = replay_wal(path)
    assert torn is True
    assert records == [b"one"]


# ----------------------------------------------------------------- B-tree


def test_btree_put_get_delete_and_range():
    tree = BTree()
    for key in ["m", "a", "z", "b", "q"]:
        tree.put(key, key.upper())
    assert tree.get("m") == "M"
    assert tree.get("missing") is None
    assert tree.get("missing", "dflt") == "dflt"
    assert "a" in tree and "nope" not in tree
    tree.put("a", "A2")  # overwrite: size must not grow
    assert tree.get("a") == "A2"
    assert len(tree) == 5
    assert tree.range_scan("b", "q") == [("b", "B"), ("m", "M")]
    assert [k for k, _ in tree.range_scan()] == ["a", "b", "m", "q", "z"]
    assert tree.delete("q") is True
    assert tree.get("q") is None
    assert tree.delete("q") is False  # deleting twice is a no-op
    assert len(tree) == 4


def test_btree_depth_grows_slowly():
    tree = BTree(min_degree=32)
    for i in range(1000):
        tree.put(i, str(i))
    depth_1k = tree.depth()
    print(f"\nB-tree depth at 1,000 keys: {depth_1k}")
    assert depth_1k == 2
    assert tree.get(0) == "0" and tree.get(999) == "999"
    assert len(tree.range_scan(100, 110)) == 10

    start = time.monotonic()
    for i in range(1000, 100_000):
        tree.put(i, str(i))
    elapsed = time.monotonic() - start
    depth_100k = tree.depth()
    print(f"B-tree depth at 100,000 keys: {depth_100k} "
          f"(99k inserts in {elapsed:.2f}s)")
    # 4, not the 3 the max-capacity maths suggests: after a split each
    # node is only about half full, so the tree is one level deeper
    # than the "every node full" bound. The point stands — depth
    # grew from 2 to 4 while keys grew 100x: logarithmic, not linear.
    assert depth_100k == 4
    assert elapsed < 20  # inserts only; this is not a benchmark, just a guard
    assert len(tree) == 100_000
    assert tree.get(99_999) == "99999"
    assert tree.range_scan(99_990, 100_000)[0][0] == 99_990


def test_btree_save_and_load(tmp_path):
    tree = BTree()
    for i in range(200):
        tree.put(i, i * 2)
    path = tmp_path / "tree.pkl"
    tree.save(path)
    loaded = BTree.load(path)
    assert len(loaded) == 200
    assert loaded.get(42) == 84
    assert loaded.depth() == tree.depth()
    assert loaded.range_scan(0, 3) == [(0, 0), (1, 2), (2, 4)]


def test_btree_small_fanout_still_correct():
    # min_degree=2 is the narrowest tree: exercises splits heavily.
    tree = BTree(min_degree=2)
    for i in range(200):
        tree.put(i, str(i))
    assert len(tree) == 200
    assert tree.depth() >= 3
    assert [k for k, _ in tree.range_scan()] == list(range(200))


# ------------------------------------------------------------ Bloom filter


def test_bloom_no_false_negatives():
    bf = BloomFilter(n_expected=1000, false_positive_rate=0.01)
    keys = [f"key-{i}" for i in range(1000)]
    for key in keys:
        bf.add(key)
    for key in keys:
        assert key in bf, f"false negative for {key!r}"


def test_bloom_measured_false_positive_rate():
    """Measure the rate on 1000 absent keys; assert below a stated bound."""
    bf = BloomFilter(n_expected=1000, false_positive_rate=0.01)
    for i in range(1000):
        bf.add(f"present-{i}")
    absent = [f"absent-{i}" for i in range(1000)]
    false_positives, total, rate = measure_false_positive_rate(bf, absent)
    print(f"\nBloom: {false_positives}/{total} false positives "
          f"(rate {rate:.3f}, designed 0.01, bound 0.05)")
    assert rate < 0.05  # bound, with headroom over the 0.01 design target
    assert rate >= 0.0
    # And no false negatives among the inserted keys, again.
    assert all(f"present-{i}" in bf for i in range(1000))


def test_bloom_empty_filter_says_no():
    bf = BloomFilter(n_expected=100, false_positive_rate=0.01)
    assert "anything" not in bf
    assert bf.estimated_false_positive_rate() == 0.0


# ------------------------------------------------------------------- LSM


def test_lsm_memtable_only(tmp_path):
    lsm = LSMTree(tmp_path / "lsm", memtable_limit=100)
    lsm.put("a", "1")
    lsm.put("b", "2")
    assert lsm.get("a") == "1"
    assert lsm.get("missing") is None
    assert lsm.get("missing", "x") == "x"
    assert lsm.range_scan() == [("a", "1"), ("b", "2")]


def test_lsm_flush_and_reads_across_sstables(tmp_path):
    lsm = LSMTree(tmp_path / "lsm", memtable_limit=3)
    for i in range(9):  # 3 flushes -> 3 SSTables
        lsm.put(f"k{i}", f"v{i}")
    assert len(lsm.sstables) == 3
    for i in range(9):
        assert lsm.get(f"k{i}") == f"v{i}"
    # Newest write wins across SSTables.
    lsm.put("k0", "v0-new")
    assert lsm.get("k0") == "v0-new"
    assert lsm.range_scan("k2", "k5") == [
        ("k2", "v2"), ("k3", "v3"), ("k4", "v4")]


def test_lsm_delete_is_a_tombstone_until_compaction(tmp_path):
    lsm = LSMTree(tmp_path / "lsm", memtable_limit=3)
    for i in range(3):
        lsm.put(f"k{i}", f"v{i}")
    lsm.delete("k1")  # lands in the memtable as a tombstone
    assert lsm.get("k1") is None
    lsm.flush()  # tombstone is now in its own SSTable
    assert lsm.get("k1") is None
    assert lsm.get("k0") == "v0"
    assert [k for k, _ in lsm.range_scan()] == ["k0", "k2"]
    live = lsm.compact()
    assert live == 2
    assert len(lsm.sstables) == 1
    assert lsm.get("k1") is None
    assert lsm.range_scan() == [("k0", "v0"), ("k2", "v2")]


def test_lsm_compaction_drops_superseded_values(tmp_path):
    lsm = LSMTree(tmp_path / "lsm", memtable_limit=2)
    lsm.put("a", "1")
    lsm.put("b", "1")
    lsm.put("a", "2")  # supersedes "a" -> "1" in the older SSTable
    lsm.put("c", "1")
    lsm.flush()
    assert len(lsm.sstables) == 2  # the explicit flush found an empty memtable
    assert lsm.compact() == 3  # a, b, c — one value each
    assert len(lsm.sstables) == 1
    assert lsm.get("a") == "2"
    assert lsm.range_scan() == [("a", "2"), ("b", "1"), ("c", "1")]


def test_lsm_bloom_filter_saves_reads(tmp_path):
    lsm = LSMTree(tmp_path / "lsm", memtable_limit=2)
    for i in range(10):
        lsm.put(f"real-{i}", "v")
    lsm.flush()
    assert len(lsm.sstables) >= 5
    # Keys that exist nowhere: Bloom filters should rule out every file.
    for i in range(20):
        assert lsm.get(f"never-existed-{i}") is None
    stats = lsm.read_stats()
    print(f"\nLSM Bloom stats after 20 absent-key reads: {stats}")
    assert stats["skipped_by_bloom"] > 0
    assert stats["saved_fraction"] > 0.9  # ~all file opens avoided
    # Keys that do exist still have to open (at least) their file.
    assert lsm.get("real-0") == "v"
    assert lsm.read_stats()["checked"] >= 1


def test_lsm_recovery_reopens_sstables(tmp_path):
    directory = tmp_path / "lsm"
    lsm = LSMTree(directory, memtable_limit=2)
    for i in range(4):
        lsm.put(f"k{i}", f"v{i}")
    lsm.flush()
    # Reopen: SSTables on disk are picked up, memtable starts empty.
    lsm2 = LSMTree(directory, memtable_limit=2)
    assert len(lsm2.sstables) == 2
    assert [k for k, _ in lsm2.range_scan()] == ["k0", "k1", "k2", "k3"]


# ------------------------------------------------------------ Redis store


def test_redis_store_types_and_expiry():
    store = Store()
    store.set("name", "nisith")
    assert store.get("name") == "nisith"
    assert store.get("nope") is None
    store.lpush("q", "a")
    store.rpush("q", "b", "c")
    assert store.lrange("q", 0, -1) == ["a", "b", "c"]
    assert store.llen("q") == 3
    assert store.lpop("q") == "a"
    assert store.rpop("q") == "c"
    assert store.hset("user:1", "name", "nisith") == 1
    assert store.hset("user:1", "name", "other") == 0  # overwrite
    assert store.hget("user:1", "name") == "other"
    assert store.hgetall("user:1") == {"name": "other"}
    assert store.hdel("user:1", "name") == 1
    assert store.exists("name") is True
    assert store.delete("name") == 1
    assert store.exists("name") is False
    assert store.delete("name") == 0
    # Expiry: a 0-second TTL is already dead; a live key reports a TTL.
    store.set("temp", "x")
    assert store.expire("temp", 0) is True
    assert store.get("temp") is None
    assert store.ttl("temp") == -2
    store.set("slow", "x")
    assert store.expire("slow", 100) is True
    assert 0 < store.ttl("slow") <= 100
    assert store.ttl("nope") == -2
    assert store.ttl("q") == -1  # no expiry set
    # A key holds one type at a time: SET clears the list underneath.
    store.set("q", "now-a-string")
    assert store.llen("q") == 0
    assert store.get("q") == "now-a-string"


def test_redis_dispatch_protocol():
    store = Store()
    assert dispatch(store, "PING") == "+PONG"
    assert dispatch(store, "SET k v") == "+OK"
    assert dispatch(store, "GET k") == "$v"
    assert dispatch(store, "GET missing") == "$-1"
    assert dispatch(store, "LPUSH lst a b") == ":2"
    # LPUSH inserts each value at the head, so "b" ends up before "a".
    assert dispatch(store, "LRANGE lst 0 -1") == "*2\r\n$b\r\n$a"
    assert dispatch(store, "HSET h f v") == ":1"
    assert dispatch(store, "HGET h f") == "$v"
    assert dispatch(store, "EXPIRE k 60") == ":1"
    assert dispatch(store, "TTL k").startswith(":")
    assert dispatch(store, "BOGUS") == "-ERR unknown command or wrong number of arguments"
    assert dispatch(store, "GET") == "-ERR unknown command or wrong number of arguments"


def test_redis_tcp_server_roundtrip():
    server = RedisServer(Store())
    port = server.start()
    try:
        assert send_command("127.0.0.1", port, "PING") == "+PONG"
        assert send_command("127.0.0.1", port, "SET hello world") == "+OK"
        assert send_command("127.0.0.1", port, "GET hello") == "$world"
        assert send_command("127.0.0.1", port, "LPUSH q x") == ":1"
        assert send_command("127.0.0.1", port, "GET missing") == "$-1"
    finally:
        server.stop()


def test_redis_snapshot_vs_aof_lost_writes(tmp_path):
    """Crash under load: count lost writes in each persistence mode.

    Snapshot mode: snapshot after 20 writes, then 30 more writes,
    then crash -> the 30 post-snapshot writes are lost.
    Append-only mode: 50 writes, then crash -> nothing is lost,
    because every write was fsynced to the WAL before it applied.
    """
    n_writes = 50

    # --- snapshot mode ---
    snap_path = tmp_path / "snap.json"
    snap = RedisStore(mode="snapshot", path=snap_path)
    for i in range(20):
        snap.set(f"k{i}", f"v{i}")
    snap.snapshot()
    for i in range(20, n_writes):
        snap.set(f"k{i}", f"v{i}")
    # Crash: drop the object WITHOUT closing it or snapshotting again.
    # (Deliberately `del` in the caller's scope: passing the store to a
    # helper would keep a reference alive and defeat the simulation.)
    del snap
    gc.collect()
    recovered_snap = RedisStore(mode="snapshot", path=snap_path)
    snap_keys = recovered_snap.keys()
    lost_snapshot = n_writes - len(snap_keys)
    print(f"\nSnapshot mode: wrote {n_writes}, recovered {len(snap_keys)}, "
          f"lost {lost_snapshot}")
    assert snap_keys == sorted(f"k{i}" for i in range(20))  # lexicographic order
    assert lost_snapshot == 30

    # --- append-only (WAL) mode ---
    aof_path = tmp_path / "store.aof"
    aof = RedisStore(mode="aof", path=aof_path)
    for i in range(n_writes):
        aof.set(f"k{i}", f"v{i}")
        aof.lpush("list", f"item-{i}")
        aof.hset("hash", f"f{i}", f"v{i}")
    del aof  # crash: no close, no snapshot — the WAL is all there is
    gc.collect()
    recovered_aof = RedisStore(mode="aof", path=aof_path)
    aof_keys = recovered_aof.keys()
    lost_aof = n_writes - len([k for k in aof_keys if k.startswith("k")])
    print(f"AOF mode: wrote {n_writes}, recovered "
          f"{len([k for k in aof_keys if k.startswith('k')])} string keys, "
          f"lost {lost_aof}")
    assert lost_aof == 0
    assert recovered_aof.get("k49") == "v49"
    assert recovered_aof.llen("list") == 50
    assert recovered_aof.hget("hash", "f0") == "v0"
    recovered_aof.close()
    recovered_snap.close()


def test_redis_aof_replays_lists_hashes_and_deletes(tmp_path):
    path = tmp_path / "ops.aof"
    store = RedisStore(mode="aof", path=path)
    store.set("s", "1")
    store.lpush("l", "a", "b")
    store.hset("h", "f", "v")
    store.delete("s")
    store.set("s", "2")
    store.close()
    recovered = RedisStore(mode="aof", path=path)
    assert recovered.get("s") == "2"
    assert recovered.lrange("l", 0, -1) == ["b", "a"]  # lpush order
    assert recovered.hget("h", "f") == "v"
    recovered.close()


def test_redis_snapshot_roundtrip(tmp_path):
    path = tmp_path / "full.json"
    store = RedisStore(mode="snapshot", path=path)
    store.set("a", "1")
    store.rpush("lst", "x", "y")
    store.hset("h", "f", "v")
    store.snapshot()
    store.close()
    recovered = RedisStore(mode="snapshot", path=path)
    assert recovered.get("a") == "1"
    assert recovered.lrange("lst", 0, -1) == ["x", "y"]
    assert recovered.hget("h", "f") == "v"
    recovered.close()
