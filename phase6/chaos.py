"""Phase 6 — Chaos / hardening exercise: break it on purpose.

A small in-process replicated store (3 nodes, majority writes,
idempotent messages) plus a scripted chaos scenario that throws
the classic failures at it — random kills, 200ms delays,
duplicated and reordered messages, a full partition, then a heal —
and prints a one-page resilience report.

Run it: ``python -m phase6.chaos`` (or call ``run_chaos()`` from
a test — it returns the same report as a dict).

The report matters more than the code. It has three sections:

* what stayed CORRECT, each with the test/log line that proves it;
* what DEGRADED, and whether that was the design or a surprise;
* what actually BROKE, with the fix — or the conscious decision
  to accept it, with the reason written down.

Guarantees of this little store (and their limits): an
acknowledged write is never lost and never applied twice
(dedup by message ID + majority replication); a write that gets
no majority is rejected, not half-applied. What it does NOT
guarantee: availability when a majority is down, fresh reads
from a partitioned minority, or durability if all three nodes
die at once — the state is in memory, and the fix for that last
one is the durable log from Phase 3, not more chaos.
"""
import random
import time

MAJORITY = 2  # of 3 nodes
DELAY_SECONDS = 0.2


class ReplicatedStore:
    """3 nodes, versioned values, dedup by message ID.

    ``put(key, value, version, msg_id)`` applies only if ``version``
    is newer than the stored version for that key, and only if a
    majority of nodes is reachable from the primary — otherwise it
    is rejected outright (never half-applied). A repeated ``msg_id``
    is ignored, however many times it arrives.
    """

    def __init__(self):
        # Each node: {"alive": bool, "data": {key: (value, version)},
        #             "seen": set(msg_id)}.
        self.nodes = [{"alive": True, "data": {}, "seen": set()}
                      for _ in range(3)]
        self.partition = None  # None, or (frozenset, frozenset)
        self.applied = 0  # unique puts actually applied

    # -- helpers ------------------------------------------------------
    def _reachable(self):
        """Nodes the primary (node 0) can talk to right now."""
        live = [i for i, n in enumerate(self.nodes) if n["alive"]]
        if self.partition is None:
            return live
        group = next(g for g in self.partition if 0 in g)
        return [i for i in live if i in group]

    def _sync_node(self, i):
        """A restarted / healed node copies the primary's state."""
        primary = self.nodes[0]
        self.nodes[i]["data"] = dict(primary["data"])
        self.nodes[i]["seen"] = set(primary["seen"])

    # -- operations ---------------------------------------------------
    def put(self, key, value, version, msg_id):
        if msg_id in self.nodes[0]["seen"]:
            return "duplicate-ignored"
        reachable = self._reachable()
        if 0 not in reachable or len(reachable) < MAJORITY:
            return "rejected-no-majority"
        for i in reachable:
            node = self.nodes[i]
            node["seen"].add(msg_id)
            current = node["data"].get(key)
            if current is None or version > current[1]:
                node["data"][key] = (value, version)
        self.applied += 1
        return "applied"

    def get(self, key, node=0):
        """Read from one node; a partitioned node may serve stale data."""
        entry = self.nodes[node]["data"].get(key)
        return entry[0] if entry is not None else None

    def kill(self, node):
        self.nodes[node]["alive"] = False

    def restart(self, node):
        self.nodes[node]["alive"] = True
        self._sync_node(node)

    def set_partition(self, groups):
        self.partition = tuple(frozenset(g) for g in groups)

    def heal(self):
        self.partition = None
        for i, node in enumerate(self.nodes):
            if node["alive"]:
                self._sync_node(i)


# ------------------------------------------------------------- the scenario
def run_chaos(seed=42):
    """Run the chaos scenario; return the one-page report as a dict.

    Deterministic for a given seed (the random kill picks a node).
    Sections: ``correct`` / ``degraded`` / ``broken`` — each a list
    of ``{"what": ..., "proof": ...}`` — plus ``events`` and a
    ``summary`` string.
    """
    rng = random.Random(seed)
    store = ReplicatedStore()
    events, correct, degraded, broken = [], [], [], []

    def note(section, what, proof):
        section.append({"what": what, "proof": proof})
        events.append(what)

    # 1. Baseline: acknowledged writes are durable across the nodes.
    assert store.put("a", 1, version=1, msg_id="m1") == "applied"
    assert store.get("a") == 1
    note(correct, "acknowledged write 'a'=1 readable after baseline",
         "put m1 -> applied; get('a') == 1")

    # 2. Random kill: lose a replica, writes continue, it catches up.
    victim = rng.choice([1, 2])
    store.kill(victim)
    assert store.put("b", 2, version=1, msg_id="m2") == "applied"
    store.restart(victim)
    assert store.get("b", node=victim) == 2
    note(correct, f"random kill of node {victim}: writes continued "
         "on majority and the restarted node caught up",
         f"put m2 -> applied with node {victim} dead; "
         f"get('b', node={victim}) == 2 after restart")

    # 3. 200ms delay: the write still lands, just slowly.
    started = time.monotonic()
    time.sleep(DELAY_SECONDS)
    assert store.put("c", 3, version=1, msg_id="m3") == "applied"
    elapsed = time.monotonic() - started
    note(degraded, "200ms injected delay: write 'c' succeeded but "
         f"took {elapsed:.2f}s", "put m3 -> applied after "
         f"{elapsed:.2f}s delay (design: slowness, not failure)")

    # 4. Duplicated message: the same msg_id twice applies once.
    before = store.applied
    assert store.put("d", 4, version=1, msg_id="m4") == "applied"
    assert store.put("d", 4, version=1, msg_id="m4") == "duplicate-ignored"
    assert store.applied == before + 1
    note(correct, "duplicated message m4 applied exactly once "
         "(dedup by message ID)",
         "second put m4 -> duplicate-ignored; applied count +1 only")

    # 5. Reordered messages: a stale version arriving late is ignored.
    assert store.put("e", 30, version=3, msg_id="m5") == "applied"
    assert store.put("e", 20, version=2, msg_id="m6") == "applied"
    assert store.get("e") == 30  # the late v2 did not overwrite v3
    note(correct, "reordered write: stale v2 for 'e' did not "
         "overwrite newer v3", "get('e') == 30 after v2 arrived late")

    # 6. Full partition: majority writes on, minority reads go stale.
    store.set_partition([{0, 1}, {2}])
    assert store.put("f", 6, version=1, msg_id="m7") == "applied"
    stale = store.get("f", node=2)
    assert stale is None
    note(broken, "during partition, a read served by minority node 2 "
         "returned stale data (None instead of 6)",
         "get('f', node=2) is None while get('f') == 6 — "
         "ACCEPTED consciously: reads are served locally for "
         "availability; fix would be majority-reads at latency cost")
    store.heal()
    assert store.get("f", node=2) == 6
    note(correct, "after heal, the minority node caught up: "
         "get('f', node=2) == 6",
         "heal() synced node 2; get('f', node=2) == 6")

    # 7. Majority down: availability — not correctness — is lost.
    store.kill(0)
    store.kill(1)
    assert store.put("g", 7, version=1, msg_id="m8") == \
        "rejected-no-majority"
    assert store.get("g") is None  # nothing half-applied
    note(broken, "with nodes 0 and 1 down, writes were rejected: "
         "the store was unavailable, not incorrect",
         "put m8 -> rejected-no-majority; get('g') is None — "
         "ACCEPTED: a 3-node majority cannot survive 2 failures; "
         "fix is 5 nodes (or accept the downtime window)")
    store.restart(0)
    store.restart(1)
    assert store.put("g", 7, version=1, msg_id="m8") == "applied"
    note(correct, "after restart, the rejected write retried cleanly "
         "and applied once", "put m8 -> applied after restart")

    # 8. Known limit, stated not hidden: all three nodes dying at
    #    once loses in-memory state — no durability here.
    note(broken, "if all 3 nodes die at once, in-memory state is "
         "lost (no disk log in this teaching store)",
         "by design: state lives only in node dicts — FIX is the "
         "durable log from Phase 3, not more chaos")

    summary = (f"chaos seed={seed}: {len(correct)} correct, "
               f"{len(degraded)} degraded, {len(broken)} broken "
               f"({store.applied} unique writes applied)")
    return {"seed": seed, "correct": correct, "degraded": degraded,
            "broken": broken, "events": events, "summary": summary}


def format_report(report):
    """The one-page resilience report, as printable text."""
    lines = ["=" * 60, "RESILIENCE REPORT — phase6 chaos exercise",
             report["summary"], "=" * 60]

    def section(title, items):
        lines.append("")
        lines.append(title)
        for item in items:
            lines.append(f"  - {item['what']}")
            lines.append(f"    proof: {item['proof']}")

    section("STAYED CORRECT:", report["correct"])
    section("DEGRADED (design or surprise noted in proof):",
            report["degraded"])
    section("BROKE (fix, or conscious decision to accept):",
            report["broken"])
    lines.append("")
    lines.append("What we guarantee: acknowledged writes are never "
                 "lost or applied twice.")
    lines.append("What we do NOT guarantee: availability without a "
                 "majority; fresh reads from a partitioned minority; "
                 "durability if all nodes die at once.")
    return "\n".join(lines)


def main():
    print(format_report(run_chaos()))


if __name__ == "__main__":
    main()
