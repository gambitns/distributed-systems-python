"""Build 3.3 — Mini LSM tree (log-structured merge-tree).

The idea in one sentence: make writes cheap by never updating data
in place — buffer writes in a sorted memtable in memory, flush the
whole memtable to a new immutable sorted file (an SSTable) when it
fills up, and merge old SSTables together in the background
(compaction) to keep reads from having to check too many files.

    put(k, v)            memtable[k] = v          (fast: RAM only)
    memtable full  --->  flush: sorted SSTable file on disk
    get(k)               memtable, then SSTables newest-first
    delete(k)            memtable[k] = TOMBSTONE  (a marker, not a removal)
    compact()            merge SSTables, newest value wins,
                         tombstones and superseded values dropped

Why writes are fast: a write is a dict assignment plus, on flush,
one sequential write of a sorted file. Nothing is ever read,
rewritten or rebalanced in place — compare the B-tree, which must
walk down, split nodes and rewrite pages for every insert. The
price is paid on reads: a key may live in any of several SSTables,
so a read may have to check them all. That is why each SSTable
carries a Bloom filter (3.4): if the filter says "definitely not
here", the file is never opened, and the read is saved.

Deletes need tombstones because an SSTable is immutable: you cannot
go back and erase the old value from a file written last week. You
write a marker saying "deleted", and compaction — which sees *all*
versions — finally drops both the marker and the value it hides.
A tombstone only disappears once compaction has merged every
SSTable that could contain an older value for that key.

Real-world users: RocksDB, LevelDB, Cassandra, ScyllaDB. The
write-heavy workloads (log ingestion, metrics, time series) are
where LSMs win; the read-heavy ones pay for it in file checks.

Simplification, stated honestly: SSTables here are JSON-lines files
and are loaded whole into memory on first access. A production
SSTable is a binary format with an in-memory index of block
offsets, so a read loads one block, not the file. The merge logic,
tombstones and Bloom-filter gating are the real LSM shape.
"""

import json
import os
from pathlib import Path

from .bloom import BloomFilter

TOMBSTONE = None  # the value stored in the memtable for a deleted key
# A deleted key is stored as the JSON marker below, because JSON
# cannot distinguish "value is null" from "no value".
_TOMBSTONE_MARKER = {"__tombstone__": True}


class SSTable:
    """One immutable sorted file on disk, with its own Bloom filter.

    File format: one JSON object per line, ``{"k": ..., "v": ...}``,
    keys in sorted order; a deleted key is written with the
    tombstone marker as its value. The filter is rebuilt from the
    keys when the table is opened (a production engine persists it
    in the file; rebuilding is simpler and the filter's *effect* —
    skipping files — is what we are teaching).
    """

    def __init__(self, path, generation):
        self.path = Path(path)
        self.generation = generation  # higher = newer
        self._entries = None  # lazily loaded dict: key -> value/tombstone
        self.bloom = BloomFilter(n_expected=1024, false_positive_rate=0.01)
        self._index_keys()

    def _index_keys(self):
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    self.bloom.add(json.loads(line)["k"])

    @classmethod
    def write(cls, path, generation, items):
        """Write sorted ``(key, value)`` pairs to a new SSTable file."""
        with open(path, "w", encoding="utf-8") as f:
            for key, value in sorted(items):
                stored = _TOMBSTONE_MARKER if value is TOMBSTONE else value
                f.write(json.dumps({"k": key, "v": stored}) + "\n")
        return cls(path, generation)

    def _load(self):
        if self._entries is None:
            self._entries = {}
            with open(self.path, encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    row = json.loads(line)
                    value = row["v"]
                    self._entries[row["k"]] = (
                        TOMBSTONE if value == _TOMBSTONE_MARKER else value
                    )
        return self._entries

    def get(self, key):
        """Value for ``key`` if this file *may* contain it, else None.

        Returns ``(found, value)`` — ``found`` is False when the
        Bloom filter rules the file out (file never opened) *or* the
        key genuinely is not in the file; ``value`` is TOMBSTONE when
        the newest record for the key is a deletion. The caller
        distinguishes "not in this file" from "deleted" via ``found``.
        """
        if key not in self.bloom:
            return False, None  # file not opened: a read saved
        entries = self._load()
        if key in entries:
            return True, entries[key]
        return False, None  # Bloom false positive: file opened, key absent

    def items(self):
        return sorted(self._load().items())

    def remove_file(self):
        self.path.unlink(missing_ok=True)


class LSMTree:
    """A mini LSM tree: memtable + sorted SSTables + compaction.

    ``memtable_limit`` is the number of entries that triggers a
    flush. Small limits make the mechanics visible in tests (many
    SSTables, real compaction); production limits are megabytes.
    ``read_stats()`` reports how many SSTable reads the Bloom
    filters saved — the payoff of Build 3.4, measured, not quoted.
    """

    def __init__(self, directory, memtable_limit=100):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.memtable_limit = memtable_limit
        self.memtable = {}  # key -> value, or TOMBSTONE
        self.sstables = []  # newest first
        self.sstables_checked = 0  # files actually opened for a get
        self.sstables_skipped = 0  # files ruled out by their Bloom filter
        self._next_generation = 1
        self._recover()

    # -- writes -------------------------------------------------------
    def put(self, key, value):
        if value is None:
            raise ValueError("use delete() for removals; None is the tombstone")
        self.memtable[key] = value
        self._maybe_flush()

    def delete(self, key):
        self.memtable[key] = TOMBSTONE
        self._maybe_flush()

    def _maybe_flush(self):
        if len(self.memtable) >= self.memtable_limit:
            self.flush()

    def flush(self):
        """Write the memtable out as a new SSTable and clear it."""
        if not self.memtable:
            return None
        path = self.directory / f"sstable-{self._next_generation:06d}.sst"
        table = SSTable.write(path, self._next_generation, self.memtable.items())
        self._next_generation += 1
        self.sstables.insert(0, table)  # newest first
        self.memtable = {}
        return table

    # -- reads --------------------------------------------------------
    def get(self, key, default=None):
        """Newest value for ``key``: memtable, then SSTables newest-first."""
        if key in self.memtable:
            value = self.memtable[key]
            return default if value is TOMBSTONE else value
        for table in self.sstables:
            if key not in table.bloom:
                self.sstables_skipped += 1
                continue  # Bloom filter saved opening this file
            self.sstables_checked += 1
            found, value = table.get(key)
            if found:
                return default if value is TOMBSTONE else value
        return default

    def __contains__(self, key):
        return self.get(key) is not None

    def range_scan(self, start=None, end=None):
        """All live ``(key, value)`` pairs with ``start <= key < end``, sorted.

        Merges memtable and SSTables newest-first: the first version
        seen for a key wins, tombstones hide older values.
        """
        merged = {}
        for table in reversed(self.sstables):  # oldest first, so newer overwrite
            for key, value in table.items():
                merged[key] = value
        merged.update(self.memtable)
        return [
            (k, v)
            for k, v in sorted(merged.items())
            if v is not TOMBSTONE
            and (start is None or k >= start)
            and (end is None or k < end)
        ]

    # -- compaction ---------------------------------------------------
    def compact(self):
        """Merge all SSTables into one, dropping superseded values.

        A key survives only if its newest version is a live value;
        tombstones survive only if... they don't: after a full merge
        there is no older SSTable left for them to hide, so both the
        tombstone and the value it hid are dropped. Returns the
        number of live entries in the merged table (0 SSTables are
        left if nothing survives).
        """
        if not self.sstables:
            return 0
        merged = {}
        for table in reversed(self.sstables):  # oldest first
            merged.update(dict(table.items()))
        live = {k: v for k, v in merged.items() if v is not TOMBSTONE}
        for table in self.sstables:
            table.remove_file()
        self.sstables = []
        if live:
            path = self.directory / f"sstable-{self._next_generation:06d}.sst"
            table = SSTable.write(path, self._next_generation, live.items())
            self._next_generation += 1
            self.sstables.append(table)
        return len(live)

    def read_stats(self):
        """How Bloom filters changed reads: checked vs skipped files."""
        total = self.sstables_checked + self.sstables_skipped
        return {
            "sstables": len(self.sstables),
            "checked": self.sstables_checked,
            "skipped_by_bloom": self.sstables_skipped,
            "saved_fraction": (self.sstables_skipped / total if total else 0.0),
        }

    def close(self):
        self.flush()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # -- recovery -----------------------------------------------------
    def _recover(self):
        """Reopen SSTable files left on disk, newest generation first."""
        files = sorted(self.directory.glob("sstable-*.sst"))
        for path in files:
            try:
                generation = int(path.stem.split("-")[1])
            except (IndexError, ValueError):
                continue
            self.sstables.append(SSTable(path, generation))
            self._next_generation = max(self._next_generation, generation + 1)
        self.sstables.sort(key=lambda t: t.generation, reverse=True)
