"""Build 5.1 — A Kafka-style streaming log.

The idea in one sentence: a log is an append-only list of records,
split into partitions, and a consumer is just a reader that remembers
how far it got.

    topic "orders"          partition 0: [r0, r1, r2, ...]
                            partition 1: [r0, r1, r2, ...]
                            partition 2: [r0, r1, r2, ...]

* A *producer* appends a record. The record's key decides its
  partition (same key -> same partition -> records for one key stay
  in order). The record's *offset* is its position inside that
  partition: 0, 1, 2, ...
* A *consumer group* tracks one committed offset per partition:
  "we have processed everything before this offset". Replay is
  nothing special — just read from an earlier offset.
* If a consumer crashes after processing a record but *before*
  committing its offset, the next consumer re-reads that record.
  That is a duplicate delivery. Kafka does not prevent it.

Why exactly-once is NOT claimed here
--------------------------------------
True exactly-once delivery would mean: every record is processed
exactly one time, even across crashes. That is impossible for a
log + consumer in general, because processing a record and
committing the offset are two separate steps and a crash can land
between them:

    process(record)  <-- crash here -->  commit(offset)

If the crash lands in the gap, the record is processed once and
then delivered again. There is no way to make those two steps
atomic from the consumer side alone. Real systems get close with
transactions (Kafka's transactional producer + read_committed,
or writing the result and the offset in one atomic store), but
plain consume-process-commit cannot promise it.

What this module *does* promise is **at-least-once delivery +
idempotent processing**: every record is delivered at least once,
and the consumer keeps a record of what it already processed
(by record id, or by producer id + sequence number), so a
redelivery is recognised and skipped. The *effect* is that each
record changes the world once, even though it may be *delivered*
twice. That is the honest guarantee, and it is the one real
systems actually rely on most of the time.

Everything here is in-memory and single-process: the point is the
offset / commit / replay mechanics, not disk or networking.
"""

import hashlib
from dataclasses import dataclass, field


def _stable_partition(key, num_partitions):
    """Pick a partition from a key, stably across runs.

    ``hash()`` is randomised per process in Python, so we hash with
    SHA-256 instead: the same key always lands on the same partition.
    A ``None`` key is spread round-robin by the caller passing a
    counter value as the key; here it lands on partition 0.
    """
    if key is None:
        return 0
    digest = hashlib.sha256(str(key).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % num_partitions


@dataclass(frozen=True)
class Record:
    """One record in a partition.

    ``offset`` is the record's position inside its partition.
    ``producer_id`` + ``sequence`` identify the record for
    deduplication: a producer numbers its records 0, 1, 2, ... and
    a redelivery carries the same pair, so the consumer can spot it.
    """

    topic: str
    partition: int
    offset: int
    key: str | None
    value: object
    producer_id: str = ""
    sequence: int = -1

    @property
    def record_id(self):
        """Globally unique id for this record within this log."""
        return (self.topic, self.partition, self.offset)


class StreamingLog:
    """A tiny Kafka-style log: topics, partitions, append, read."""

    def __init__(self):
        # topic -> list of partitions; each partition is a list[Record]
        self._topics = {}

    def create_topic(self, name, num_partitions=1):
        """Create a topic with ``num_partitions`` empty partitions."""
        if name in self._topics:
            raise ValueError(f"topic {name!r} already exists")
        if num_partitions < 1:
            raise ValueError("a topic needs at least 1 partition")
        self._topics[name] = [[] for _ in range(num_partitions)]
        return name

    def num_partitions(self, topic):
        """How many partitions ``topic`` has."""
        return len(self._topics[topic])

    def append(self, topic, key, value, producer_id="", sequence=-1):
        """Append a record; the key picks the partition.

        Returns the stored :class:`Record` (with its offset filled in).
        Records with the same key always land in the same partition,
        so they keep their order relative to each other.
        """
        partitions = self._topics[topic]
        partition_no = _stable_partition(key, len(partitions))
        return self.append_to_partition(
            topic, partition_no, key, value, producer_id, sequence
        )

    def append_to_partition(self, topic, partition, key, value,
                            producer_id="", sequence=-1):
        """Append to one chosen partition (used when the caller routes)."""
        part = self._topics[topic][partition]
        record = Record(
            topic=topic, partition=partition, offset=len(part),
            key=key, value=value, producer_id=producer_id,
            sequence=sequence,
        )
        part.append(record)
        return record

    def read(self, topic, partition, offset, max_records=10):
        """Read up to ``max_records`` from ``offset`` onwards.

        This is all replay is: call ``read`` with an earlier offset.
        Returns ``[]`` when ``offset`` is past the end of the partition.
        """
        return self._topics[topic][partition][offset:offset + max_records]

    def end_offset(self, topic, partition):
        """Offset of the next record to be appended (== partition size)."""
        return len(self._topics[topic][partition])

    def earliest_offset(self, topic, partition):
        """Oldest available offset. Here logs never expire, so always 0."""
        return 0


class GroupState:
    """Durable-ish state shared by the members of one consumer group.

    In Kafka this lives in the ``__consumer_offsets`` topic on the
    brokers. Here it is a plain object you hand to each consumer in
    turn — so a replacement consumer after a crash sees the same
    committed offsets. It also holds the set of record ids the
    group has already processed, which is what makes the consumer
    idempotent across restarts.
    """

    def __init__(self):
        # (topic, partition) -> next offset to read
        self.committed = {}
        # record_ids already processed (see IdempotentConsumer)
        self.processed_ids = set()
        # (producer_id, sequence) pairs already processed
        self.processed_producer_seqs = set()

    def commit(self, topic, partition, next_offset):
        """Record that everything before ``next_offset`` is done."""
        self.committed[(topic, partition)] = next_offset

    def committed_offset(self, topic, partition, default=0):
        """Next offset to read for a partition (0 = from the start)."""
        return self.committed.get((topic, partition), default)


class Consumer:
    """A consumer in a group: poll, process, commit.

    The poll-process-commit loop is the whole protocol:

    1. ``poll`` reads from the last *committed* offset.
    2. The caller processes the records.
    3. ``commit`` advances the offset — only *after* processing.

    If the consumer crashes between steps 2 and 3, the next
    consumer re-reads the uncommitted records. That is at-least-once
    delivery; pair it with :class:`IdempotentConsumer` to make the
    *effect* happen once.
    """

    def __init__(self, log, group_state, group_id="group-1"):
        self.log = log
        self.group_state = group_state
        self.group_id = group_id

    def poll(self, topic, partition, max_records=10):
        """Fetch the next batch from the committed offset."""
        offset = self.group_state.committed_offset(topic, partition)
        return self.log.read(topic, partition, offset, max_records)

    def commit(self, topic, partition, next_offset):
        """Commit ``next_offset`` (everything before it is processed)."""
        self.group_state.commit(topic, partition, next_offset)

    def seek(self, topic, partition, offset):
        """Rewind (or fast-forward) a partition: replay starts here.

        ``seek`` just overwrites the committed offset, so the next
        ``poll`` re-reads from ``offset``. Replay is a seek, nothing more.
        """
        self.group_state.commit(topic, partition, offset)


class IdempotentConsumer(Consumer):
    """A consumer whose handler runs at most once per record.

    Wrap the processing function so that a record already seen —
    by record id, or by (producer_id, sequence) when the producer
    numbers its records — is skipped instead of processed again.
    The ``processed`` set lives in the shared ``GroupState``, so it
    survives the consumer object itself being thrown away and
    rebuilt after a crash (in a real system it would live in a
    database or in the same store as the processing result, so the
    "mark as processed" write is atomic with the result write).
    """

    def process_once(self, record, handler):
        """Call ``handler(record)`` unless this record was already done.

        Returns ``True`` if the handler ran, ``False`` if skipped
        as a duplicate.
        """
        state = self.group_state
        if record.record_id in state.processed_ids:
            return False
        if record.producer_id and record.sequence >= 0:
            seq_key = (record.producer_id, record.sequence)
            if seq_key in state.processed_producer_seqs:
                return False
            state.processed_producer_seqs.add(seq_key)
        state.processed_ids.add(record.record_id)
        handler(record)
        return True

    def consume_batch(self, topic, partition, handler, max_records=10):
        """Poll one batch, run ``handler`` once per new record, commit.

        Commits only after the whole batch is processed. If the
        process dies mid-batch, the uncommitted records are
        re-polled — and ``process_once`` skips the ones already done.
        Returns the list of records that were actually processed.
        """
        batch = self.poll(topic, partition, max_records)
        processed = []
        for record in batch:
            if self.process_once(record, handler):
                processed.append(record)
        if batch:
            self.commit(topic, partition, batch[-1].offset + 1)
        return processed
