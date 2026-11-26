"""Build 3.1 — Write-ahead log (WAL).

The idea in one sentence: before you change anything in memory or
on disk, write down *what you are about to do* in a log, and make
sure that log entry is really on disk (fsync) before you apply it.

Why: if the machine crashes halfway through a change, the in-memory
state is gone and the on-disk data may be half-written. On restart
you replay the log, in order, and rebuild exactly the state that
was durable at the moment of the crash — no more, no less.

Record format (all integers big-endian):

    +----------------+----------------+------------------+
    | length (4 B)   | CRC32 (4 B)    | payload (N bytes)  |
    +----------------+----------------+------------------+

``length`` is the payload length, ``CRC32`` is the checksum of the
payload only. A crash mid-write can leave a half-written record at
the tail: a short header, a short payload, or a payload whose CRC
does not match. Replay therefore does NOT silently trust the file —
it stops at the first bad record and reports it (``torn``), so the
caller recovers a correct *prefix* of the log and can truncate the
garbage tail before appending again.

Real-world users: PostgreSQL and SQLite both keep a WAL; it is the
same idea that lets a database survive a power cut.
"""

import os
import struct
import zlib

_HEADER = struct.Struct(">II")  # length, crc32
_MAX_PAYLOAD = 64 * 1024 * 1024  # sanity bound: refuse absurd lengths


class WriteAheadLog:
    """Append-only log of opaque byte records, with CRC-checked replay.

    Usage::

        wal = WriteAheadLog(path)
        wal.append(b'{"op": "set", "key": "a", "value": "1"}')  # fsyncs
        # ... apply the change to your in-memory state *after* append
        records, torn = wal.replay()   # after a restart

    ``append`` fsyncs before returning, so once it returns the record
    is durable (as durable as the OS + disk allow — fsync is the
    contract, the disk keeps its end of it). The caller must apply
    the change only *after* ``append`` returns; that ordering is the
    whole point of "write-ahead".
    """

    def __init__(self, path):
        self.path = str(path)
        self._f = open(self.path, "ab")  # create if missing, append only
        self.torn = False        # True if replay ever found a bad tail
        self.torn_offset = None  # byte offset where replay stopped

    # -- writing ------------------------------------------------------
    def append(self, payload: bytes) -> int:
        """Append one record, fsync, and return its byte offset.

        Raises ValueError for an empty payload or one over the limit;
        raises TypeError for a non-bytes payload.
        """
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("WAL payload must be bytes")
        payload = bytes(payload)
        if not payload:
            raise ValueError("WAL payload must not be empty")
        if len(payload) > _MAX_PAYLOAD:
            raise ValueError("WAL payload too large")
        offset = self._f.tell()
        record = _HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF)
        record += payload
        self._f.write(record)
        self._f.flush()
        os.fsync(self._f.fileno())  # <-- durability happens here
        return offset

    def close(self):
        self._f.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # -- reading / recovery -------------------------------------------
    def replay(self):
        """Return ``(records, torn)``: all good records, in order.

        Stops at the first incomplete header, incomplete payload,
        implausible length, or CRC mismatch. That is a torn (or
        corrupt) trailing write — a crash mid-write — not a reason to
        raise: the correct recovery is the prefix before it.
        Sets ``self.torn`` / ``self.torn_offset`` accordingly.
        """
        records = []
        self.torn = False
        self.torn_offset = None
        with open(self.path, "rb") as f:
            data = f.read()
        offset = 0
        while offset < len(data):
            if len(data) - offset < _HEADER.size:
                self.torn, self.torn_offset = True, offset
                break
            length, crc = _HEADER.unpack_from(data, offset)
            if length == 0 or length > _MAX_PAYLOAD:
                self.torn, self.torn_offset = True, offset
                break
            end = offset + _HEADER.size + length
            if end > len(data):
                self.torn, self.torn_offset = True, offset
                break
            payload = data[offset + _HEADER.size:end]
            if zlib.crc32(payload) & 0xFFFFFFFF != crc:
                self.torn, self.torn_offset = True, offset
                break
            records.append(payload)
            offset = end
        return records, self.torn

    def truncate_torn_tail(self):
        """Drop the torn tail found by the last replay, if any.

        Call after ``replay()`` before appending again, so a new
        record does not get written after garbage bytes.
        Returns True if anything was truncated.
        """
        if not self.torn or self.torn_offset is None:
            return False
        with open(self.path, "r+b") as f:
            f.truncate(self.torn_offset)
        self.torn, self.torn_offset = False, None
        return True


def replay_wal(path):
    """Convenience: replay the log at ``path`` without keeping it open."""
    wal = WriteAheadLog(path)
    try:
        return wal.replay()
    finally:
        wal.close()
