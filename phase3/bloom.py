"""Build 3.4 — Bloom filter, from scratch.

The idea in one sentence: a tiny bit array that can say "definitely
not here" or "probably here" — never "definitely here", and never
a false "not here".

You add a key by hashing it with ``k`` different hash functions and
setting those ``k`` bits. To test a key, you check those ``k`` bits:
if any is 0, the key was never added (a *false negative* is
impossible — a bit is only ever set by adding that key, or by a
collision with another key, never cleared). If all are 1, the key
*may* have been added, or all ``k`` bits may have been set by other
keys colliding — that is a *false positive*.

The false-positive rate is tunable: more bits per key and the right
``k`` make collisions rarer. For ``n`` expected keys and a target
rate ``p``, the textbook sizes are::

    m = -n * ln(p) / (ln 2)^2   bits
    k = (m / n) * ln 2          hash functions

Real-world users: Cassandra and RocksDB put a Bloom filter in front
of every SSTable, so a read for a key that lives nowhere can skip
opening files at all (see ``lsm.py`` — that is exactly what it does).
"""

import hashlib
import math


def optimal_size(n_expected, false_positive_rate):
    """Number of bits for ``n_expected`` keys at target rate ``p``."""
    if n_expected <= 0:
        raise ValueError("n_expected must be positive")
    if not 0 < false_positive_rate < 1:
        raise ValueError("false_positive_rate must be between 0 and 1")
    m = -n_expected * math.log(false_positive_rate) / (math.log(2) ** 2)
    return max(1, int(math.ceil(m)))


def optimal_hashes(m_bits, n_expected):
    """Best number of hash functions for ``m_bits`` bits and ``n`` keys."""
    if n_expected <= 0:
        raise ValueError("n_expected must be positive")
    return max(1, int(round((m_bits / n_expected) * math.log(2))))


def _hashes(key: bytes, k: int, m: int):
    """``k`` positions in ``[0, m)`` via double hashing.

    One SHA-256 gives two 64-bit seeds; position ``i`` is
    ``(h1 + i * h2) % m``. Double hashing is a standard stand-in
    for ``k`` independent hash functions and is far cheaper than
    hashing ``k`` times. (``h2`` is forced odd so the sequence does
    not cycle through a small subset of positions.)
    """
    digest = hashlib.sha256(key).digest()
    h1 = int.from_bytes(digest[:8], "little")
    h2 = int.from_bytes(digest[8:16], "little") | 1
    return [(h1 + i * h2) % m for i in range(k)]


class BloomFilter:
    """A Bloom filter sized for ``n_expected`` keys at ``p`` false positives.

    ``add`` / ``contains`` accept ``str`` (UTF-8 encoded) or ``bytes``.
    ``contains`` is also spelled ``key in filter``.
    """

    def __init__(self, n_expected=1000, false_positive_rate=0.01,
                 m_bits=None, num_hashes=None):
        self.n_expected = n_expected
        self.false_positive_rate = false_positive_rate
        self.m = m_bits or optimal_size(n_expected, false_positive_rate)
        self.k = num_hashes or optimal_hashes(self.m, n_expected)
        self.bits = bytearray((self.m + 7) // 8)
        self.count = 0  # keys added (not bits set)

    @staticmethod
    def _key_bytes(key):
        if isinstance(key, bytes):
            return key
        if isinstance(key, str):
            return key.encode("utf-8")
        return str(key).encode("utf-8")

    def add(self, key):
        """Add ``key``; setting bits that are already set is harmless."""
        for pos in _hashes(self._key_bytes(key), self.k, self.m):
            self.bits[pos // 8] |= 1 << (pos % 8)
        self.count += 1

    def contains(self, key):
        """True if ``key`` *may* be present; False means definitely absent."""
        for pos in _hashes(self._key_bytes(key), self.k, self.m):
            if not self.bits[pos // 8] & (1 << (pos % 8)):
                return False
        return True

    def __contains__(self, key):
        return self.contains(key)

    def __len__(self):
        return self.count

    def bits_set(self):
        """How many bits are 1 — a rough measure of how full the filter is."""
        return sum(bin(b).count("1") for b in self.bits)

    def estimated_false_positive_rate(self):
        """Theoretical rate from the fill level: ``(bits_set / m) ** k``."""
        return (self.bits_set() / self.m) ** self.k if self.m else 1.0


def measure_false_positive_rate(filter_, absent_keys):
    """Measure the *actual* false-positive rate on keys never added.

    Returns ``(false_positives, total, rate)``. A measured rate is
    the honest number — the formula in the docstring is only a
    prediction, and it assumes the hash functions behave randomly.
    """
    false_positives = sum(1 for key in absent_keys if key in filter_)
    total = len(absent_keys)
    return false_positives, total, (false_positives / total if total else 0.0)
