"""Build 3.5 — Redis-style in-memory store, with a WAL underneath.

The idea in one sentence: keep everything in memory for speed,
but make the data survive a crash by writing every change to a
write-ahead log (3.1) *before* applying it — and compare that
honestly against the cheaper alternative, periodic snapshots.

Two persistence modes, one store:

* ``mode="aof"`` (append-only file, like Redis AOF): every mutation
  is appended to the WAL and fsynced before it is applied. A crash
  loses nothing that was acknowledged — the price is one fsync
  per write.
* ``mode="snapshot"`` (like Redis RDB): writes touch memory only.
  ``snapshot()`` dumps the whole store to disk. A crash loses
  every write since the last snapshot — the price is paid in data,
  not in latency.

The trade-off, measured in the tests (not asserted from theory):
crash a store under load in each mode and count the lost writes.
AOF loses ~0, snapshot loses everything since the last snapshot.
That is the whole decision in one number: how much data can you
afford to lose, versus how much latency can you afford per write?

Data types: strings (SET/GET), lists (LPUSH/RPUSH/LPOP/RPOP/
LRANGE/LLEN), hashes (HSET/HGET/HGETALL/HDEL), and key expiry
(EXPIRE/TTL — lazy: a key is checked on access, and a background
sweep in ``purge_expired`` drops dead keys).

The TCP server speaks a tiny line protocol (one command per line,
``COMMAND arg arg...``), deliberately *not* RESP: the point here
is the store and its persistence, not protocol compatibility.
Replies are ``+OK``, ``:n`` (integer), ``$value`` / ``$-1`` (nil),
``*n`` followed by ``$`` lines (arrays), or ``-ERR message``.
``RedisServer`` runs in a thread on an ephemeral port in tests;
``Store`` is the same logic in-process, usable without any socket.
"""

import json
import socket
import socketserver
import threading
import time
from pathlib import Path

from .wal import WriteAheadLog

# ---------------------------------------------------------------- Store


class Store:
    """In-memory strings, lists, hashes and expiry. No I/O at all."""

    def __init__(self):
        self.strings = {}
        self.lists = {}
        self.hashes = {}
        self.expiry = {}  # key -> epoch seconds at which the key dies

    # -- expiry -------------------------------------------------------
    def _expired(self, key):
        deadline = self.expiry.get(key)
        return deadline is not None and time.time() >= deadline

    def _drop_if_expired(self, key):
        if self._expired(key):
            self.delete(key)
            return True
        return False

    def purge_expired(self):
        """Drop every expired key. Returns how many were dropped."""
        dead = [k for k in list(self.expiry) if self._expired(k)]
        for key in dead:
            self.delete(key)
        return len(dead)

    # -- generic ------------------------------------------------------
    def delete(self, *keys):
        """Remove keys from every type. Returns how many existed."""
        removed = 0
        for key in keys:
            if self._expired(key):
                pass  # expiry bookkeeping is cleared below either way
            existed = (
                key in self.strings or key in self.lists or key in self.hashes
            )
            self.strings.pop(key, None)
            self.lists.pop(key, None)
            self.hashes.pop(key, None)
            self.expiry.pop(key, None)
            removed += 1 if existed else 0
        return removed

    def exists(self, key):
        if self._drop_if_expired(key):
            return False
        return key in self.strings or key in self.lists or key in self.hashes

    def keys(self, pattern="*"):
        """All live key names (``pattern`` is a ``*``-only glob)."""
        self.purge_expired()
        all_keys = set(self.strings) | set(self.lists) | set(self.hashes)
        if pattern == "*":
            return sorted(all_keys)
        prefix, _, suffix = pattern.partition("*")
        return sorted(k for k in all_keys if k.startswith(prefix) and k.endswith(suffix))

    def expire(self, key, seconds):
        """Set a TTL in seconds. Returns False if the key does not exist."""
        if not self.exists(key):
            return False
        self.expiry[key] = time.time() + float(seconds)
        return True

    def ttl(self, key):
        """Seconds until expiry; -1 = no expiry, -2 = key does not exist."""
        if not self.exists(key):
            return -2
        if key not in self.expiry:
            return -1
        return max(0, int(self.expiry[key] - time.time()))

    # -- strings ------------------------------------------------------
    def set(self, key, value):
        self._drop_if_expired(key)
        self.strings[key] = value
        self.lists.pop(key, None)
        self.hashes.pop(key, None)
        self.expiry.pop(key, None)
        return True

    def get(self, key):
        if self._drop_if_expired(key):
            return None
        return self.strings.get(key)

    # -- lists --------------------------------------------------------
    def lpush(self, key, *values):
        self._drop_if_expired(key)
        lst = self.lists.setdefault(key, [])
        for value in values:
            lst.insert(0, value)
        return len(lst)

    def rpush(self, key, *values):
        self._drop_if_expired(key)
        lst = self.lists.setdefault(key, [])
        lst.extend(values)
        return len(lst)

    def lpop(self, key):
        if self._drop_if_expired(key):
            return None
        lst = self.lists.get(key)
        if not lst:
            return None
        return lst.pop(0)

    def rpop(self, key):
        if self._drop_if_expired(key):
            return None
        lst = self.lists.get(key)
        if not lst:
            return None
        return lst.pop()

    def lrange(self, key, start, stop):
        if self._drop_if_expired(key):
            return []
        lst = self.lists.get(key, [])
        stop = stop if stop >= 0 else len(lst) + stop
        return lst[start:stop + 1]

    def llen(self, key):
        if self._drop_if_expired(key):
            return 0
        return len(self.lists.get(key, []))

    # -- hashes -------------------------------------------------------
    def hset(self, key, field, value):
        self._drop_if_expired(key)
        h = self.hashes.setdefault(key, {})
        is_new = field not in h
        h[field] = value
        return 1 if is_new else 0

    def hget(self, key, field):
        if self._drop_if_expired(key):
            return None
        return self.hashes.get(key, {}).get(field)

    def hgetall(self, key):
        if self._drop_if_expired(key):
            return {}
        return dict(self.hashes.get(key, {}))

    def hdel(self, key, *fields):
        if self._drop_if_expired(key):
            return 0
        h = self.hashes.get(key, {})
        removed = sum(1 for f in fields if h.pop(f, None) is not None)
        return removed

    # -- (de)serialisation --------------------------------------------
    def to_dict(self):
        """Whole store as JSON-able data (for snapshots and tests)."""
        return {
            "strings": self.strings,
            "lists": self.lists,
            "hashes": self.hashes,
            "expiry": self.expiry,
        }

    @classmethod
    def from_dict(cls, data):
        store = cls()
        store.strings = dict(data.get("strings", {}))
        store.lists = {k: list(v) for k, v in data.get("lists", {}).items()}
        store.hashes = {k: dict(v) for k, v in data.get("hashes", {}).items()}
        store.expiry = {k: float(v) for k, v in data.get("expiry", {}).items()}
        return store

    # -- replaying one logged operation -------------------------------
    def apply_op(self, op):
        """Apply one WAL operation dict, e.g. ``{"op": "set", ...}``."""
        name = op["op"]
        if name == "set":
            self.set(op["key"], op["value"])
        elif name == "delete":
            self.delete(*op["keys"])
        elif name == "lpush":
            self.lpush(op["key"], *op["values"])
        elif name == "rpush":
            self.rpush(op["key"], *op["values"])
        elif name == "lpop":
            self.lpop(op["key"])
        elif name == "rpop":
            self.rpop(op["key"])
        elif name == "hset":
            self.hset(op["key"], op["field"], op["value"])
        elif name == "hdel":
            self.hdel(op["key"], *op["fields"])
        elif name == "expire":
            self.expire(op["key"], op["seconds"])
        else:
            raise ValueError(f"unknown op: {name!r}")


# ------------------------------------------------------- Persistent store

# Operations that mutate the store and are therefore logged in AOF mode.
# Each is (method name, op-dict builder from the call's arguments).
def _op_for(method, args, kwargs):
    if method == "set":
        return {"op": "set", "key": args[0], "value": args[1]}
    if method == "delete":
        return {"op": "delete", "keys": list(args)}
    if method in ("lpush", "rpush"):
        return {"op": method, "key": args[0], "values": list(args[1:])}
    if method in ("lpop", "rpop"):
        return {"op": method, "key": args[0]}
    if method == "hset":
        return {"op": "hset", "key": args[0], "field": args[1], "value": args[2]}
    if method == "hdel":
        return {"op": "hdel", "key": args[0], "fields": list(args[1:])}
    if method == "expire":
        return {"op": "expire", "key": args[0], "seconds": args[1]}
    return None


class RedisStore:
    """A ``Store`` with persistence. ``mode`` is ``"aof"`` or ``"snapshot"``.

    * ``"aof"``: ``path`` is the WAL file. Every mutation is appended
      (and fsynced) *before* it is applied; opening an existing file
      replays it, so a crash loses nothing acknowledged.
    * ``"snapshot"``: ``path`` is the snapshot file. Writes touch
      memory only; ``snapshot()`` dumps the whole store. Opening an
      existing file loads the last snapshot; writes since then are
      gone after a crash — that loss is the mode's cost, measured
      in the tests.

    Either way, ``close()`` is a clean shutdown, not a crash: a
    crash is simulated by dropping the object without closing it.
    """

    def __init__(self, mode="aof", path=None):
        if mode not in ("aof", "snapshot"):
            raise ValueError('mode must be "aof" or "snapshot"')
        self.mode = mode
        self.path = Path(path) if path is not None else None
        self.store = Store()
        self._wal = None
        if self.path is not None and self.path.exists():
            if mode == "aof":
                self._wal = WriteAheadLog(self.path)
                records, torn = self._wal.replay()
                if torn:
                    self._wal.truncate_torn_tail()
                for record in records:
                    self.store.apply_op(json.loads(record.decode("utf-8")))
            else:
                self.store = Store.from_dict(
                    json.loads(self.path.read_text(encoding="utf-8"))
                )
        elif mode == "aof" and self.path is not None:
            self._wal = WriteAheadLog(self.path)

    # -- persistence --------------------------------------------------
    def _log(self, method, args, kwargs):
        """In AOF mode, log the mutation *before* applying it."""
        if self.mode == "aof" and self._wal is not None:
            op = _op_for(method, args, kwargs)
            if op is not None:
                self._wal.append(json.dumps(op).encode("utf-8"))

    def snapshot(self, path=None):
        """Dump the whole store to ``path`` (default: this store's path).

        In snapshot mode this is the only durability there is; in
        AOF mode it is an optional compaction of the log.
        """
        target = Path(path) if path is not None else self.path
        if target is None:
            raise ValueError("snapshot needs a path")
        target.write_text(json.dumps(self.store.to_dict()), encoding="utf-8")
        return target

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    # -- delegated API: every mutating call is logged first -----------
    def __getattr__(self, name):
        """Delegate to the inner Store; log mutations in AOF mode."""
        target = getattr(self.store, name)
        if not callable(target):
            return target

        def wrapper(*args, **kwargs):
            self._log(name, args, kwargs)
            return target(*args, **kwargs)

        return wrapper


# ---------------------------------------------------------------- Server

class _Handler(socketserver.StreamRequestHandler):
    """One line per command; replies are one line (arrays: several)."""

    def handle(self):
        for raw in self.rfile:
            line = raw.decode("utf-8", "replace").strip()
            if not line:
                continue
            reply = dispatch(self.server.store, line)
            self.wfile.write((reply + "\r\n").encode("utf-8"))
            self.wfile.flush()


def dispatch(store, line):
    """Execute one protocol line against ``store``; return reply text.

    ``store`` may be a ``Store`` or a ``RedisStore`` — both expose
    the same methods. Unknown commands and bad arguments are
    ``-ERR ...`` replies, never exceptions escaping to the socket.
    """
    parts = line.split()
    if not parts:
        return "-ERR empty command"
    cmd, args = parts[0].upper(), parts[1:]
    try:
        if cmd == "PING":
            return "+PONG"
        if cmd == "SET" and len(args) == 2:
            store.set(args[0], args[1])
            return "+OK"
        if cmd == "GET" and len(args) == 1:
            value = store.get(args[0])
            return f"${value}" if value is not None else "$-1"
        if cmd == "DEL" and args:
            return f":{store.delete(*args)}"
        if cmd == "EXISTS" and len(args) == 1:
            return f":{1 if store.exists(args[0]) else 0}"
        if cmd == "EXPIRE" and len(args) == 2:
            return f":{1 if store.expire(args[0], float(args[1])) else 0}"
        if cmd == "TTL" and len(args) == 1:
            return f":{store.ttl(args[0])}"
        if cmd == "KEYS":
            keys = store.keys(args[0] if args else "*")
            return "*" + str(len(keys)) + "".join(f"\r\n${k}" for k in keys)
        if cmd == "LPUSH" and len(args) >= 2:
            return f":{store.lpush(args[0], *args[1:])}"
        if cmd == "RPUSH" and len(args) >= 2:
            return f":{store.rpush(args[0], *args[1:])}"
        if cmd == "LPOP" and len(args) == 1:
            value = store.lpop(args[0])
            return f"${value}" if value is not None else "$-1"
        if cmd == "RPOP" and len(args) == 1:
            value = store.rpop(args[0])
            return f"${value}" if value is not None else "$-1"
        if cmd == "LRANGE" and len(args) == 3:
            items = store.lrange(args[0], int(args[1]), int(args[2]))
            return "*" + str(len(items)) + "".join(f"\r\n${v}" for v in items)
        if cmd == "LLEN" and len(args) == 1:
            return f":{store.llen(args[0])}"
        if cmd == "HSET" and len(args) == 3:
            return f":{store.hset(args[0], args[1], args[2])}"
        if cmd == "HGET" and len(args) == 2:
            value = store.hget(args[0], args[1])
            return f"${value}" if value is not None else "$-1"
        if cmd == "HGETALL" and len(args) == 1:
            fields = store.hgetall(args[0])
            flat = [x for pair in sorted(fields.items()) for x in pair]
            return "*" + str(len(flat)) + "".join(f"\r\n${v}" for v in flat)
        if cmd == "HDEL" and len(args) >= 2:
            return f":{store.hdel(args[0], *args[1:])}"
        if cmd == "FLUSHALL":
            store.strings.clear()
            store.lists.clear()
            store.hashes.clear()
            store.expiry.clear()
            return "+OK"
        return "-ERR unknown command or wrong number of arguments"
    except (ValueError, TypeError) as exc:
        return f"-ERR {exc}"


class RedisServer:
    """A ``RedisStore``/``Store`` served over TCP, in a thread.

    ``port=0`` picks an ephemeral port; ``server.port`` reports it
    after ``start()``. ``stop()`` shuts the thread down cleanly.
    """

    def __init__(self, store, host="127.0.0.1", port=0):
        self.store = store
        self.host = host
        self._server = socketserver.ThreadingTCPServer(
            (host, port), _Handler, bind_and_activate=False
        )
        self._server.daemon_threads = True
        self._server.allow_reuse_address = True
        self._server.store = store
        self._thread = None

    @property
    def port(self):
        return self._server.server_address[1]

    def start(self):
        self._server.server_bind()
        self._server.server_activate()
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self.port

    def stop(self):
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)


def send_command(host, port, line, timeout=5):
    """Send one protocol line; return the raw reply (without CRLF)."""
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.sendall((line + "\r\n").encode("utf-8"))
        sock.settimeout(timeout)
        data = b""
        while not data.endswith(b"\r\n"):
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        return data.decode("utf-8", "replace").rstrip("\r\n")
