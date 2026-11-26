"""Phase 6 — Schema migration: expand, migrate, contract.

The problem: old and new versions of your code run side by side
during a rolling deploy. If v2 writes a message v1 cannot read, or
v1 writes a message v2 cannot read, the deploy breaks live traffic.

The safe order is always expand -> migrate -> contract:

1. EXPAND: add the new field, keep the old one. Writers write BOTH
   fields; readers tolerate both (new field ignored by old readers,
   old field ignored by new readers). Old and new nodes can now
   run together — this is the mixed-version window.
2. MIGRATE: backfill old stored records so they also carry the new
   field. Nothing changes shape; data just catches up.
3. CONTRACT: only once no old reader is left, stop writing and
   remove the old field.

Skip a step and something breaks: remove the old field while an
old reader still needs it, and that reader crashes or silently
reads the wrong value. The test suite includes exactly that
failure, so you can see it rather than take it on trust.

The example change, v1 -> v2 for an "order" message:

* v1: ``{"version": 1, "id": ..., "amount": 12.34}`` — dollars,
  as a float (floats and money are a bad mix, which is why v2
  exists at all).
* v2: ``{"version": 2, "id": ..., "amount_cents": 1234,
  "currency": "USD"}`` — integer cents plus an explicit currency.
"""


# ------------------------------------------------------------------- writers
def write_v1(order_id, amount_dollars):
    """What a v1 node writes: dollars as a float, no currency."""
    return {"version": 1, "id": order_id, "amount": amount_dollars}


def write_v2_expanded(order_id, amount_dollars, currency="USD"):
    """What a v2 node writes during EXPAND: BOTH fields.

    Old readers see the ``amount`` they know and ignore the rest;
    new readers see ``amount_cents`` and ignore ``amount``.
    """
    return {"version": 2, "id": order_id, "amount": amount_dollars,
            "amount_cents": int(round(amount_dollars * 100)),
            "currency": currency}


def write_v2(order_id, amount_cents, currency="USD"):
    """What a v2 node writes after CONTRACT: new field only."""
    return {"version": 2, "id": order_id,
            "amount_cents": amount_cents, "currency": currency}


# ------------------------------------------------------------------- readers
class OldReaderError(Exception):
    """An old reader got a record it cannot understand."""


def read_old(record):
    """A v1 node's reader: needs ``amount`` (dollars), ignores extras.

    It does NOT know ``amount_cents`` or ``currency`` — it just
    ignores keys it does not recognise, which is what makes the
    mixed-version window work.
    """
    if "amount" not in record:
        raise OldReaderError(
            "v1 reader needs 'amount' (dollars); record has only "
            f"{sorted(record)} — the old field was contracted away "
            "while a v1 reader was still running")
    return {"id": record["id"],
            "amount_cents": int(round(record["amount"] * 100))}


def read_new(record):
    """A v2 node's reader: prefers ``amount_cents``, falls back to ``amount``.

    The fallback is what lets a new node read records written by
    old nodes before migration ran. Once migration is done, every
    record has ``amount_cents`` and the fallback never fires.
    """
    if "amount_cents" in record:
        return {"id": record["id"],
                "amount_cents": record["amount_cents"],
                "currency": record.get("currency", "USD")}
    if "amount" in record:  # pre-migration v1 record
        return {"id": record["id"],
                "amount_cents": int(round(record["amount"] * 100)),
                "currency": "USD"}
    raise ValueError(f"record has neither amount nor amount_cents: {record}")


# ------------------------------------------------- the three migration steps
def expand(records):
    """Step 1 — EXPAND: add the new field to every record, keep old.

    Returns new dicts (inputs untouched). Safe to run while old
    readers are live: they ignore the new keys.
    """
    out = []
    for rec in records:
        new = dict(rec)
        if "amount_cents" not in new and "amount" in new:
            new["amount_cents"] = int(round(new["amount"] * 100))
        new.setdefault("currency", "USD")
        new["version"] = 2
        out.append(new)
    return out


def migrate(records):
    """Step 2 — MIGRATE: backfill stored v1 records to v2 shape.

    Same transformation as expand, but as a named, separately
    runnable pass over stored data (a DB backfill in production).
    Idempotent: running it twice changes nothing the second time.
    """
    return expand(records)


def contract(records):
    """Step 3 — CONTRACT: drop the old ``amount`` field.

    ONLY safe after every old reader is gone. If one is left, its
    next read raises OldReaderError — see the test that proves it.
    """
    out = []
    for rec in records:
        new = dict(rec)
        new.pop("amount", None)
        out.append(new)
    return out


def expand_migrate_contract(records):
    """Run all three steps in order; the safe end-to-end path."""
    return contract(migrate(expand(records)))


def mixed_version_roundtrip(records):
    """Simulate old + new nodes running together during EXPAND.

    Every record must be readable by BOTH readers and both must
    agree on the amount. Returns a list of ``(old, new)`` pairs.
    Raises if any record breaks either reader.
    """
    return [(read_old(r), read_new(r)) for r in records]
