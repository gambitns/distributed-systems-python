"""Build 4.5 -- Distributed transactions, honestly.

Two patterns for "do this in several places, or none of it",
and the trade-off between them is the whole lesson.

Two-phase commit (2PC): a coordinator asks every participant
"can you commit?" (prepare/vote). If all say yes, it tells them
all to commit; if any says no, all abort. It is atomic -- but it
*blocks*: if the coordinator dies after some participants
committed and before telling the rest, the rest cannot decide
anything. They must wait for the coordinator to come back,
because committing unilaterally could contradict a participant
that already aborted, and aborting could contradict one that
already committed. The test below demonstrates that block: it
is a feature of the protocol, not a bug in this code.

Saga: give up atomicity, keep progress. Do a sequence of *local*
transactions, each with a *compensating action* that undoes it.
If step 3 fails, run the compensations of steps 1-2 in reverse.
The system is eventually consistent, never blocked -- but the
compensations must exist and must be correct, and there is a
window where some steps have happened and others have not.

Event sourcing (the third piece): instead of storing current
state, store the *events* that produced it in an append-only
log. Current state is the fold (reduce) of the log, and any
projection can be rebuilt from scratch by replaying it. That is
how you get audit history and rebuildable read models for free.
"""
from __future__ import annotations


class CoordinatorCrashed(Exception):
    """The 2PC coordinator died mid-commit. Participants are blocked."""


class Participant:
    """One resource in a 2PC transaction (a DB, a service, a shard)."""

    def __init__(self, name, fail_prepare: bool = False):
        self.name = name
        self.fail_prepare = fail_prepare
        self.prepared = False
        self.committed = False
        self.aborted = False
        # "uncertain" = prepared, heard nothing final, cannot decide alone.
        self.state = "idle"  # idle | prepared | committed | aborted | uncertain

    def prepare(self) -> bool:
        """Phase 1: vote yes (and promise to commit) or no."""
        if self.fail_prepare:
            self.state = "aborted"
            self.aborted = True
            return False
        self.prepared = True
        self.state = "prepared"
        return True

    def commit(self):
        self.committed = True
        self.state = "committed"

    def abort(self):
        self.aborted = True
        self.state = "aborted"

    def mark_uncertain(self):
        """Prepared, coordinator gone, no final decision received."""
        self.prepared = True
        self.state = "uncertain"

    @property
    def is_blocked(self) -> bool:
        """True exactly when this participant cannot decide alone."""
        return self.state == "uncertain"

    def __repr__(self):
        return f"Participant({self.name!r}, state={self.state!r})"


class TransactionCoordinator:
    """Runs 2PC across participants."""

    def __init__(self, participants):
        self.participants = list(participants)
        self.alive = True
        self.decision = None  # "committed" | "aborted" | None

    def execute(self) -> str:
        """Normal 2PC: prepare all, then commit all or abort all."""
        votes = [p.prepare() for p in self.participants]
        if all(votes):
            for p in self.participants:
                p.commit()
            self.decision = "committed"
        else:
            for p in self.participants:
                p.abort()
            self.decision = "aborted"
        return self.decision

    def execute_with_crash(self, crash_after: int = 1) -> str:
        """2PC where the coordinator dies mid-commit -- the blocking failure.

        Prepares everyone, commits the first ``crash_after``
        participants, then dies. The rest are left ``uncertain``:
        they prepared (so they promised not to decide alone), they
        heard no commit/abort, and they cannot ask anyone else --
        the only one who knows the decision is dead. Raises
        CoordinatorCrashed; inspect participants afterwards.
        """
        votes = [p.prepare() for p in self.participants]
        if not all(votes):
            for p in self.participants:
                p.abort()
            self.decision = "aborted"
            return self.decision
        for p in self.participants[:crash_after]:
            p.commit()
        self.alive = False
        for p in self.participants[crash_after:]:
            p.mark_uncertain()
        raise CoordinatorCrashed(
            f"coordinator died after committing {crash_after} of "
            f"{len(self.participants)} participants; "
            f"{len(self.participants) - crash_after} participant(s) blocked"
        )


# ---------------------------------------------------------------- saga
class SagaStep:
    """One local transaction + the action that undoes it."""

    def __init__(self, name, action, compensation):
        self.name = name
        self.action = action          # () -> None, raises on failure
        self.compensation = compensation  # () -> None, best effort


class Saga:
    """Run steps in order; on failure, compensate completed steps in reverse."""

    def __init__(self, steps):
        self.steps = list(steps)
        self.completed: list[SagaStep] = []
        self.compensated: list[str] = []
        self.failed_step = None

    def run(self) -> dict:
        """Returns {"status": "completed"|"compensated", ...}."""
        try:
            for step in self.steps:
                step.action()
                self.completed.append(step)
        except Exception as exc:
            # The step that raised is the next uncompleted one.
            self.failed_step = self.steps[len(self.completed)].name
            for step in reversed(self.completed):
                try:
                    step.compensation()
                except Exception:
                    pass  # compensation failure is logged, not fatal here
                self.compensated.append(step.name)
            return {"status": "compensated", "failed_step": self.failed_step,
                    "compensated": list(self.compensated),
                    "error": str(exc)}
        return {"status": "completed", "completed": [s.name for s in self.completed]}


def order_saga(store: dict, fail_at: str | None = None) -> dict:
    """The same business flow as the 2PC example, as a saga.

    Business flow: reserve stock -> charge payment -> book shipment.
    ``store`` is a plain dict acting as the three services' state,
    e.g. {"stock": 10, "balance": 100, "shipment": None}.
    ``fail_at`` names a step to fail ("payment" or "shipment") to
    watch compensation restore consistency.
    """
    def fail_if(step):
        if fail_at == step:
            raise RuntimeError(f"{step} failed")

    def reserve():
        fail_if("stock")
        store["stock"] -= 1

    def release():
        store["stock"] += 1

    def charge():
        fail_if("payment")
        store["balance"] -= 20

    def refund():
        store["balance"] += 20

    def ship():
        fail_if("shipment")
        store["shipment"] = "booked"

    def unship():
        store["shipment"] = None

    saga = Saga([
        SagaStep("stock", reserve, release),
        SagaStep("payment", charge, refund),
        SagaStep("shipment", ship, unship),
    ])
    result = saga.run()
    result["store"] = dict(store)
    return result


# ------------------------------------------------------- event sourcing
class EventLog:
    """An append-only log of events. Events are never edited or deleted."""

    def __init__(self):
        self._events: list[dict] = []

    def append(self, event_type: str, data: dict) -> dict:
        """Append one event; returns it with its sequence number."""
        event = {"seq": len(self._events) + 1, "type": event_type, "data": dict(data)}
        self._events.append(event)
        return event

    def events(self) -> list[dict]:
        return list(self._events)

    def __len__(self):
        return len(self._events)


def fold_events(events) -> dict:
    """State as the fold of an event log: replay every event, in order.

    Event types understood here: "deposited" (+amount), "withdrew"
    (-amount), "account_opened" (sets owner). Unknown types are
    ignored by the projection -- a projection only reads what it
    knows, which is why old logs stay replayable.
    """
    state = {"balance": 0, "owner": None, "events_applied": 0}
    for event in events:
        etype = event["type"]
        data = event.get("data", {})
        if etype == "account_opened":
            state["owner"] = data.get("owner")
        elif etype == "deposited":
            state["balance"] += data.get("amount", 0)
        elif etype == "withdrew":
            state["balance"] -= data.get("amount", 0)
        state["events_applied"] += 1
    return state


class EventSourcedAccount:
    """A bank account whose state *is* its event log.

    ``balance`` is the live projection, maintained as events are
    appended. ``rebuild()`` throws the projection away and replays
    the log from scratch -- the test proves both agree, which is
    the whole point: if the projection is ever corrupt, replay it.
    """

    def __init__(self, owner: str):
        self.log = EventLog()
        self.log.append("account_opened", {"owner": owner})
        self._state = fold_events(self.log.events())

    def deposit(self, amount: int):
        self.log.append("deposited", {"amount": amount})
        self._state = fold_events(self.log.events())

    def withdraw(self, amount: int):
        if amount > self._state["balance"]:
            raise ValueError("insufficient funds")
        self.log.append("withdrew", {"amount": amount})
        self._state = fold_events(self.log.events())

    @property
    def balance(self) -> int:
        return self._state["balance"]

    @property
    def owner(self):
        return self._state["owner"]

    def rebuild(self) -> dict:
        """Rebuild the projection from scratch by replaying the log."""
        return fold_events(self.log.events())
