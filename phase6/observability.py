"""Phase 6 — Observability: logs, metrics, traces.

You cannot fix what you cannot see. Three tools, each answering a
different question:

* Structured logs: one JSON object per line, with a ``request_id``
  that follows a request across services (context propagation).
  Grep for one ID and you get the whole journey of one request,
  instead of guessing which lines belong together.
* Metrics: counters ("how many?") and latency histograms ("how
  slow, at p50/p90/p99?"). Histograms are computed here by hand —
  keep every sample, sort, pick percentiles — so you can see there
  is no magic, just sorted numbers.
* Distributed tracing: one trace per request, made of spans
  (one per service/step) linked parent -> child, all sharing a
  ``trace_id``. This is the small in-memory version of what
  OpenTelemetry + Jaeger do in production.

Example alerts (would wake someone; quiet on noise):

1. ERROR-RATE: ``errors / requests > 5% over 10 minutes AND at
   least 100 requests``. The volume floor matters: 2 errors out of
   3 requests is 66% but means nothing. Page only when both fire.
2. LATENCY: ``p99 latency > 1s for 10 consecutive minutes`` on a
   user-facing endpoint. A single slow request, or one bad minute,
   is noise; ten bad minutes is a real regression or overload.
   (Neither alert fires on a deploy blip, a single timeout, or a
   quiet overnight service with three requests.)
"""
import contextvars
import json
import time
import uuid

# ------------------------------------------------------- request ID (logs)
_request_id = contextvars.ContextVar("request_id", default=None)


def new_request_id():
    """A fresh ID for a request entering the system (a uuid hex)."""
    return uuid.uuid4().hex[:16]


def set_request_id(request_id):
    """Set the current request ID (e.g. from an incoming header)."""
    _request_id.set(request_id)


def get_request_id():
    """The request ID for the work happening right now, or None."""
    return _request_id.get()


class RequestContext:
    """``with RequestContext("abc"):`` — all logs inside carry "abc".

    ContextVar-based, so it follows async tasks too (unlike a global
    or a thread-local), and nested contexts restore the outer ID.
    """

    def __init__(self, request_id=None):
        self.request_id = request_id or new_request_id()
        self._token = None

    def __enter__(self):
        self._token = _request_id.set(self.request_id)
        return self.request_id

    def __exit__(self, *exc):
        _request_id.reset(self._token)
        return False


def inject_headers(headers=None):
    """Copy the current request ID into outgoing call headers."""
    headers = dict(headers or {})
    rid = get_request_id()
    if rid is not None:
        headers["x-request-id"] = rid
    return headers


def extract_headers(headers):
    """Read the request ID from incoming headers; returns it or None."""
    return (headers or {}).get("x-request-id")


class StructuredLogger:
    """One JSON object per log line; every line carries request_id.

    ``sink`` is a list the dicts are appended to (tests inspect it);
    pass ``sink=None`` and give ``stream`` to write JSON lines to a
    file-like object instead. No global logging config, no side
    effects on import.
    """

    def __init__(self, sink=None, stream=None, service="service"):
        self.sink = sink if sink is not None else []
        self.stream = stream
        self.service = service

    def log(self, event, level="info", **fields):
        entry = {"ts": time.time(), "service": self.service,
                 "level": level, "event": event,
                 "request_id": get_request_id()}
        entry.update(fields)
        self.sink.append(entry)
        if self.stream is not None:
            self.stream.write(json.dumps(entry) + "\n")
        return entry


# ------------------------------------------------------------------ metrics
class Counter:
    """A number that only goes up: requests served, errors seen."""

    def __init__(self):
        self.value = 0

    def inc(self, n=1):
        self.value += n
        return self.value


class Histogram:
    """Latency samples, percentiles computed by hand.

    Keep every sample, sort a copy, and take the value at the
    percentile's position. p50 = the middle sample, p99 = the
    sample 99% of the way up. No bucketing magic — that is all a
    percentile is. (Production systems bucket to save memory; the
    idea is identical.)
    """

    def __init__(self):
        self.samples = []

    def observe(self, value):
        self.samples.append(float(value))

    @property
    def count(self):
        return len(self.samples)

    @property
    def total(self):
        return sum(self.samples)

    @property
    def mean(self):
        return self.total / self.count if self.count else 0.0

    def percentile(self, p):
        """Value at percentile ``p`` (0-100); None when empty."""
        if not self.count:
            return None
        ordered = sorted(self.samples)
        # Nearest-rank: p99 of 100 samples is the 99th smallest.
        index = max(0, min(self.count - 1,
                           int(-(-p * self.count // 100)) - 1))
        return ordered[index]

    @property
    def p50(self):
        return self.percentile(50)

    @property
    def p90(self):
        return self.percentile(90)

    @property
    def p99(self):
        return self.percentile(99)


class Metrics:
    """A tiny registry: named counters and histograms in one place."""

    def __init__(self):
        self.counters = {}
        self.histograms = {}

    def counter(self, name):
        return self.counters.setdefault(name, Counter())

    def histogram(self, name):
        return self.histograms.setdefault(name, Histogram())


# ------------------------------------------------------------------- tracing
class Span:
    """One timed step inside a trace."""

    def __init__(self, trace_id, span_id, parent_id, name, service):
        self.trace_id = trace_id
        self.span_id = span_id
        self.parent_id = parent_id
        self.name = name
        self.service = service
        self.start = time.monotonic()
        self.end = None

    def finish(self):
        self.end = time.monotonic()
        return self

    @property
    def duration(self):
        """Seconds; None until finished. Never negative."""
        if self.end is None:
            return None
        return max(0.0, self.end - self.start)

    def as_dict(self):
        return {"trace_id": self.trace_id, "span_id": self.span_id,
                "parent_id": self.parent_id, "name": self.name,
                "service": self.service, "duration": self.duration}


class Tracer:
    """Small in-memory tracer: spans with parent/child + trace IDs.

    ``start_span(name, parent=None)``: with no parent it starts a
    new trace (fresh trace_id); with a parent span it joins that
    span's trace as its child. Spans also work as context managers:
    ``with tracer.span("db query", parent=root): ...`` finishes the
    span on exit. ``trace_tree(trace_id)`` renders the trace as a
    nested dict for reading / tests.
    """

    def __init__(self):
        self.spans = []  # finished spans, in finish order
        self._next_id = 0

    def _new_id(self):
        self._next_id += 1
        return f"{self._next_id:04x}"

    def start_span(self, name, parent=None, service="service"):
        trace_id = parent.trace_id if parent is not None \
            else uuid.uuid4().hex[:16]
        span = Span(trace_id, self._new_id(),
                    parent.span_id if parent is not None else None,
                    name, service)
        return _SpanHandle(self, span)

    def span(self, name, parent=None, service="service"):
        return self.start_span(name, parent=parent, service=service)

    def _finish(self, span):
        # Set the end time directly: calling span.finish() here would
        # recurse, because a _SpanHandle's finish() calls _finish().
        span.end = time.monotonic()
        self.spans.append(span)

    def trace_tree(self, trace_id):
        """Nested dict: the root span with ``children`` attached."""
        mine = [s for s in self.spans if s.trace_id == trace_id]
        by_parent = {}
        for span in mine:
            by_parent.setdefault(span.parent_id, []).append(span)

        def build(span):
            node = span.as_dict()
            node["children"] = [build(c)
                                for c in by_parent.get(span.span_id, [])]
            return node

        roots = by_parent.get(None, [])
        return [build(r) for r in roots]

    def render(self, trace_id):
        """One readable text tree, e.g. for the README example."""
        lines = []

        def walk(node, depth):
            dur = node["duration"]
            dur_s = f"{dur * 1000:.1f}ms" if dur is not None else "?"
            lines.append(f"{'  ' * depth}{node['service']}:"
                         f"{node['name']} [{dur_s}]")
            for child in node["children"]:
                walk(child, depth + 1)

        for root in self.trace_tree(trace_id):
            walk(root, 0)
        return "\n".join(lines)


class _SpanHandle(Span):
    """A Span that finishes itself into its Tracer on context exit."""

    def __init__(self, tracer, span):
        self._tracer = tracer
        # Copy the span's fields onto this handle (same object shape).
        self.__dict__.update(span.__dict__)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._tracer._finish(self)
        return False

    def finish(self):
        self._tracer._finish(self)
        return self
