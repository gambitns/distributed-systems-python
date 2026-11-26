"""Build 1.1 — Echo node over stdin/stdout (Chunk 1).

A node is just a process: it reads one JSON message per line from
stdin and writes one JSON reply per line to stdout. That makes it
deterministic and testable, with no cloud or network needed.

Protocol: an ``echo`` message gets an ``echo_ok`` reply with the
same payload and ``in_reply_to`` set to the original ``msg_id``,
so the client can match replies even if they are delayed or
duplicated. Echo is naturally idempotent — repeating it changes
nothing — which is why a duplicate reply is harmless here.
"""
import json
import sys


def handle_message(msg):
    """Return the reply dict for one incoming message, or None."""
    body = msg.get("body") or {}
    if body.get("type") != "echo":
        return None
    return {
        "src": msg.get("dest"),
        "dest": msg.get("src"),
        "body": {
            "type": "echo_ok",
            "in_reply_to": body.get("msg_id"),
            "echo": body.get("echo"),
        },
    }


def main():
    for line in sys.stdin:
        if not line.strip():
            continue
        reply = handle_message(json.loads(line))
        if reply is not None:
            print(json.dumps(reply), flush=True)


if __name__ == "__main__":
    main()
