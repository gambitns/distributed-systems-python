"""Build 1.1 - failing test first.

Run: python -m pytest tests/test_echo.py -v
"""
import json
import subprocess
import sys
from pathlib import Path

NODE = Path(__file__).resolve().parent.parent / "src" / "echo_node.py"


def run_node(messages):
    proc = subprocess.run(
        [sys.executable, str(NODE)],
        input="\n".join(json.dumps(m) for m in messages) + "\n",
        text=True,
        capture_output=True,
        timeout=5,
    )
    assert proc.returncode == 0, proc.stderr
    return [json.loads(line) for line in proc.stdout.strip().splitlines() if line.strip()]


def test_echo_replies_with_same_payload_and_reply_to():
    out = run_node([
        {"src": "client", "dest": "n1",
         "body": {"type": "echo", "msg_id": 1, "echo": "hello"}},
    ])
    assert len(out) == 1
    assert out[0]["src"] == "n1"
    assert out[0]["dest"] == "client"
    assert out[0]["body"]["type"] == "echo_ok"
    assert out[0]["body"]["in_reply_to"] == 1
    assert out[0]["body"]["echo"] == "hello"
