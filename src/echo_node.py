"""Thin shim: the canonical echo node now lives in ``phase1.echo_node``.

Running this file as a script still works, because the repo root
is added to ``sys.path`` first. ``tests/test_echo.py`` runs this
file as a subprocess, so it exercises this shim.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from phase1.echo_node import handle_message, main

__all__ = ["handle_message", "main"]

if __name__ == "__main__":
    main()
