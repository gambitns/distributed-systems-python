"""Make the repo root importable so tests can do `from phase1.xxx import ...`."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
