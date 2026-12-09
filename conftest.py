"""Pytest bootstrap: make the src/ layout importable without PYTHONPATH.

The project is a zero-dependency Python 3.11 standard-library package laid out under
``src/``. The documented invocation is ``PYTHONPATH=src pytest``; this conftest additionally
keeps plain ``pytest`` / ``python -m pytest`` working from the repository root.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
