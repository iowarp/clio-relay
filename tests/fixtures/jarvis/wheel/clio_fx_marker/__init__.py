"""clio-fx-marker: the software the fx_marker package installs, built into a wheel by the test.

Its one command writes a JSON record of where it ran from, so a run shows it
used the venv JARVIS made and not some other Python.
"""

from __future__ import annotations

import json
import socket
import sys
from pathlib import Path

SCHEMA = "clio-fx-marker.v1"


def main() -> int:
    """Write the record to the path given as the one argument."""
    if len(sys.argv) != 2:
        print("usage: clio-fx-marker OUTPUT", file=sys.stderr)
        return 64
    output = Path(sys.argv[1])
    output.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "schema": SCHEMA,
        "python": sys.executable,
        "prefix": sys.prefix,
        "host": socket.gethostname(),
    }
    output.write_text(json.dumps(record) + "\n", encoding="utf-8")
    return 0
