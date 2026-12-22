# pyright: basic
# JARVIS loads this file beside pkg.py and its progress types are untyped here.
"""Tell JARVIS where the page listens once it says it serves.

The page prints ``relay_e2e.web serving on port N``. That line is the package's
ready event, with the endpoint ``web`` on port ``N``: JARVIS records it for the
execution, and relay forwards the port it names.
"""

from __future__ import annotations

import re
from typing import Any

from jarvis_cd.progress import ProgressObservation, ProgressState

SERVING = re.compile(r"relay_e2e\.web serving on port (\d+)")


class WebProgress:
    """Read the page's output for the line that says it serves."""

    def observe_progress(self, text: str) -> list[ProgressObservation]:
        found = SERVING.search(text)
        if found is None:
            return []
        port = int(found.group(1))
        return [
            ProgressObservation(
                label="web",
                state=ProgressState.READY,
                message=f"the page serves on port {port}",
                metadata={"service_endpoints": [{"name": "web", "protocol": "tcp", "port": port}]},
            )
        ]

    def finalize_progress(self) -> list[ProgressObservation]:
        return []

    def reset_progress(self) -> None:
        pass


def adapter_from_package(context: dict[str, Any]) -> WebProgress:
    """The provider for ``relay_e2e.web``; JARVIS loads it beside its ``pkg.py``."""
    return WebProgress()
