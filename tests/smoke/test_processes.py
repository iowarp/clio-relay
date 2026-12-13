"""Relay never stops a process it can't prove is its own, on every OS.

A pid relay recorded can be reused by an unrelated process, and a pid's command
line can be unreadable. Either way the answer is "not ours", and nothing is
killed. The old Windows fallback named any ``python`` or ``ssh`` image relay's.
"""

from __future__ import annotations

import subprocess
import sys
import uuid
from collections.abc import Generator
from contextlib import contextmanager

import pytest

from clio_relay import processes
from clio_relay.serve import forward


@contextmanager
def _sleeper() -> Generator[subprocess.Popen[bytes]]:
    child = subprocess.Popen(  # noqa: S603 - this interpreter, a fixed script
        [sys.executable, "-c", "import time; time.sleep(600)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield child
    finally:
        child.kill()
        child.wait(timeout=30)


@pytest.mark.timeout(120)
def test_reused_pid_of_a_live_python_is_not_ours() -> None:
    """A live Python that is not a forward, under a pid relay recorded, is ``other``."""
    marker = "127.0.0.1:45999:127.0.0.1"
    with _sleeper() as stranger:
        assert processes.match(stranger.pid, marker)[0] == "other"
        verdict = processes.terminate(stranger.pid, lambda line: marker in line)
        assert verdict[0] == "other", verdict
        assert forward.kill_recorded(stranger.pid, marker) is False
        assert stranger.poll() is None, "relay stopped a process that was not its forward"


@pytest.mark.timeout(120)
def test_pid_with_unreadable_command_line_is_not_ours(monkeypatch: pytest.MonkeyPatch) -> None:
    """When the system won't show a pid's command line, relay can't tell it is its
    forward, so it leaves it alone, even a Python whose real line holds the marker.

    The old Windows fallback named any ``python`` or ``ssh`` image relay's and killed it.
    """
    marker = f"e2e-unreadable-{uuid.uuid4().hex}"
    stranger = subprocess.Popen(  # noqa: S603 - this interpreter, a fixed script
        [sys.executable, "-c", "import time, sys; time.sleep(600)", marker],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert processes.match(stranger.pid, marker)[0] == "ours", "the marker is not in its line"

        def denied(pid: int, *_: object) -> processes.ProcessRead:
            return processes.ProcessRead(pid, "running", reason="access denied")

        def hidden(_pid: int) -> tuple[str | None, int | None, str]:
            return None, None, "access denied"

        monkeypatch.setattr(processes, "_read_posix", denied)
        monkeypatch.setattr(processes, "_cim_command_line", hidden)

        assert processes.match(stranger.pid, marker)[0] == "unknown"
        verdict = processes.terminate(stranger.pid, lambda line: marker in line)
        assert verdict[0] == "unknown", verdict
        assert forward.kill_recorded(stranger.pid, marker) is False
        assert stranger.poll() is None, "relay stopped a process it could not identify"
    finally:
        stranger.kill()
        stranger.wait(timeout=30)
