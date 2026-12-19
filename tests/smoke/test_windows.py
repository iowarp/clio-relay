"""Windows smoke tests: relay's Windows-only code against real processes, no mocks."""

from __future__ import annotations

import asyncio
import gc
import json
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from clio_relay import processes
from clio_relay.adapters.ssh import overlapped_stdin
from clio_relay.serve import detach
from clio_relay.surface.settings import RelayPaths

pytestmark = pytest.mark.release_platform("windows")

# Reads stdin with overlapped I/O, as Win32-OpenSSH does once FD_STATE says so.
OVERLAPPED_ECHO = """
import _winapi, msvcrt, sys
handle = msvcrt.get_osfhandle(0)
data = bytearray()
while True:
    try:
        read, _ = _winapi.ReadFile(handle, 65536, overlapped=True)
        count, _ = read.GetOverlappedResult(True)
    except BrokenPipeError:
        break
    if not count:
        break
    data += read.getbuffer()
sys.stdout.buffer.write(data)
"""


def _until[T](check: Callable[[], T | None], timeout_s: float = 30.0) -> T:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        found = check()
        if found is not None:
            return found
        time.sleep(0.1)
    raise AssertionError(f"not reached in {timeout_s:g} s")


def _supervise(job_dir: Path, executable: str, arguments: list[str]) -> subprocess.Popen[bytes]:
    job_dir.mkdir(parents=True)
    job: dict[str, Any] = {
        "executable": executable,
        "arguments": arguments,
        "directory": str(job_dir),
        "environment": {},
        "inherit_environment": True,
        "stdin_path": None,
        "stdout_path": str(job_dir / "stdout"),
        "stderr_path": str(job_dir / "stderr"),
    }
    (job_dir / "job.json").write_text(json.dumps(job), encoding="utf-8")
    return subprocess.Popen([sys.executable, "-m", "clio_relay.adapters._supervise", str(job_dir)])


def _state(job_dir: Path) -> dict[str, Any]:
    try:
        loaded: dict[str, Any] = json.loads((job_dir / "state.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return loaded


def _child_pid(job_dir: Path) -> int | None:
    pid = _state(job_dir).get("child_pid")
    return pid if isinstance(pid, int) else None


def _ping_under(parent: int) -> int | None:
    for row in processes.snapshot().records:
        if row.parent_pid == parent and "ping" in row.cmdline.lower():
            return row.pid
    return None


def test_overlapped_stdin_carries_every_byte_to_a_real_child(tmp_path: Path) -> None:
    # A file that carries Win32-OpenSSH's marker selects the overlapped pipe.
    marked = tmp_path / "ssh.exe"
    marked.write_bytes(b"MZ" + overlapped_stdin.FD_STATE.encode("ascii"))
    payload = bytes(range(256)) * 1024

    async def round_trip() -> bytes:
        stdin = await overlapped_stdin.open_for(str(marked), None)
        assert stdin is not None
        assert stdin.child is not None
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            OVERLAPPED_ECHO,
            stdin=stdin.child,
            stdout=asyncio.subprocess.PIPE,
            env=stdin.env,
        )
        stdin.spawned()
        stdin.writer.write(payload)
        await stdin.writer.drain()
        stdin.close()
        out, _ = await child.communicate()
        assert child.returncode == 0
        return out

    assert asyncio.run(asyncio.wait_for(round_trip(), 60)) == payload


def test_detached_child_outlives_its_handle_and_then_stops(tmp_path: Path) -> None:
    marker = f"relay-smoke-{uuid.uuid4().hex}"
    started = detach.spawn(
        [sys.executable, "-c", "import time; time.sleep(120)", marker],
        dict(os.environ),
        tmp_path / "run",
        tmp_path / "child.log",
    )
    pid = started.pid
    try:
        assert started.poll() is None
        del started
        gc.collect()
        found = processes.read(pid)
        assert found.state == "running"
        assert found.cmdline is not None and marker in found.cmdline
        assert found.parent_pid != os.getpid()
        again = detach.Detached(pid)
        again.terminate()
        again.wait(timeout=30)
        assert processes.read(pid, command_line=False).state == "gone"
    finally:
        processes.terminate(pid, lambda line: marker in line)


def test_probe_tells_ours_gone_and_other_and_spares_other() -> None:
    own = processes.read(os.getpid())
    assert own.state == "running"
    assert own.cmdline
    assert own.parent_pid == os.getppid()
    assert processes.classify(os.getpid(), lambda _line: True) == ("ours", "")

    finished = subprocess.Popen([sys.executable, "-c", "pass"])
    finished.wait(timeout=30)
    # The Popen still holds the process, so its pid cannot be reused meanwhile.
    assert processes.match(finished.pid, "python")[0] == "gone"

    other = subprocess.Popen(
        ["cmd", "/c", "ping", "-n", "30", "127.0.0.1"], stdout=subprocess.DEVNULL
    )
    try:
        assert processes.match(other.pid, "clio-relay")[0] == "other"
        relay = processes.terminate(other.pid, lambda line: "clio-relay" in line)
        assert relay == ("other", "")
        assert other.poll() is None
    finally:
        other.kill()
        other.wait(timeout=30)


def test_relay_paths_resolve_under_appdata(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.upper().startswith("CLIO_RELAY_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("APPDATA", str(tmp_path / "Roaming"))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "Local"))

    paths = RelayPaths.from_env()

    assert paths.config_dir == tmp_path / "Roaming" / "clio-relay"
    assert paths.state_dir == tmp_path / "Local" / "clio-relay" / "state"
    assert paths.sites_file == tmp_path / "Roaming" / "clio-relay" / "sites.yaml"


def test_supervised_cmd_builtin_runs_like_a_program(tmp_path: Path) -> None:
    job_dir = tmp_path / "job"
    supervisor = _supervise(job_dir, "echo", ["hello", "a&b", "(x)", "50%"])
    assert supervisor.wait(timeout=60) == 0

    assert _state(job_dir)["state"] == "completed"
    assert (job_dir / "stdout").read_bytes().rstrip(b"\r\n") == b"hello a&b (x) 50%"


def test_supervised_cancel_stops_the_child_tree(tmp_path: Path) -> None:
    job_dir = tmp_path / "job"
    supervisor = _supervise(job_dir, "cmd", ["/c", "ping", "-n", "120", "127.0.0.1"])
    held: list[detach.Detached] = []
    try:
        child = _until(lambda: _child_pid(job_dir))
        ping = _until(lambda: _ping_under(child))
        held = [detach.Detached(child), detach.Detached(ping)]
        assert all(process.poll() is None for process in held)

        (job_dir / "cancel").write_text("cancel", encoding="utf-8")

        assert supervisor.wait(timeout=60) == 0
        assert _state(job_dir)["state"] == "cancelled"
        for process in held:
            process.wait(timeout=30)
    finally:
        for process in held:
            process.kill()
        if supervisor.poll() is None:
            supervisor.kill()
