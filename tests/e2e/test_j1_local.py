"""J1: a person's whole day on a local site, through the installed ``clio-relay serve``.

The local site is this machine, so this journey runs on every OS the wheel
ships for, Windows included, from the installed wheel. It adds the site with
``clio-relay site add``, then over MCP: puts a file in, runs a job that reads it
and writes another, watches the job to its end, takes the file it wrote back,
writes and reads a file, runs a read and a command, and cancels a long job.

It asserts what the person sees: the card's phase and outcome, the operation id,
the bytes that came back, and that a cancelled job's process is really gone.
Every command is ``python -c``, so no shell builtin differs between systems.
It imports only the harness and the standard library.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any, cast

import pytest

from tests.e2e.conftest import RelayHome, relay_session

FINAL = ("completed", "failed", "cancelled")

_WRITE = (
    "import pathlib, sys\n"
    "text = pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')\n"
    "pathlib.Path('result.txt').write_text(text.upper(), encoding='utf-8')\n"
    "print('wrote', len(text), 'characters')\n"
)
_LONG = (
    "import os, pathlib, sys, time\n"
    "pathlib.Path(sys.argv[1]).write_text(str(os.getpid()), encoding='utf-8')\n"
    "print('started', flush=True)\n"
    "time.sleep(600)\n"
    "print('never')\n"
)


async def _tool(client: Any, name: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """Call ``name`` and return its structured content and the text the person reads."""
    result = await client.call_tool(name, arguments, raise_on_error=False)
    data = result.structured_content
    assert isinstance(data, dict), result
    text = "\n".join(str(getattr(item, "text", "")) for item in result.content)
    return cast(dict[str, Any], data), text


async def _describe(client: Any, operation_id: str) -> dict[str, Any]:
    view, _text = await _tool(client, "describe", {"job": operation_id})
    assert "refusal" not in view, view
    return view


async def _until(
    client: Any, operation_id: str, states: tuple[str, ...], *, limit_s: float = 180
) -> dict[str, Any]:
    deadline = time.monotonic() + limit_s
    while True:
        view = await _describe(client, operation_id)
        if view["state"] in states:
            return view
        assert view["state"] not in FINAL, f"{operation_id} ended early: {view}"
        assert time.monotonic() < deadline, f"{operation_id} still {view['state']}: {view}"
        await asyncio.sleep(0.5)


def _card(view: dict[str, Any]) -> dict[str, Any]:
    found = view.get("job")
    assert isinstance(found, dict), view
    return cast(dict[str, Any], found)


def _alive(pid: int) -> bool:
    """Return whether process ``pid`` is still running on this machine."""
    if sys.platform == "win32":
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    stat = Path(f"/proc/{pid}/stat")
    if stat.is_file():
        # A process killed but not yet reaped has stopped running.
        return stat.read_text().rsplit(")", 1)[-1].split()[0] != "Z"
    return True


def _home(tmp_path: Path) -> RelayHome:
    home = RelayHome(tmp_path / "relay", extra_env={"CLIO_RELAY_KEYRING": "memory"})
    home.config_dir.mkdir(parents=True)
    home.state_dir.mkdir(parents=True)
    return home


@pytest.mark.asyncio
@pytest.mark.timeout(900)
async def test_local_site_journey(tmp_path: Path) -> None:
    """A job on this machine: in, run, watch, out, read, exec, cancel."""
    home = _home(tmp_path)
    work = tmp_path / "site"
    work.mkdir()
    added = home.add_site("here", "local", {"scheduler": "none", "work_dir": str(work)})
    assert "here" in json.dumps(added), added

    source = tmp_path / "mine" / "input.txt"
    source.parent.mkdir()
    payload = "relay carried this line\nand this one\n"
    source.write_text(payload, encoding="utf-8")

    async with relay_session(home) as client:
        # The site the person added is listed and described.
        listed, _ = await _tool(client, "describe", {})
        assert "here" in json.dumps(listed), listed
        site, _ = await _tool(client, "describe", {"site": "here"})
        assert "refusal" not in site, site

        # A file goes in, byte for byte.
        upload, _ = await _tool(
            client,
            "files",
            {"site": "here", "op": "upload", "local_path": str(source), "path": "input.txt"},
        )
        assert "refusal" not in upload, upload
        sent = source.read_bytes()
        assert upload["size"] == len(sent), upload
        assert upload["sha256"] == hashlib.sha256(sent).hexdigest(), upload
        assert (work / "input.txt").read_bytes() == sent

        # A job reads it and writes a file of its own.
        spec = {
            "executable": sys.executable,
            "arguments": ["-c", _WRITE, str(work / "input.txt")],
        }
        submitted, text = await _tool(client, "run", {"site": "here", "spec": spec, "wait_s": 1})
        assert "refusal" not in submitted, submitted
        operation_id = str(submitted["operation_id"])
        assert operation_id in text, text

        view = await _until(client, operation_id, FINAL)
        card = _card(view)
        assert view["state"] == "completed", view
        assert view["exit_code"] == 0, view
        assert view["site"] == "here", view
        assert view.get("last_known") is None, view
        assert card["operation_id"] == operation_id, card
        assert card["phase"] == "ended", card
        assert card["outcome"] == "succeeded", card
        assert card["job_id"] == view["native_id"], (card, view)
        assert view["result"]["logs"]["stdout"]["text"].strip() == (
            f"wrote {len(payload)} characters"
        ), view["result"]
        _, shown = await _tool(client, "describe", {"job": operation_id})
        assert operation_id in shown and "completed" in shown, shown

        # The file it wrote comes back.
        outputs = {item["name"]: item for item in view["outputs"]}
        assert "result.txt" in outputs, view["outputs"]
        back = tmp_path / "mine" / "result.txt"
        download, _ = await _tool(
            client,
            "files",
            {
                "site": "here",
                "op": "download",
                "path": outputs["result.txt"]["path"],
                "local_path": str(back),
            },
        )
        assert "refusal" not in download, download
        assert back.read_text(encoding="utf-8") == payload.upper()
        assert download["sha256"] == hashlib.sha256(back.read_bytes()).hexdigest(), download

        # A note is written, listed and read back.
        wrote, _ = await _tool(
            client,
            "files",
            {"site": "here", "op": "write", "path": "notes.txt", "content": "a note\n"},
        )
        assert "refusal" not in wrote, wrote
        entries, _ = await _tool(client, "files_read", {"site": "here", "op": "list", "path": "."})
        assert "notes.txt" in json.dumps(entries), entries
        read, _ = await _tool(
            client, "files_read", {"site": "here", "op": "read", "path": "notes.txt"}
        )
        assert read.get("text") == "a note\n", read

        # A read names this machine; a command runs where the site's files are.
        named, _ = await _tool(client, "exec_read", {"site": "here", "command": ["hostname"]})
        assert named.get("exit_code") == 0, named
        assert (
            named["stdout"].strip().split(".")[0].lower()
            == socket.gethostname().split(".")[0].lower()
        ), named
        ran, text = await _tool(
            client,
            "exec",
            {
                "site": "here",
                "command": [sys.executable, "-c", "import os; print(os.getcwd())"],
            },
        )
        assert ran.get("exit_code") == 0 and ran.get("timed_out") is False, ran
        assert Path(ran["stdout"].strip()).resolve() == work.resolve(), ran
        assert "[exit 0]" in text, text
        # echo is a cmd builtin on Windows, no program: it runs there as on POSIX.
        said, _ = await _tool(
            client, "exec", {"site": "here", "command": ["echo", "a & b", "50%", "(x)"]}
        )
        assert said.get("exit_code") == 0, said
        assert said["stdout"].strip() == "a & b 50% (x)", said

        # A long job is cancelled, and its process is really gone.
        marker = tmp_path / "mine" / "long.pid"
        long_spec = {"executable": sys.executable, "arguments": ["-c", _LONG, str(marker)]}
        started, _ = await _tool(client, "run", {"site": "here", "spec": long_spec, "wait_s": 1})
        assert "refusal" not in started, started
        long_id = str(started["operation_id"])
        running = await _until(client, long_id, ("running",))
        assert _card(running)["phase"] == "running", running
        deadline = time.monotonic() + 60
        while not marker.is_file() or not marker.read_text(encoding="utf-8").strip():
            assert time.monotonic() < deadline, "the long job never started"
            await asyncio.sleep(0.2)
        pid = int(marker.read_text(encoding="utf-8"))
        assert _alive(pid)

        cancelled, _ = await _tool(client, "cancel", {"operation": long_id})
        assert "refusal" not in cancelled, cancelled
        ended = await _until(client, long_id, FINAL)
        assert ended["state"] == "cancelled", ended
        assert _card(ended)["outcome"] == "cancelled", ended
        assert _card(ended)["phase"] == "ended", ended
        deadline = time.monotonic() + 30
        while _alive(pid):
            assert time.monotonic() < deadline, f"process {pid} still runs after cancel"
            await asyncio.sleep(0.5)
        result = cast(dict[str, Any], ended.get("result") or {})
        logs = cast(dict[str, Any], result.get("logs") or {})
        stdout = cast(dict[str, Any], logs.get("stdout") or {})
        assert "never" not in str(stdout.get("text") or ""), stdout
