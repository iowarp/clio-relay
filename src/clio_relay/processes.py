"""What the operating system says about a process id, for every part of relay.

Relay asks four things of a pid, and this module is the one place that asks:

* :func:`read`: a fresh read of one pid. It is running, gone, or unknown with
  a plain reason, with its command line and parent when they can be read.
* :func:`snapshot`: the whole process table at once, or a typed reason it
  could not be read (:data:`SNAPSHOT_SKIP_OSERROR` and the rest), so a table
  that could not be read never looks like an empty one.
* :func:`classify` and :func:`match`: whether a pid runs relay's own process,
  judged by its command line.
* :func:`terminate`: stop a pid only if it still runs relay's process.

Two rules hold everywhere. A command line relay cannot read makes the answer
``unknown``, never ``ours``: relay never kills on a program's name alone. And a
kill reads the pid again first, while holding the process (a handle on Windows,
a pidfd on Linux), so a pid the system reused for another program is never hit.

On Windows, running and gone come from the process handle (``OpenProcess`` and
``GetExitCodeProcess``) and the command line from one bounded
``Get-CimInstance`` call. That call fails for a process of another identity or
outside relay's sandbox; the answer is then unknown, with the reason.

:class:`ChildTree` stops a child relay started together with every process it
started: its process group on POSIX, a job object on Windows.
"""

from __future__ import annotations

import contextlib
import functools
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, cast

State = Literal["running", "gone", "unknown"]
Match = Literal["ours", "other", "gone", "unknown"]
Stop = Literal["stopped", "gone", "other", "unknown", "failed"]

READ_TIMEOUT_S: Final = 15.0
"""How long one pid's command-line read may take on Windows before it is unknown."""
SNAPSHOT_TIMEOUT_S: Final = 5.0
"""How long the whole-table read may take; a host slower than this counts as unavailable."""
STOP_WAIT_S: Final = 5.0

SNAPSHOT_SKIP_OSERROR: Final = "snapshot_unavailable:oserror"
SNAPSHOT_SKIP_TIMEOUT: Final = "snapshot_unavailable:timeout"
SNAPSHOT_SKIP_EXIT_STATUS: Final = "snapshot_unavailable:exit_status"
SNAPSHOT_SKIP_MALFORMED_OUTPUT: Final = "snapshot_unavailable:malformed_output"

CREATE_NO_WINDOW: Final = 0x08000000
SYNCHRONIZE: Final = 0x00100000
PROCESS_TERMINATE: Final = 0x0001
PROCESS_SET_QUOTA: Final = 0x0100
PROCESS_QUERY_LIMITED_INFORMATION: Final = 0x1000
_ERROR_INVALID_PARAMETER = 87
_STILL_ACTIVE = 259
_CIM_GONE = 3


@dataclass(frozen=True)
class ProcessRead:
    """One fresh read of one pid.

    ``cmdline`` is ``None`` when the system would not say, and ``reason`` then
    says why; ``parent_pid`` is ``None`` when it is not known, never a made-up
    ``0``. ``image`` is the program's path on Windows, for messages only.
    """

    pid: int
    state: State
    cmdline: str | None = None
    parent_pid: int | None = None
    image: str | None = None
    reason: str = ""


@dataclass(frozen=True)
class ProcessRecord:
    """One process-table row: the pid, its parent when known, and its command line."""

    pid: int
    parent_pid: int | None
    cmdline: str


@dataclass(frozen=True)
class ProcessSnapshot:
    """One whole-table read: its rows, or why it could not be read.

    ``skipped_reason`` is ``None`` for a real read, even one that found nothing.
    """

    records: tuple[ProcessRecord, ...]
    skipped_reason: str | None = None


ProcessSnapshotProvider = Callable[[], ProcessSnapshot]
SingleProcessLookup = Callable[[int], "ProcessRecord | None"]


def read(pid: int, *, command_line: bool = True) -> ProcessRead:
    """Read ``pid`` now. ``command_line=False`` skips the command line, which is slow on Windows."""
    if pid <= 0:
        return ProcessRead(pid, "gone")
    if sys.platform == "win32":
        handle, failed = _open(pid, PROCESS_QUERY_LIMITED_INFORMATION)
        if handle is None:
            return failed
        try:
            return _read_held(pid, handle, command_line)
        finally:
            kernel32().CloseHandle(handle)
    return _read_posix(pid, command_line)


def alive(pid: object) -> bool:
    """Whether ``pid`` may still run: a pid relay cannot see into counts as alive."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    return read(pid, command_line=False).state != "gone"


def lookup(pid: int) -> ProcessRecord | None:
    """Return ``pid``'s row read fresh, or ``None`` when it is gone or cannot be read."""
    found = read(pid)
    if found.state != "running" or found.cmdline is None:
        return None
    return ProcessRecord(pid=pid, parent_pid=found.parent_pid, cmdline=found.cmdline)


def classify(pid: int, ours: Callable[[str], bool]) -> tuple[Match, str]:
    """Whether ``pid`` runs relay's process (``ours`` judges its command line), and why not."""
    return _verdict(read(pid), ours)


def match(pid: int, *markers: str) -> tuple[Match, str]:
    """:func:`classify` with every one of ``markers`` required in the command line."""
    return classify(pid, lambda line: all(marker in line for marker in markers))


def terminate(
    pid: int,
    ours: Callable[[str], bool],
    *,
    tree: bool = False,
    grace_s: float | None = None,
) -> tuple[Stop, str]:
    """Stop ``pid`` if it still runs relay's process; return what happened and why.

    The pid is read again while relay holds the process, so a pid reused by
    another program is reported ``other`` and left alone. ``tree`` stops what it
    started too: its process group on POSIX when it leads one, its tree on
    Windows. On POSIX a ``grace_s`` sends SIGKILL to a process that outlives
    SIGTERM that long; Windows always stops at once.
    """
    if sys.platform == "win32":
        return _terminate_windows(pid, ours, tree)
    return _terminate_posix(pid, ours, tree, grace_s)


def kill(pid: int, *, tree: bool = False) -> str | None:
    """Stop ``pid`` now, without reading it; return why that failed, or None.

    Only for a pid the caller verified a moment ago, or a child it still holds.
    Anything else goes through :func:`terminate`.
    """
    if sys.platform == "win32":
        if tree:
            return _taskkill_tree(pid)
        handle, failed = _open(pid, PROCESS_TERMINATE)
        if handle is None:
            return None if failed.state == "gone" else failed.reason
        try:
            if not kernel32().TerminateProcess(handle, 1) and _active(handle):
                return f"process {pid} could not be stopped"
        finally:
            kernel32().CloseHandle(handle)
        return None
    return _send(pid, None, signal.SIGTERM, tree)


def snapshot() -> ProcessSnapshot:
    """Read the whole process table once; never raises."""
    if sys.platform == "win32":
        return _windows_snapshot()
    return _posix_snapshot()


default_process_snapshot = snapshot
default_single_process_lookup = lookup


class ChildTree:
    """A child relay started, and every process it starts, stopped as one.

    POSIX: the child leads its own session (start it with ``start_new_session``)
    and the tree is its process group. Windows: the child joins a job object;
    a child that cannot join one is stopped with ``taskkill /T``. The caller
    holds the child (a ``Popen``), so its pid cannot be reused meanwhile.
    """

    def __init__(self, pid: int) -> None:
        self.pid = pid
        self._job: int | None = _new_job(pid) if sys.platform == "win32" else None

    def stop(self) -> str | None:
        """Stop the whole tree; return why it could not be stopped, or None."""
        if sys.platform == "win32":
            if self._job is not None and kernel32().TerminateJobObject(self._job, 1):
                return None
            return _taskkill_tree(self.pid)
        return _send(self.pid, None, signal.SIGTERM, True)

    def close(self) -> None:
        """Let go of the job; the processes in it keep running."""
        if sys.platform == "win32" and self._job is not None:
            kernel32().CloseHandle(self._job)
        self._job = None


def _verdict(found: ProcessRead, ours: Callable[[str], bool]) -> tuple[Match, str]:
    if found.state == "gone":
        return "gone", ""
    if found.state == "unknown":
        return "unknown", found.reason
    if found.cmdline is None:
        why = f": {found.reason}" if found.reason else ""
        return "unknown", (
            f"process {found.pid} is running, but its command line cannot be read{why}"
        )
    return ("ours", "") if ours(found.cmdline) else ("other", "")


def _read_posix(pid: int, command_line: bool) -> ProcessRead:
    if sys.platform == "win32":
        raise OSError("not on Windows")
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return ProcessRead(pid, "gone")
    except PermissionError:
        return ProcessRead(
            pid,
            "unknown",
            reason=f"process {pid} belongs to another user; "
            "it cannot be confirmed or stopped from here",
        )
    except OSError as exc:
        return ProcessRead(pid, "unknown", reason=f"process {pid} cannot be checked: {exc}")
    stat = _proc_stat(Path("/proc") / str(pid))
    if stat is not None and stat[1]:
        return ProcessRead(pid, "gone")
    parent = stat[0] if stat is not None else None
    if not command_line:
        return ProcessRead(pid, "running", parent_pid=parent)
    if Path("/proc/self").exists():
        try:
            raw = (Path("/proc") / str(pid) / "cmdline").read_bytes()
        except OSError as exc:
            return ProcessRead(pid, "running", parent_pid=parent, reason=str(exc))
        return ProcessRead(pid, "running", _cmdline(raw), parent)
    return _read_ps(pid)


def _read_ps(pid: int) -> ProcessRead:
    """Read a pid through ``ps``, where there is no ``/proc`` (macOS)."""
    try:
        result = subprocess.run(
            ["ps", "-o", "ppid=,command=", "-p", str(pid)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=READ_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return ProcessRead(pid, "running", reason=f"ps could not run: {exc}")
    parent, _, line = result.stdout.strip().partition(" ")
    if result.returncode != 0 or not line:
        return ProcessRead(pid, "gone") if result.returncode == 1 else ProcessRead(pid, "running")
    return ProcessRead(pid, "running", line.strip(), int(parent) if parent.isdigit() else None)


def _proc_stat(proc: Path) -> tuple[int | None, bool] | None:
    """Return a ``/proc/<pid>`` entry's parent and whether it is a zombie, or None."""
    try:
        text = (proc / "stat").read_text(encoding="utf-8")
    except OSError:
        return None
    fields = text[text.rfind(")") + 2 :].split()
    if not fields:
        return None
    parent = int(fields[1]) if len(fields) > 1 and fields[1].isdigit() else None
    return parent, fields[0] == "Z"


def _cmdline(raw: bytes) -> str:
    return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()


def _posix_snapshot(proc_root: Path | None = None) -> ProcessSnapshot:
    """Read every ``/proc`` entry; an entry that vanishes mid-read is skipped."""
    root = proc_root if proc_root is not None else Path("/proc")
    try:
        entries = list(root.iterdir())
    except OSError:
        return ProcessSnapshot(records=(), skipped_reason=SNAPSHOT_SKIP_OSERROR)
    records: list[ProcessRecord] = []
    for proc in entries:
        if not proc.name.isdigit():
            continue
        stat = _proc_stat(proc)
        if stat is None:
            continue
        try:
            raw = (proc / "cmdline").read_bytes()
        except OSError:
            continue
        records.append(ProcessRecord(pid=int(proc.name), parent_pid=stat[0], cmdline=_cmdline(raw)))
    return ProcessSnapshot(records=tuple(records))


def _int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _powershell(command: str, timeout_s: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-Command", command],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout_s,
        creationflags=CREATE_NO_WINDOW if sys.platform == "win32" else 0,
        check=False,
    )


def _windows_snapshot() -> ProcessSnapshot:
    """Read the whole table through one bounded ``Get-CimInstance``; each failure is typed."""
    command = (
        "@(Get-CimInstance Win32_Process | "
        "Select-Object ProcessId,ParentProcessId,CommandLine) | ConvertTo-Json -Compress"
    )
    try:
        result = _powershell(command, SNAPSHOT_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return ProcessSnapshot(records=(), skipped_reason=SNAPSHOT_SKIP_TIMEOUT)
    except OSError:
        return ProcessSnapshot(records=(), skipped_reason=SNAPSHOT_SKIP_OSERROR)
    if result.returncode != 0:
        return ProcessSnapshot(records=(), skipped_reason=SNAPSHOT_SKIP_EXIT_STATUS)
    try:
        loaded = cast(object, json.loads(result.stdout))
    except json.JSONDecodeError:
        return ProcessSnapshot(records=(), skipped_reason=SNAPSHOT_SKIP_MALFORMED_OUTPUT)
    items = cast("list[object]", loaded) if isinstance(loaded, list) else [loaded]
    records: list[ProcessRecord] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        row = cast("dict[str, object]", item)
        pid = _int(row.get("ProcessId"))
        if pid is None or pid <= 0:
            continue
        line = row.get("CommandLine")
        records.append(
            ProcessRecord(
                pid=pid,
                parent_pid=_int(row.get("ParentProcessId")),
                cmdline=line if isinstance(line, str) else "",
            )
        )
    return ProcessSnapshot(records=tuple(records))


@functools.cache
def kernel32() -> Any:
    """The Windows ``kernel32`` functions relay calls, with their argument types set."""
    if sys.platform != "win32":
        raise OSError("kernel32 exists only on Windows")
    import ctypes
    from ctypes import wintypes

    library: Any = ctypes.WinDLL("kernel32", use_last_error=True)
    handle, dword, boolean = wintypes.HANDLE, wintypes.DWORD, wintypes.BOOL
    signatures: dict[str, tuple[Any, list[Any]]] = {
        "OpenProcess": (handle, [dword, boolean, dword]),
        "GetExitCodeProcess": (boolean, [handle, ctypes.POINTER(dword)]),
        "QueryFullProcessImageNameW": (
            boolean,
            [handle, dword, wintypes.LPWSTR, ctypes.POINTER(dword)],
        ),
        "TerminateProcess": (boolean, [handle, wintypes.UINT]),
        "WaitForSingleObject": (dword, [handle, dword]),
        "CloseHandle": (boolean, [handle]),
        "GetCurrentProcess": (handle, []),
        "IsProcessInJob": (boolean, [handle, handle, ctypes.POINTER(boolean)]),
        "CreateJobObjectW": (handle, [ctypes.c_void_p, wintypes.LPCWSTR]),
        "AssignProcessToJobObject": (boolean, [handle, handle]),
        "TerminateJobObject": (boolean, [handle, wintypes.UINT]),
    }
    for name, (restype, argtypes) in signatures.items():
        function = getattr(library, name)
        function.restype = restype
        function.argtypes = argtypes
    return library


def _open(pid: int, access: int) -> tuple[int | None, ProcessRead]:
    """Open ``pid`` on Windows; on failure, say whether it is gone or why it is unknown."""
    if sys.platform != "win32":
        raise OSError("process handles exist only on Windows")
    import ctypes

    handle = kernel32().OpenProcess(access, False, pid)
    if handle:
        return int(handle), ProcessRead(pid, "running")
    error = ctypes.get_last_error()
    if error == _ERROR_INVALID_PARAMETER:
        return None, ProcessRead(pid, "gone")
    return None, ProcessRead(
        pid,
        "unknown",
        reason=f"process {pid} cannot be opened (Windows error {error}); it may run as "
        "another user or outside this sandbox, so it cannot be confirmed or stopped from here",
    )


def _active(handle: int) -> bool:
    if sys.platform != "win32":
        return False
    import ctypes
    from ctypes import wintypes

    code = wintypes.DWORD()
    if not kernel32().GetExitCodeProcess(handle, ctypes.byref(code)):
        return True
    return code.value == _STILL_ACTIVE


def _image(handle: int) -> str | None:
    if sys.platform != "win32":
        return None
    import ctypes
    from ctypes import wintypes

    size = wintypes.DWORD(32768)
    buffer = ctypes.create_unicode_buffer(size.value)
    if not kernel32().QueryFullProcessImageNameW(handle, 0, buffer, ctypes.byref(size)):
        return None
    return buffer.value


def _read_held(pid: int, handle: int, command_line: bool) -> ProcessRead:
    """Read a Windows process relay holds open, so its pid cannot change meanwhile."""
    if not _active(handle):
        return ProcessRead(pid, "gone")
    image = _image(handle)
    if not command_line:
        return ProcessRead(pid, "running", image=image)
    line, parent, reason = _cim_command_line(pid)
    if line is None and reason == "" and not _active(handle):
        return ProcessRead(pid, "gone")
    return ProcessRead(pid, "running", line, parent, image, reason)


def _cim_command_line(pid: int) -> tuple[str | None, int | None, str]:
    """Return a Windows pid's command line and parent through one bounded CIM call, or why not."""
    command = (
        f"$p = Get-CimInstance Win32_Process -Filter 'ProcessId = {int(pid)}'; "
        f"if ($null -eq $p) {{ exit {_CIM_GONE} }}; "
        "[pscustomobject]@{ParentProcessId=$p.ParentProcessId; CommandLine=$p.CommandLine} "
        "| ConvertTo-Json -Compress"
    )
    try:
        result = _powershell(command, READ_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return None, None, f"Get-CimInstance did not answer in {READ_TIMEOUT_S:g} s"
    except OSError as exc:
        return None, None, f"Get-CimInstance could not run: {exc}"
    if result.returncode == _CIM_GONE:
        return None, None, ""
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip() or "no output"
        return None, None, f"Get-CimInstance exited {result.returncode}: {detail[:200]}"
    try:
        loaded = cast(object, json.loads(result.stdout))
    except json.JSONDecodeError:
        return None, None, "Get-CimInstance printed no record"
    if not isinstance(loaded, dict):
        return None, None, "Get-CimInstance printed no record"
    row = cast("dict[str, object]", loaded)
    line = row.get("CommandLine")
    parent = _int(row.get("ParentProcessId"))
    if not isinstance(line, str):
        return None, parent, "Windows does not show it; it may run as another user or elevated"
    return line, parent, ""


def _terminate_windows(pid: int, ours: Callable[[str], bool], tree: bool) -> tuple[Stop, str]:
    access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE | SYNCHRONIZE
    handle, failed = _open(pid, access)
    if handle is None:
        return ("gone" if failed.state == "gone" else "unknown"), failed.reason
    try:
        verdict, reason = _verdict(_read_held(pid, handle, True), ours)
        if verdict != "ours":
            return verdict, reason
        if tree:
            _taskkill_tree(pid)
        if not kernel32().TerminateProcess(handle, 1) and _active(handle):
            return "failed", f"process {pid} could not be stopped"
        kernel32().WaitForSingleObject(handle, int(STOP_WAIT_S * 1000))
    finally:
        kernel32().CloseHandle(handle)
    return "stopped", ""


def _taskkill_tree(pid: int) -> str | None:
    try:
        result = subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=STOP_WAIT_S * 3,
            creationflags=CREATE_NO_WINDOW if sys.platform == "win32" else 0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return f"taskkill could not run: {exc}"
    if result.returncode == 0 or read(pid, command_line=False).state == "gone":
        return None
    output = (result.stderr or result.stdout).strip()
    return f"taskkill exited {result.returncode}: {output or 'no output'}"


def _new_job(pid: int) -> int | None:
    """Put ``pid`` in a new job object, so the job stops everything it starts."""
    if sys.platform != "win32":
        return None
    library = kernel32()
    job = library.CreateJobObjectW(None, None)
    if not job:
        return None
    process = library.OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, False, pid)
    try:
        if process and library.AssignProcessToJobObject(job, process):
            return int(job)
    finally:
        if process:
            library.CloseHandle(process)
    library.CloseHandle(job)
    return None


@contextlib.contextmanager
def _pidfd(pid: int) -> Generator[int | None]:
    """Hold ``pid`` on Linux, so a signal sent through it never reaches a reused pid."""
    descriptor: int | None = None
    # Some Python builds (python-build-standalone among them) lack the pidfd calls.
    if (
        sys.platform == "linux"
        and hasattr(os, "pidfd_open")
        and hasattr(signal, "pidfd_send_signal")
    ):
        with contextlib.suppress(OSError):
            descriptor = os.pidfd_open(pid)
    try:
        yield descriptor
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _send(pid: int, descriptor: int | None, signum: int, tree: bool) -> str | None:
    """Signal ``pid`` (its group when ``tree`` and it leads one); return why that failed."""
    if sys.platform == "win32":
        raise OSError("POSIX signals only")
    try:
        if tree and os.getpgid(pid) == pid:
            os.killpg(pid, signum)
        elif descriptor is not None and sys.platform == "linux":
            signal.pidfd_send_signal(descriptor, signum)
        else:
            os.kill(pid, signum)
    except ProcessLookupError:
        return None
    except OSError as exc:
        return f"{signal.Signals(signum).name} failed: {exc}"
    return None


def _terminate_posix(
    pid: int, ours: Callable[[str], bool], tree: bool, grace_s: float | None
) -> tuple[Stop, str]:
    if sys.platform == "win32":
        raise OSError("not on Windows")
    with _pidfd(pid) as descriptor:
        verdict, reason = _verdict(read(pid), ours)
        if verdict != "ours":
            return verdict, reason
        failed = _send(pid, descriptor, signal.SIGTERM, tree)
        if failed is not None:
            return "failed", failed
        if grace_s is None:
            return "stopped", ""
        deadline = time.monotonic() + grace_s
        while time.monotonic() < deadline:
            if read(pid, command_line=False).state == "gone":
                return "stopped", ""
            time.sleep(0.05)
        if descriptor is None and _verdict(read(pid), ours)[0] != "ours":
            return "stopped", ""
        failed = _send(pid, descriptor, signal.SIGKILL, tree)
    return ("failed", failed) if failed is not None else ("stopped", "")
