"""The worker's children on the login node: none of them may take the worker down.

Placement starts the worker's ``site-serve`` through ``clio_light``
(:mod:`clio_relay.login_load`). Where the host's user manager takes a scope,
that scope caps memory for site-serve, its frpc and every shell it starts for
relay's calls, so several JARVIS plans at once can reach the cap. The kernel
then kills one process in the scope, and before this module it could kill
site-serve, which ended the link for every conversation. Three rules hold
instead, on every link (``ssh``, ``stcp``, ``xtcp``) since they are about the
login node, not the way to it:

- Each child shell raises its own ``oom_score_adj`` to the most, so an out of
  memory kill, in the scope or on the whole host, takes a child first, never
  site-serve or frpc. Where ``/proc`` has no such file the line does nothing.
- A call whose process the kernel killed for memory says so in the worker's own
  words (:func:`killed_for_memory`), read from the cap's ``memory.events``.
- Calls queue rather than fail (:class:`Children`): with a shared cap, a new
  child starts only when the memory the cap leaves holds one more of the largest
  child measured so far. Until one has been measured, they run one at a time.
  Without a shared cap (``ulimit`` limits each process on its own) nothing queues.

The cap itself stays the site's ``login_limits``.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import sys
import time
from collections.abc import AsyncGenerator
from pathlib import Path

OOM_FIRST = "{ echo 1000 > /proc/self/oom_score_adj; } 2>/dev/null\n"
"""Shell text that makes the shell and all it starts the kernel's first choice to kill."""
GROWING_S = 15.0
"""How long a new child is counted as still growing toward the largest child's size."""
POLL_S = 1.0
"""How often a queued call looks at the memory again."""
CGROUP_ROOT = Path("/sys/fs/cgroup")
_KILLED_RC = re.compile(rb"^@@rc (?:137|-9)\s*$", re.MULTILINE)


def _number(path: Path) -> int | None:
    try:
        text = path.read_text(encoding="ascii").strip()
    except OSError:
        return None
    return int(text) if text.isdigit() else None


def memory_cap(proc_cgroup: Path = Path("/proc/self/cgroup")) -> Path | None:
    """The cgroup (v2) whose ``memory.max`` caps this process, or None without one."""
    try:
        lines = proc_cgroup.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        hierarchy, _, rest = line.partition(":")
        controllers, _, path = rest.partition(":")
        if hierarchy != "0" or controllers:
            continue
        node = CGROUP_ROOT / path.strip().lstrip("/")
        while node != CGROUP_ROOT and CGROUP_ROOT in node.parents:
            if _number(node / "memory.max") is not None:
                return node
            node = node.parent
    return None


def oom_kills(cap: Path | None) -> int:
    """How many processes the kernel has killed for memory under ``cap``."""
    if cap is None:
        return 0
    try:
        text = (cap / "memory.events").read_text(encoding="ascii")
    except OSError:
        return 0
    for line in text.splitlines():
        name, _, value = line.partition(" ")
        if name == "oom_kill" and value.strip().isdigit():
            return int(value)
    return 0


def largest_child() -> int | None:
    """The largest resident size, in bytes, of any child that has ended, or None."""
    if sys.platform == "win32":
        return None
    import resource

    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if peak <= 0:
        return None
    return peak if sys.platform == "darwin" else peak * 1024


def cap_mb(cap: Path | None) -> int | None:
    """The cap's ``memory.max`` in MiB."""
    limit = None if cap is None else _number(cap / "memory.max")
    return None if limit is None else limit // (1024 * 1024)


def killed_signature(exit_code: int | None, remote_exit: bool, stdout: bytes) -> bool:
    """Whether a call shows a process killed by SIGKILL: its shell, or a step it reported."""
    if exit_code in (-9, 137) or not remote_exit:
        return True
    return _KILLED_RC.search(stdout) is not None


def killed_for_memory(what: str, who: str, cap: Path | None) -> str:
    """The worker's words for a call whose process the kernel killed for memory."""
    size = cap_mb(cap)
    limit = f"cap {size}M" if size is not None else "its cap"
    return (
        f"{what} on {who} was killed for memory on the login node ({limit}, the site's "
        "login_limits.memory_mb): the kernel stopped this call's largest process to keep "
        "the worker's calls within it. The worker is still running. Call again: calls "
        "there now start only when the memory left holds them"
    )


class Children:
    """Admit the worker's child shells while the memory cap leaves room (see the module)."""

    def __init__(self, cap: Path | None) -> None:
        self.cap = cap
        self._started: dict[int, float] = {}
        self._next = 0
        self._changed: asyncio.Event | None = None

    def _room(self) -> bool:
        if not self._started or self.cap is None:
            return True
        largest = largest_child()
        limit = _number(self.cap / "memory.max")
        current = _number(self.cap / "memory.current")
        if limit is None or current is None:
            return True
        if largest is None:
            return False
        now = time.monotonic()
        growing = sum(1 for at in self._started.values() if now - at < GROWING_S)
        return current + largest * (growing + 1) <= limit

    @contextlib.asynccontextmanager
    async def admitted(self) -> AsyncGenerator[None]:
        """Wait until one more child fits, and count it while it runs."""
        if self._changed is None:
            self._changed = asyncio.Event()
        while not self._room():
            self._changed.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._changed.wait(), POLL_S)
        key = self._next
        self._next += 1
        self._started[key] = time.monotonic()
        try:
            yield
        finally:
            del self._started[key]
            self._changed.set()
