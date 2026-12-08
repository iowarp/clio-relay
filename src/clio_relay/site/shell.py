"""How the site layer reaches a site's login node: a shell there, and a way to copy to it.

The site layer (:mod:`clio_relay.site.jobs`) runs every cluster action as a POSIX
``sh`` script on the login node and copies files into a directory there. That is
all it needs from an adapter. The ``ssh`` adapter's :class:`SiteShell` is its ssh
transport; the worker, which runs on the login node, uses :class:`LocalShell`.
"""

from __future__ import annotations

import asyncio
import shlex
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from clio_relay.adapters.ssh.process import (
    Completed,
    ends_with_marker,
    exit_marker,
    run_process,
)
from clio_relay.jobs.handles import StallReport
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.quoting import quoted
from clio_relay.site import children


class SiteShell(Protocol):
    """A shell on the site's login node."""

    @property
    def who(self) -> str:
        """The site, as a sentence about reaching it names it."""
        ...

    async def ssh(
        self,
        script: str,
        *,
        data: bytes | None = None,
        timeout_s: float | None,
        max_output_bytes: int | None = None,
        what: str = "the site",
        check_timeout: bool = True,
        hold_stdin: bool = False,
        on_stall: StallReport | None = None,
        retry: bool = True,
    ) -> Completed:
        """Run ``script`` with ``sh`` on the login node; refuse when it could not run.

        ``data`` goes on the script's standard input, which ``hold_stdin`` keeps
        open until it ends. ``retry`` says whether the script may run twice.
        """
        ...

    async def upload(self, sources: Sequence[Path], destination: str) -> None:
        """Copy files from where relay runs into a directory on the login node."""
        ...


class LocalShell:
    """The login node relay itself runs on: the worker's shell (:class:`SiteShell`).

    Its shells are the worker's children, kept from taking the worker down
    (:mod:`clio_relay.site.children`): the kernel kills them first for memory, a
    call so killed says so, and they queue while the memory cap has no room.
    """

    def __init__(self, who: str) -> None:
        self._who = who
        self._children = children.Children(children.memory_cap())

    @property
    def who(self) -> str:
        return self._who

    async def ssh(
        self,
        script: str,
        *,
        data: bytes | None = None,
        timeout_s: float | None,
        max_output_bytes: int | None = None,
        what: str = "the site",
        check_timeout: bool = True,
        hold_stdin: bool = False,
        on_stall: StallReport | None = None,
        retry: bool = True,
    ) -> Completed:
        # As over ssh: the script on stdin, or on the command line with data on stdin.
        marker = exit_marker()
        wrapped = ends_with_marker(children.OOM_FIRST + script, marker)
        if data is None and not hold_stdin:
            argv, stdin = ["sh", "-s"], ("{\n" + wrapped.rstrip("\n") + "\n}\n").encode()
        else:
            argv, stdin = ["sh", "-c", wrapped], data or b""
        cap = self._children.cap
        async with self._children.admitted():
            kills = children.oom_kills(cap)
            result = await run_process(
                argv,
                timeout_s=timeout_s,
                max_output_bytes=max_output_bytes,
                stdin=stdin,
                hold_stdin=hold_stdin,
                on_stall=on_stall,
                marker=marker,
            )
        if children.oom_kills(cap) > kills and children.killed_signature(
            result.exit_code, result.remote_exit, result.stdout
        ):
            said = children.killed_for_memory(what, self.who, cap)
            if hold_stdin:
                result.stderr += f"\nrelay: {said}\n".encode()
                return result
            raise Refusal(
                RefusalReason.LOGIN_LIMIT,
                said,
                memory_max_mb=children.cap_mb(cap),
                killed_for_memory=True,
            )
        if result.timed_out:
            if not check_timeout:
                return result
            raise Refusal(
                RefusalReason.TIMEOUT,
                f"{what} on {self.who} did not answer; relay will try again",
            )
        if not result.remote_exit:
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"{what} on {self.who} did not run to its end (exit {result.exit_code}): "
                f"{quoted(result.error_text(), 'no output')}",
                command=shlex.join(argv[:2]),
            )
        return result

    async def upload(self, sources: Sequence[Path], destination: str) -> None:
        def _copy() -> None:
            target = Path(destination).expanduser()
            target.mkdir(parents=True, exist_ok=True)
            for source in sources:
                shutil.copy2(source, target / source.name)

        try:
            await asyncio.to_thread(_copy)
        except OSError as exc:
            raise Refusal(
                RefusalReason.UNREACHABLE, f"copying to {destination} on {self.who} failed: {exc}"
            ) from exc
