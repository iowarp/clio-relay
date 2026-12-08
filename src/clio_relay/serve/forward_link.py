"""A forward's link, read from its log as it grows (D5).

The forward's watcher reads it on every pass and tells ``on_link`` the moment the
state, its start or its gap changes, so a viewer sees a drop at once rather than
at the next look.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from clio_relay.links import (
    DEFAULT_WAIT_S,
    LinkEvent,
    LinkPath,
    LinkProtocol,
    LinkState,
    PathReader,
)

if TYPE_CHECKING:
    from clio_relay.serve.plan import ServePlan


def now() -> str:
    """Return the time now, as a link's ``since`` says it."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def reader_for(plan: ServePlan) -> PathReader:
    """Return a reader for the protocol ``plan``'s forward runs."""
    rendezvous = plan.rendezvous
    if plan.mode == "ssh":
        protocol: LinkProtocol = "ssh"
    else:
        protocol = "xtcp" if rendezvous is not None and rendezvous.direct else "stcp"
    wait_s = rendezvous.direct_wait_s if rendezvous is not None else DEFAULT_WAIT_S
    return PathReader(protocol, wait_s=wait_s)


class LinkLog:
    """A forward's log, fed to its link's reader a whole line at a time."""

    def __init__(self, log_path: Path, new_reader: Callable[[], PathReader]) -> None:
        self.log_path = log_path
        self.new_reader = new_reader
        self._reader: PathReader | None = None
        self._read_to = 0
        self._tail = b""
        self._state: LinkState | None = None
        self._since: str | None = None
        self._reported: tuple[LinkState, str | None, LinkEvent | None] | None = None

    def path(self, *, failed: bool, serving: bool, held: bool) -> LinkPath:
        """Return the link's path, given how the forward itself stands.

        A forward that held its ports and lost them (its process is starting
        again) is ``reconnecting``. ``since`` is when the state began, as the log
        says, or else when relay first saw it.
        """
        state: LinkState = "down" if failed else "up" if serving else "starting"
        if state == "starting" and held:
            state = "reconnecting"
        path = self._read().path(state)
        if path.state != self._state:
            self._state = path.state
            self._since = path.since or now()
        return path.model_copy(update={"since": path.since or self._since})

    def push(
        self, path: LinkPath, on_link: Callable[[LinkPath], None], log: Callable[[str], None]
    ) -> None:
        """Tell ``on_link`` about ``path`` when its state, start or gap has changed.

        A listener that fails is told again on the watcher's next pass.
        """
        key = (path.state, path.since, path.event)
        if key == self._reported:
            return
        try:
            on_link(path)
        except Exception as exc:  # the watcher keeps the port whatever a listener does
            log(f"could not report the link's state yet: {exc}")
            return
        self._reported = key

    def _read(self) -> PathReader:
        """Feed the log's new whole lines to the reader; start over if it shrank."""
        try:
            size = self.log_path.stat().st_size
        except OSError:
            size = 0
        if self._reader is None or size < self._read_to:
            self._reader = self.new_reader()
            self._read_to, self._tail = 0, b""
        if size > self._read_to:
            try:
                with self.log_path.open("rb") as handle:
                    handle.seek(self._read_to)
                    data = handle.read(size - self._read_to)
            except OSError:
                data = b""
            self._read_to += len(data)
            *whole, self._tail = (self._tail + data).split(b"\n")
            for line in whole:
                self._reader.feed(line.decode("utf-8", errors="replace").rstrip("\r"))
        return self._reader
