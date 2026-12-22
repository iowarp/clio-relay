"""What adapters return: job handles and states, exec results, endpoints, file access."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal, Protocol, cast, runtime_checkable

from pydantic import BaseModel, Field, computed_field

from clio_relay.jobs.spec import PortProtocol
from clio_relay.links import LinkPath


def utc_now() -> datetime:
    """Return an aware UTC timestamp."""
    return datetime.now(UTC)


class JobState(StrEnum):
    """The lifecycle of a job, as the conformance kit checks it."""

    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def final(self) -> bool:
        """Return whether the job can change state again."""
        return self in (JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED)


class JobHandle(BaseModel):
    """What an adapter needs to find a job again, from any relay process.

    ``data`` belongs to the adapter and must be JSON. Relay keeps the handle in
    the operation record, so a restarted relay can poll and cancel the job.
    """

    adapter: str
    native_id: str | None = None
    data: dict[str, Any] = Field(default_factory=dict[str, Any])

    def native_ids(self) -> list[str]:
        """The job's native id, and those of the site handles it wraps under ``data.remote``."""
        found = [self.native_id] if self.native_id else []
        data = self.data
        while isinstance(remote := data.get("remote"), dict):
            wrapped = cast(dict[str, Any], remote)
            native = wrapped.get("native_id")
            if isinstance(native, str) and native and native not in found:
                found.append(native)
            inner = wrapped.get("data")
            data = cast(dict[str, Any], inner) if isinstance(inner, dict) else {}
        return found


VIEW_METADATA = "view"
"""The ``OutputRef.metadata`` key for an output's view descriptor (RL40, RL44)."""

PROVENANCE_METADATA = "provenance"
"""The ``OutputRef.metadata`` key for an output's provenance (RL40)."""


class OutputRef(BaseModel):
    """A file a job produced.

    ``metadata`` is JSON the adapter or package attaches, and relay passes it on
    unchanged. Two keys have a set meaning. ``view`` is the output's view
    descriptor: the path or path pattern, the format, the ParaView reader and
    that reader's configuration, and whether the output is still being written.
    ``provenance`` is the package version and hash and the digests of its inputs.
    """

    name: str
    path: str
    size: int | None = None
    metadata: dict[str, Any] = Field(default_factory=dict[str, Any])


class JobProgress(BaseModel):
    """The latest step a running job reported (RL40 progress, RL43).

    Relay keeps it in the operation's ``result["progress"]``, names it in the
    task's status message, and returns it with the operation. ``outputs`` are
    what the step wrote, each with its view descriptor in ``metadata["view"]``.
    ``data`` belongs to the adapter or package and must be JSON.
    """

    step: int | None = None
    total: int | None = None
    message: str | None = None
    outputs: list[OutputRef] = Field(default_factory=list[OutputRef])
    data: dict[str, Any] = Field(default_factory=dict[str, Any])


class JobStatus(BaseModel):
    """One observation of a job."""

    state: JobState
    exit_code: int | None = None
    message: str | None = None
    native_state: str | None = Field(
        default=None,
        description=(
            "What the site's scheduler or backend itself calls the job, such as Slurm's CD; "
            "None when it said nothing"
        ),
    )
    jarvis_state: str | None = Field(
        default=None,
        description=(
            "For a JARVIS job: JARVIS's own execution state (failed for a check that "
            "exits 3), which can differ from the scheduler's native_state"
        ),
    )
    observed_at: datetime = Field(default_factory=utc_now)
    outputs: list[OutputRef] = Field(default_factory=list[OutputRef])
    progress: JobProgress | None = None
    control: dict[str, Any] | None = Field(
        default=None,
        description=(
            "How a cancel or stop went, as the adapter's scheduler reports it: for a JARVIS "
            "job, the execution record's cancel_request, stop_request and termination"
        ),
    )
    queue: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Where a pending job stands, as JARVIS reports it (jarvis.scheduler.queue.v1): "
            "its partition, the reason it waits, the estimated start, and the other "
            "partitions with whether the job fits there now"
        ),
    )
    issues: list[dict[str, Any]] = Field(
        default_factory=list[dict[str, Any]],
        description=(
            "JARVIS's typed issues (jarvis.issue.v1) on the execution, such as an "
            "mpi_network issue naming the resource graph field to change"
        ),
    )
    site_facts: dict[str, Any] | None = Field(
        default=None,
        description=(
            "JARVIS's metadata.site_facts on the execution (jarvis.site-facts.v1), untouched: "
            "the advisory site_fact_uncertain questions the run went ahead with"
        ),
    )
    service_error: dict[str, Any] | None = Field(
        default=None,
        description=(
            "For a service: a refusal's wire form saying why relay cannot bring it to the "
            "desktop, such as host_key_unverified. The job itself runs on"
        ),
    )
    outcomes: dict[str, Any] | None = Field(
        default=None,
        description=(
            "JARVIS's metadata.outcomes on the execution (jarvis.execution.outcomes.v1), "
            "untouched: the application's result and each background service's result, "
            "separately, so a service that crashed while the application finished says so"
        ),
    )
    phase_timings: dict[str, Any] | None = Field(
        default=None,
        description=(
            "JARVIS's metadata.phase_timings on the execution when reported by the package "
            "or runtime (per-phase seconds such as setup, solve, io)"
        ),
    )
    started_at: datetime | None = Field(
        default=None,
        description=(
            "When the scheduler started the job, as its scheduler or JARVIS reports it; "
            "None while it waits or when the scheduler does not say"
        ),
    )
    ended_at: datetime | None = Field(
        default=None,
        description=(
            "When the job ended, from evidence on the site (scheduler, JARVIS, or "
            "supervisor records), not when relay observed it"
        ),
    )
    bound_ended_at: datetime | None = Field(
        default=None,
        description=(
            "For a service bound to a job (lifetime.bound_to): when that job ended. The "
            "service stays up after it, so a view can show the job's last output"
        ),
    )
    components: list[dict[str, Any]] = Field(
        default_factory=list[dict[str, Any]],
        description=(
            "For a JARVIS job: each package's latest state as JARVIS records it "
            "(components.jsonl, jarvis.job.v1): component, package, state (waiting, "
            "starting, running, done, failed or cancelled), hosts, at and reason"
        ),
    )
    scheduler_end: dict[str, Any] | None = Field(
        default=None,
        description=(
            "How the scheduler itself says the job ended, in JARVIS's "
            "jarvis.scheduler.end.v1 shape: provider, native_id, native_state and "
            "native_reason (the scheduler's own codes, such as Slurm's TO and TimeLimit), "
            "cause (time_limit, cancelled, out_of_memory, node_failure, preempted, "
            "deadline, boot_failure, or None), said (the scheduler's or PSI/J's text) "
            "and basis (queue, accounting, absent). None while it runs or when unknown"
        ),
    )
    end_request: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Relay's own request to end the job, when the adapter or service hook sent "
            "one: at (when) and why"
        ),
    )

    def put_states(self, result: dict[str, Any]) -> None:
        """Write ``native_state`` and, for a JARVIS job, ``jarvis_state`` into a result."""
        result["native_state"] = self.native_state
        if self.jarvis_state is None:
            result.pop("jarvis_state", None)
        else:
            result["jarvis_state"] = self.jarvis_state


class ExecResult(BaseModel):
    """Bounded output of one short command."""

    argv: list[str]
    exit_code: int | None
    stdout: str
    stderr: str
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    timed_out: bool = False
    duration_s: float


STALL_S = 30.0
"""Seconds without output before a command with no time limit is reported quiet."""

StallReport = Callable[[float, float], Awaitable[None]]
"""Called while a command is quiet, with the seconds since its last output and
the seconds until the next check. The command keeps running; the person may
cancel the call."""


class EndpointPort(BaseModel):
    """One reachable port of a service."""

    name: str
    protocol: PortProtocol
    host: str
    port: int
    url: str | None = None

    @computed_field
    @property
    def address(self) -> str:
        """``host:port`` as one string, the form to hand to a client (IPv6 in brackets)."""
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{host}:{self.port}"


class Endpoint(BaseModel):
    """Where a running service can be reached (RL19 to RL23)."""

    service: str
    ports: list[EndpointPort] = Field(default_factory=list[EndpointPort])
    durable: bool = True
    connect_command: str | None = None
    note: str | None = None
    link: LinkPath | None = Field(
        default=None,
        description="Which protocol carries the desktop ports, and any fallback it is on",
    )
    rebinds: int = Field(
        default=0, ge=0, description="How many times relay bound the desktop ports again"
    )
    relaunches: int = Field(
        default=0,
        ge=0,
        description="How many times the service's program was started again within its job",
    )


FileKind = Literal["file", "dir", "broken_link", "unreadable", "other"]


class FileEntry(BaseModel):
    """One entry of a directory listing."""

    path: str
    kind: FileKind
    size: int | None = None
    modified: datetime | None = None
    mtime_ns: int | None = None


@runtime_checkable
class FileAccess(Protocol):
    """File operations on one site, under the rules in ``clio_relay.jobs.file_rules``."""

    async def list(self, path: str) -> list[FileEntry]:
        """List a directory."""
        ...

    async def stat(self, path: str) -> FileEntry:
        """Describe one path. Refuses with ``path_not_found``."""
        ...

    async def read(self, path: str, *, offset: int = 0, limit: int | None = None) -> bytes:
        """Read bytes from a file. A dropped download resumes at ``offset``."""
        ...

    async def write(
        self,
        path: str,
        data: bytes,
        *,
        overwrite: bool = False,
        offset: int = 0,
        final: bool = True,
    ) -> FileEntry:
        """Write a file. Refuses with ``path_exists`` unless ``overwrite``.

        With ``offset == 0`` and ``final`` the write is whole. Otherwise it is
        one chunk of an upload into ``<path>.relay-part``, which the chunk
        with ``final`` moves into place; a chunk returns the part's entry.
        """
        ...

    async def delete(self, path: str, *, recursive: bool = False) -> None:
        """Delete a file, a symlink or a directory (``recursive`` if not empty)."""
        ...

    async def stage(self, data: bytes) -> str:
        """Put bytes into the site's content store and return their SHA-256 (RL16)."""
        ...

    async def has(self, digest: str) -> bool:
        """Return whether the site's content store holds ``digest``."""
        ...
