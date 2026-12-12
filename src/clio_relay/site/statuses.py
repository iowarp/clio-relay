"""Reading a job's state on a site: the scheduler, Slurm accounting, a recorded end, detached."""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

from clio_relay.jobs.endings import accounted_end, queue_end, state_words
from clio_relay.jobs.handles import JobState, JobStatus, OutputRef
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.quoting import quoted
from clio_relay.site import scripts

if TYPE_CHECKING:
    from psij.executors.batch.batch_scheduler_executor import BatchSchedulerExecutor


def one(sections: dict[str, list[str]], key: str) -> str | None:
    values = [value.strip() for value in sections.get(key, []) if value.strip()]
    return values[0] if values else None


def _int(value: str | None) -> int | None:
    if value is None:
        return None
    with contextlib.suppress(ValueError):
        return int(value)
    return None


def _epoch(sections: dict[str, list[str]], key: str) -> datetime | None:
    ts = _int(one(sections, key))
    return datetime.fromtimestamp(ts, tz=UTC) if ts is not None and ts > 0 else None


def _iso_utc(value: str | None) -> datetime | None:
    if not value or value.lower() in {"unknown", "none", "n/a"}:
        return None
    with contextlib.suppress(ValueError):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


_ACCOUNTED_FAILURES = (
    "FAILED",
    "TIMEOUT",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "BOOT_FAIL",
    "DEADLINE",
    "PREEMPTED",
)


def accounted_status(lines: list[str], native_id: str | None = None) -> JobStatus | None:
    """Read Slurm accounting (``State|ExitCode[|End]``) for a job the queue has forgotten."""
    for line in lines:
        parts = line.strip().split("|")
        state = parts[0] if parts else ""
        code = parts[1] if len(parts) > 1 else ""
        ended_at = _iso_utc(parts[2]) if len(parts) > 2 else None
        if not state:
            continue
        native = state.split()[0]
        exit_code = _int(code.split(":", 1)[0]) if code else None
        end = accounted_end(native_id, state)
        if native == "COMPLETED":
            return JobStatus(
                state=JobState.COMPLETED if exit_code in (0, None) else JobState.FAILED,
                exit_code=exit_code,
                native_state=native,
                ended_at=ended_at,
                scheduler_end=end,
            )
        if native == "CANCELLED":
            return JobStatus(
                state=JobState.CANCELLED,
                exit_code=exit_code,
                native_state=native,
                ended_at=ended_at,
                scheduler_end=end,
            )
        if native in _ACCOUNTED_FAILURES:
            return JobStatus(
                state=JobState.FAILED,
                exit_code=exit_code,
                native_state=native,
                message=f"Slurm accounting says the job {state_words(native) or state.lower()}",
                ended_at=ended_at,
                scheduler_end=end,
            )
        return None
    return None


def stored_final(lines: list[str]) -> JobStatus:
    """Read the end the job directory recorded."""
    text = "\n".join(lines).strip()
    try:
        return JobStatus.model_validate_json(text)
    except ValueError:
        return JobStatus(state=JobState.FAILED, native_state="final", message=quoted(text) or None)


def detached_status(sections: dict[str, list[str]]) -> JobStatus:
    """Read a detached (supervised) job's state from its status sections."""
    exit_code = _int(one(sections, "exit"))
    cancelled = "cancel" in sections
    started_at = _epoch(sections, "start_mtime")
    ended_at = _epoch(sections, "ec_mtime")
    if exit_code is not None:
        if cancelled and exit_code != 0:
            return JobStatus(
                state=JobState.CANCELLED,
                exit_code=exit_code,
                native_state="exited",
                started_at=started_at,
                ended_at=ended_at,
            )
        state = JobState.COMPLETED if exit_code == 0 else JobState.FAILED
        return JobStatus(
            state=state,
            exit_code=exit_code,
            native_state="exited",
            started_at=started_at,
            ended_at=ended_at,
        )
    if "alive" in sections:
        if "started" in sections:
            return JobStatus(state=JobState.RUNNING, native_state="running", started_at=started_at)
        return JobStatus(state=JobState.QUEUED, native_state="starting")
    if cancelled:
        return JobStatus(state=JobState.CANCELLED, native_state="gone", started_at=started_at)
    return JobStatus(
        state=JobState.FAILED,
        native_state="lost",
        started_at=started_at,
        message="the supervisor is gone without an exit code; the host may have restarted",
    )


PSIJ_STATES = {
    "NEW": JobState.QUEUED,
    "QUEUED": JobState.QUEUED,
    "ACTIVE": JobState.RUNNING,
    "COMPLETED": JobState.COMPLETED,
    "FAILED": JobState.FAILED,
    "CANCELED": JobState.CANCELLED,
}


def scheduler_status(
    executor: BatchSchedulerExecutor,
    native_id: str,
    sections: dict[str, list[str]],
    recorded: str | None = None,
    provider: str = "slurm",
) -> JobStatus:
    """The status PSI/J reads from the scheduler, with the job's exit code and accounting.

    A final job carries ``scheduler_end``: how ``provider``'s queue or its
    accounting says the job ended, in their own codes.
    """
    exit_code = _int(one(sections, "ec"))
    cancelled = "cancel" in sections
    started_at = _epoch(sections, "start_mtime")
    ended_at = _epoch(sections, "ec_mtime")
    rc = _int(one(sections, "schedrc"))
    output = "\n".join(sections.get("sched", []))
    observed = None
    if rc is None:
        raise Refusal(RefusalReason.UNREACHABLE, "the scheduler status command did not run")
    try:
        observed = executor.parse_status_output(rc, output).get(native_id)
    except Exception as exc:
        if exit_code is None and not cancelled and "unknown job" not in output.lower():
            raise Refusal(
                RefusalReason.UNREACHABLE,
                f"cannot read the scheduler's status: {quoted(output) or exc}",
            ) from exc
    if observed is None:
        signalled = one(sections, "signalled")
        if exit_code is not None and signalled and not cancelled:
            # The scheduler stopped the job; accounting says why.
            accounted = accounted_status(sections.get("acct", []), native_id)
            if accounted is not None:
                return accounted.model_copy(
                    update={
                        "started_at": accounted.started_at or started_at,
                        "ended_at": accounted.ended_at or ended_at,
                    }
                )
            if exit_code != 0:
                return JobStatus(
                    state=JobState.FAILED,
                    exit_code=exit_code,
                    native_state="gone",
                    started_at=started_at,
                    ended_at=ended_at,
                    message=(
                        f"the scheduler stopped job {native_id} with SIG{signalled}: "
                        "a cancel, its time limit or preemption"
                    ),
                )
        if exit_code is not None:
            if cancelled and exit_code != 0:
                return JobStatus(
                    state=JobState.CANCELLED,
                    exit_code=exit_code,
                    native_state="gone",
                    started_at=started_at,
                    ended_at=ended_at,
                )
            state = JobState.COMPLETED if exit_code == 0 else JobState.FAILED
            return JobStatus(
                state=state,
                exit_code=exit_code,
                native_state="gone",
                started_at=started_at,
                ended_at=ended_at,
            )
        if cancelled:
            return JobStatus(
                state=JobState.CANCELLED,
                native_state="gone",
                started_at=started_at,
                ended_at=ended_at,
            )
        accounted = accounted_status(sections.get("acct", []), native_id)
        if accounted is not None:
            return accounted.model_copy(
                update={
                    "started_at": accounted.started_at or started_at,
                    "ended_at": accounted.ended_at or ended_at,
                }
            )
        # Schedulers forget finished jobs (Slurm after MinJobAge). With no exit
        # code and no accounting, how the job ended is unknown, not a failure.
        # The state stays open, so a later poll can still read an exit code,
        # and cancel ends it.
        return JobStatus(
            state=JobState.QUEUED if recorded == JobState.QUEUED.value else JobState.RUNNING,
            native_state="unknown",
            started_at=started_at,
            message=(
                f"the scheduler no longer lists job {native_id}, and the job left no "
                "exit code; how it ended is unknown"
            ),
        )
    state = PSIJ_STATES.get(observed.state.name, JobState.RUNNING)
    if state == JobState.COMPLETED and exit_code not in (None, 0):
        state = JobState.FAILED
    if state == JobState.FAILED and cancelled:
        state = JobState.CANCELLED
    if state == JobState.COMPLETED and exit_code is None and cancelled:
        state = JobState.CANCELLED
    return JobStatus(
        state=state,
        exit_code=exit_code if state.final else None,
        native_state=observed.state.name,
        message=observed.message,
        started_at=started_at if state != JobState.QUEUED else None,
        ended_at=ended_at if state.final else None,
        scheduler_end=queue_end(provider, native_id, output, observed.state.name, observed.message)
        if state.final
        else None,
    )


def listed_outputs(job_dir_text: str, native: str, lines: list[str]) -> list[OutputRef]:
    """The outputs a job directory's listing names, without relay's own files."""
    job_dir = PurePosixPath(job_dir_text)
    internal = set(scripts.INTERNAL_FILES)
    internal.update({f"{native}.out", f"{native}.ec", f"{native}.nodefile"})
    found: list[OutputRef] = []
    for relative, size in scripts.listing_entries(lines):
        parts = PurePosixPath(relative).parts
        if relative in internal or any(part.startswith(".") for part in parts):
            continue
        found.append(OutputRef(name=relative, path=str(job_dir / relative), size=size))
    return sorted(found, key=lambda ref: ref.name)
