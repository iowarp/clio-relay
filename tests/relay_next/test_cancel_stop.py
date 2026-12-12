"""Relay's cancel of a job stops it cleanly first, and a pilot's cancel asks nothing."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast

import pytest

from clio_relay.adapters.base import AdapterContext
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus
from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.stopping import StopBudget, StopTracker, stop_phase, stop_phase_line
from clio_relay.surface import confirm
from clio_relay.testing.fixture_adapter import FixtureAdapter, FixtureConfig

HANDLE = JobHandle(adapter="fixture", native_id="7", data={"mode": "jarvis"})


def _adapter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: Any) -> dict[str, Any]:
    seen: dict[str, Any] = {"cancelled": 0, "polls": 0}

    async def status(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        seen["polls"] += 1
        return JobStatus(state=JobState.COMPLETED if seen["polls"] > 1 else JobState.RUNNING)

    async def cancel(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        seen["cancelled"] += 1
        return JobStatus(state=JobState.CANCELLED)

    monkeypatch.setattr(FixtureAdapter, "status", status)
    monkeypatch.setattr(FixtureAdapter, "cancel", cancel)
    monkeypatch.setattr(FixtureAdapter, "stop", stop, raising=False)
    real_sleep = asyncio.sleep

    async def no_wait(_seconds: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", no_wait)
    context = AdapterContext(site_id="here", state_dir=tmp_path, content=ContentStore(tmp_path))
    seen["adapter"] = FixtureAdapter(FixtureConfig(), context)
    return seen


def test_a_stopped_job_is_waited_for_and_not_cancelled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def stop(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        return JobStatus(state=JobState.RUNNING, native_state="running")

    seen = _adapter(tmp_path, monkeypatch, stop)
    status = asyncio.run(seen["adapter"].end(HANDLE))
    assert status.state == JobState.COMPLETED
    assert seen["cancelled"] == 0


def test_a_stop_that_fails_or_never_ends_is_cancelled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refused(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        raise Refusal(RefusalReason.VERB_NOT_IMPLEMENTED, "no stop here")

    seen = _adapter(tmp_path, monkeypatch, refused)
    assert asyncio.run(seen["adapter"].end(HANDLE)).state == JobState.CANCELLED
    assert seen["cancelled"] == 1

    async def stop(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        return JobStatus(state=JobState.RUNNING)

    seen = _adapter(tmp_path, monkeypatch, stop)
    zero_budget = JobHandle(
        adapter="fixture",
        native_id="7",
        data={
            "mode": "jarvis",
            "stop_budget": {"stop_timeout": 0, "stop_wait": 0, "stop_grace": 0},
        },
    )
    assert asyncio.run(seen["adapter"].end(zero_budget)).state == JobState.CANCELLED
    assert seen["cancelled"] == 1


def test_stop_tracker_follows_jarvis_phases_and_overruns_bounded_fallback() -> None:
    budget = StopBudget(stop_timeout=60, stop_wait=120, stop_grace=20)
    tracker = StopTracker(budget, started_at=1000.0)
    unseen = JobStatus(state=JobState.RUNNING, control={"stop_request": {"status": "accepted"}})
    # Bounded fallback derived from budget (60 + 20 = 80 s) when JARVIS never sees the request.
    assert not tracker.overrun(unseen, now=1079.0)
    assert tracker.overrun(unseen, now=1080.0)

    # Advancing through phases resets the phase timer; compute-node clock skew never matters.
    tracker = StopTracker(budget, started_at=1000.0)
    received = JobStatus(
        state=JobState.RUNNING,
        control={
            "stop_request": {"status": "accepted"},
            "termination": {"reason": "stop_request", "received_at": "1970-01-01T00:01:00Z"},
        },
    )
    assert not tracker.overrun(received, now=1050.0)
    assert tracker.phase == "received"
    assert not tracker.overrun(received, now=1129.0)
    # Stale read without termination does not regress phase or trigger unseen fallback.
    assert not tracker.overrun(unseen, now=1129.5)
    assert tracker.phase == "received"

    stop_ended = JobStatus(
        state=JobState.RUNNING,
        control={
            "stop_request": {"status": "accepted"},
            "termination": {
                "reason": "stop_request",
                "received_at": "1970-01-01T00:01:00Z",
                "stop_ended_at": "1970-01-01T00:01:55Z",
                "stop_return_code": 0,
            },
        },
    )
    assert not tracker.overrun(stop_ended, now=1125.0)
    assert tracker.phase == "stop_ended"
    # Total elapsed (295 s) exceeds unseen fallback and old 120 s constant,
    # while staying within stop_wait + signal.
    assert not tracker.overrun(stop_ended, now=1295.0)
    assert tracker.overrun(stop_ended, now=1305.0)

    stopped = JobStatus(
        state=JobState.RUNNING,
        control={
            "stop_request": {"status": "accepted"},
            "termination": {
                "reason": "stop_request",
                "received_at": "1970-01-01T00:01:00Z",
                "stop_ended_at": "1970-01-01T00:01:55Z",
                "stop_return_code": 0,
                "child_ended": "on_its_own",
                "stopped_at": "1970-01-01T00:02:10Z",
            },
        },
    )
    assert stop_phase(stopped.control) == "stopped"
    assert "application ended on its own" in stop_phase_line(stopped.control)
    assert "running ppl stop" in stop_phase_line(received.control)
    assert "finished ppl stop (exit 0)" in stop_phase_line(stop_ended.control)
    assert "waiting for JARVIS to see it" in stop_phase_line(unseen.control)


def test_a_pilot_is_covered_by_its_approval_as_a_run_or_a_served_job() -> None:
    def record(kind: str, spec: dict[str, Any]) -> OperationRecord:
        return cast(OperationRecord, type("R", (), {"kind": kind, "spec": spec})())

    job = {"executable": "/bin/true"}
    ports = [{"name": "view"}]
    assert confirm.covered_by_run(record("run", {**job, "pilot": True}))
    assert not confirm.covered_by_run(record("run", job))
    assert confirm.covered_by_run(record("serve", {"job": {**job, "pilot": True}, "ports": ports}))
    assert not confirm.covered_by_run(record("serve", {"job": job, "ports": ports}))
