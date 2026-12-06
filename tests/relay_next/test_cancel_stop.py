"""Relay's cancel of a job stops it cleanly first, and a pilot's cancel asks nothing."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast

import pytest

from clio_relay.adapters import base
from clio_relay.adapters.base import AdapterContext
from clio_relay.jobs.content import ContentStore
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus
from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.refusals import Refusal, RefusalReason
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
    monkeypatch.setattr(base, "STOP_WAIT_S", 0.0)
    assert asyncio.run(seen["adapter"].end(HANDLE)).state == JobState.CANCELLED
    assert seen["cancelled"] == 1


def test_a_pilot_is_covered_by_its_approval_as_a_run_or_a_served_job() -> None:
    def record(kind: str, spec: dict[str, Any]) -> OperationRecord:
        return cast(OperationRecord, type("R", (), {"kind": kind, "spec": spec})())

    job = {"executable": "/bin/true"}
    ports = [{"name": "view"}]
    assert confirm.covered_by_run(record("run", {**job, "pilot": True}))
    assert not confirm.covered_by_run(record("run", job))
    assert confirm.covered_by_run(record("serve", {"job": {**job, "pilot": True}, "ports": ports}))
    assert not confirm.covered_by_run(record("serve", {"job": job, "ports": ports}))
