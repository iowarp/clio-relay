"""The job card's start: JARVIS's record of when this job started."""

from __future__ import annotations

from datetime import UTC, datetime

from clio_relay.jarvis_submit import record_status


def test_jarvis_scheduler_start_is_this_jobs_only() -> None:
    record = {
        "state": "running",
        "metadata": {
            "scheduler_job": {
                "provider": "slurm",
                "job_id": "28303",
                "started_at": "2026-11-22T23:27:06Z",
                "source": "SLURM_JOB_START_TIME",
            }
        },
    }
    started = record_status(record, job_id="28303").started_at
    assert started == datetime(2026, 11, 22, 23, 27, 6, tzinfo=UTC)
    assert record_status(record, job_id="28302").started_at is None
    assert record_status(record).started_at is None
    assert record_status({"state": "running"}, job_id="28303").started_at is None
