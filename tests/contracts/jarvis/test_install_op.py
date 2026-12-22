"""Install a package's software ahead of any run.

The ``install`` operation asks JARVIS ``ppl install +check``. When the software
is there it completes and nothing ran. When it is not, it takes a run's install
path: the same asks, then ``ppl install +submit`` as a job, then the check
again. When the site has no JARVIS, relay asks to install jarvis-cd first.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest

from clio_relay import jarvis_exits, jarvis_report, jarvis_submit
from clio_relay.adapters.hooks import ask_text
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus
from clio_relay.jobs.records import OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, PackageRef
from clio_relay.surface import install_op, installing, interrupted
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths
from clio_relay.testing.fixture_adapter import FixtureAdapter

from ..conftest import add_site

SPEC = JobSpec(package=PackageRef(name="demo.hello", version="1", sha256="a" * 64))


def _report(satisfied: bool) -> dict[str, Any]:
    status = "satisfied" if satisfied else "missing"
    package: dict[str, Any] = {"status": status, "spec": "hello@2.12"}
    if not satisfied:
        package["missing"] = ["hello@2.12", "zlib@1.3"]
    return {
        "schema_version": jarvis_submit.INSTALL_REPORT_SCHEMA,
        "satisfied": satisfied,
        "installers": {"spack": {"packages": {"hello": package}}},
        "issues": [],
    }


@dataclass
class _Site:
    """What the stand-in JARVIS has on the site, and what relay asked of it."""

    jarvis: bool = True
    installed: bool = False
    stuck: bool = False
    refuse: Refusal | None = None
    calls: list[str] = field(default_factory=list[str])


@pytest.fixture
def site(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Site]:
    state = _Site()

    async def install_check(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        state.calls.append("check")
        if state.refuse is not None:
            raise state.refuse
        if not state.jarvis:
            raise jarvis_submit.missing_jarvis('{"missing":"jarvis","tried":"/h/j"}', site="fx")
        if not state.installed:
            raise jarvis_report.install_needed(_report(False), site="fx", walltime="01:00:00")
        return _report(True)

    async def install(
        self: FixtureAdapter, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        state.calls.append("install")
        return JobHandle(adapter="fixture", native_id="install-1")

    async def install_jarvis(self: FixtureAdapter) -> str:
        state.calls.append("install_jarvis")
        state.jarvis = True
        return "/h/.clio-relay/jarvis-cd/bin/jarvis"

    real_status = FixtureAdapter.status

    async def status(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        if handle.native_id != "install-1":
            return await real_status(self, handle)
        state.installed = not state.stuck
        return JobStatus(state=JobState.COMPLETED, exit_code=0)

    async def run(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> JobHandle:
        raise AssertionError("an install launches no app")

    async def site_packages(self: FixtureAdapter, add: str = "", *, force: bool = False) -> str:
        return '@@repos {"schema_version": "jarvis.repos.v1", "repos": []}'

    for name, value in {
        "install_check": install_check,
        "install": install,
        "install_jarvis": install_jarvis,
        "site_packages": site_packages,
        "status": status,
        "run": run,
    }.items():
        monkeypatch.setattr(FixtureAdapter, name, value)
    yield state


async def _approve(service: RelayService, operation_id: str) -> None:
    record = service.operation(operation_id)
    assert record.state == OperationState.AWAITING_INPUT, record
    (ask,) = service.outstanding(record)
    assert ask.kind == "approve"
    service.answer(ask.ask_id, "accept", {"approve": True}, by="test")
    await service.advance(operation_id)


def test_installed_software_completes_and_nothing_runs(
    relay_paths: RelayPaths, site: _Site
) -> None:
    async def scenario() -> None:
        site.installed = True
        add_site(relay_paths, spend="always")
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        done = service.operation(record.operation_id)
        assert done.kind == "install"
        assert done.state == OperationState.COMPLETED, done
        result = done.result or {}
        assert result["installed"]["reuse"] == ["demo.hello"]
        assert "charge" not in result
        assert service.outstanding(done) == []
        assert "nothing ran" in result["message"]
        assert site.calls == ["check"]
        await service.close()

    asyncio.run(scenario())


def test_missing_software_is_asked_then_installed_as_a_job(
    relay_paths: RelayPaths, site: _Site
) -> None:
    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        asked = service.operation(record.operation_id)
        (ask,) = service.outstanding(asked)
        assert "nothing runs after it" in ask_text(ask)
        await _approve(service, record.operation_id)
        assert service.operation(record.operation_id).state == OperationState.QUEUED
        done = await service.refresh(record.operation_id)
        assert done.state == OperationState.COMPLETED, done
        assert site.calls == ["check", "install", "check"]
        assert "nothing ran" in (done.result or {})["message"]
        await service.close()

    asyncio.run(scenario())


def test_a_site_refusing_the_install_fails_typed(relay_paths: RelayPaths, site: _Site) -> None:
    async def scenario() -> None:
        site.refuse = Refusal(RefusalReason.ADAPTER_UNAVAILABLE, "fx cannot install")
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        done = service.operation(record.operation_id)
        assert done.state == OperationState.FAILED
        assert (done.error or {})["reason"] == RefusalReason.ADAPTER_UNAVAILABLE.value
        await service.close()

    asyncio.run(scenario())


def test_install_needs_an_adapter_that_installs(relay_paths: RelayPaths) -> None:
    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        with pytest.raises(Refusal) as cannot:
            await install_op.start(service, "fx", SPEC)
        assert cannot.value.reason == RefusalReason.VERB_NOT_IMPLEMENTED
        assert service.operations.ids() == []
        await service.close()

    asyncio.run(scenario())


def _left_by_a_dead_process(service: RelayService, operation_id: str, stage: str) -> None:
    """Leave the record in ``submitting`` at ``stage``, as a relay that died there leaves it."""
    with service.operations.locked(operation_id):
        stored = service.operation(operation_id)
        state = {**installing.state_of(stored), "stage": stage}
        state.pop("handle", None)
        stored.result = {**(stored.result or {}), installing.INSTALL_KEY: state}
        stored.move(OperationState.SUBMITTING)
        stored.updated_at = stored.updated_at - interrupted.GRACE * 2
        service.operations.put(operation_id, stored)


def test_a_check_a_dead_process_left_runs_again(relay_paths: RelayPaths, site: _Site) -> None:
    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        await _approve(service, record.operation_id)
        site.installed = True
        _left_by_a_dead_process(service, record.operation_id, "done")
        done = await service.refresh(record.operation_id)
        assert done.state == OperationState.COMPLETED, done
        assert site.calls == ["check", "install", "check"]
        assert any("JARVIS checks again" in (change.note or "") for change in done.history)
        await service.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("listed", [False, True])
def test_an_install_start_a_dead_process_left_starts_again_once_no_job_is_listed(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch, listed: bool
) -> None:
    async def live_jobs(
        self: FixtureAdapter, known: list[str], *roots: str
    ) -> list[dict[str, str]]:
        jobs = [{"native_id": "9", "name": f"relay-{op}", "state": "RUNNING"} for op in ops]
        return jobs if listed else []

    monkeypatch.setattr(FixtureAdapter, "live_jobs", live_jobs, raising=False)
    ops: list[str] = []

    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        ops.append(record.operation_id)
        await _approve(service, record.operation_id)
        _left_by_a_dead_process(service, record.operation_id, "starting")
        after = await service.refresh(record.operation_id)
        if listed:
            assert after.state == OperationState.SUBMITTING
            assert site.calls == ["check", "install"]
        else:
            assert after.state == OperationState.QUEUED, after
            assert site.calls == ["check", "install", "install"]
        await service.close()

    asyncio.run(scenario())


def test_the_check_exit_is_the_install_report_or_a_typed_refusal() -> None:
    line = '{"schema_version":"jarvis.install-report.v1","satisfied":true,"installers":{}}'
    assert jarvis_exits.checked(f"noise\n{line}\n")["satisfied"] is True
    with pytest.raises(Refusal) as unreadable:
        jarvis_exits.checked("no report")
    assert unreadable.value.reason == RefusalReason.INSTALL_FAILED
    missing = line.replace("true", "false")
    with pytest.raises(Refusal) as needed:
        jarvis_exits.refuse(3, missing, "", spec=SPEC, site="fx", install_walltime_s=3600)
    assert needed.value.data["needs"] == jarvis_submit.NEEDS_INSTALL
    jarvis_exits.refuse(0, line, "", spec=SPEC, site="fx", install_walltime_s=3600)


@pytest.mark.parametrize("exit_code", [0, jarvis_submit.EXIT_DECISION])
def test_concurrent_observers_of_an_ended_install_job_check_it_once(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch, exit_code: int
) -> None:
    """Two ``tasks/get`` at once on one ended job: one resubmits, the other leaves it be."""
    check = FixtureAdapter.install_check

    async def slow_check(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        if site.calls.count("check"):
            await asyncio.sleep(0.05)  # the other observer runs while this check is out
        return await check(self, spec, operation_id=operation_id)

    async def ended(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        await asyncio.sleep(0)  # a real look goes over the network: both observers see the end
        state = JobState.COMPLETED if exit_code == 0 else JobState.FAILED
        return JobStatus(state=state, exit_code=exit_code)

    monkeypatch.setattr(FixtureAdapter, "install_check", slow_check)
    monkeypatch.setattr(FixtureAdapter, "status", ended)

    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        await _approve(service, record.operation_id)
        asked = len(service.operation(record.operation_id).asks)
        await asyncio.gather(*(service.refresh(record.operation_id) for _ in range(2)))
        after = service.operation(record.operation_id)
        # One observer checks the ended job; the other leaves it be.
        assert site.calls[:3] == ["check", "install", "check"], site.calls
        assert site.calls.count("check") == 2
        assert len(after.asks) == asked
        assert service.outstanding(after) == []
        if exit_code == 0:
            # The job succeeded, yet the check finds the same software missing.
            assert after.state == OperationState.FAILED, after
            error = after.error or {}
            assert (error.get("data") or {})["kind"] == jarvis_report.STILL_MISSING
            assert site.calls == ["check", "install", "check"]
        else:
            # The job stopped for a decision and the build is already approved:
            # JARVIS's next job goes on with it, once.
            assert after.state == OperationState.QUEUED, after
            assert site.calls == ["check", "install", "check", "install"]
        await service.close()

    asyncio.run(scenario())


def test_a_run_after_an_install_stage_prices_the_run_not_the_install(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After an install stage finishes, the run's card and spend ask price the run's walltime."""
    from clio_relay import jarvis_plan
    from clio_relay.guard.reviews import Review
    from clio_relay.surface import job_card

    run_spec = JobSpec.model_validate(
        {
            "package": {"name": "demo.hello", "version": "1", "sha256": "a" * 64},
            "attributes": {"duration": 300},
        }
    )

    async def plan_install(
        self: FixtureAdapter, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "schema_version": jarvis_plan.PLAN_SCHEMA,
            "plan_sha256": "1111",
            "action": "install",
            "scheduler": "slurm",
            "partition": "compute",
            "time": "01:00:00",
            "time_limit_s": 3600,
            "nodes": 1,
            "install_job": {"nodes": 1, "exclusive": True, "time_limit_s": 3600},
        }

    async def plan_job(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> dict[str, Any]:
        return {
            "schema_version": jarvis_plan.PLAN_SCHEMA,
            "plan_sha256": "2222",
            "action": "run",
            "scheduler": "slurm",
            "partition": "compute",
            "time": "00:05:00",
            "time_limit_s": 300,
            "nodes": 1,
            "components": [
                {
                    "id": "hello",
                    "package": "demo.hello",
                    "label": "Hello",
                    "nodes": 1,
                    "ranks": 1,
                    "role": "batch",
                }
            ],
            "couplings": [],
            "script": {
                "path": "/x/job.sh",
                "text": "#!/bin/bash\njarvis ppl run\n",
                "sha256": "5c",
            },
        }

    async def run(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> JobHandle:
        site.calls.append("run")
        return JobHandle(adapter="fixture", native_id="run-1")

    for name, value in {"plan_install": plan_install, "plan_job": plan_job, "run": run}.items():
        monkeypatch.setattr(FixtureAdapter, name, value)

    async def scenario() -> None:
        add_site(relay_paths, spend="always")
        service = RelayService(relay_paths)
        guard: Any = service.guard
        guard.reviews.put(
            Review(
                site="fx", package="demo.hello", version="1", sha256="a" * 64, answered_by="test"
            )
        )
        record = await service.start_run("fx", run_spec)
        # First ask: install approval (1 hour = 1.0 node-hours from site fixture's 01:00:00).
        install_card = job_card.snapshot(service, record)
        assert install_card is not None
        assert install_card["charge"]["walltime_s"] == 3600.0
        assert install_card["charge"]["node_hours"] == 1.0
        await _approve(service, record.operation_id)

        # Refresh finishes the install job, re-checks (satisfied), and reaches the run's spend ask.
        after = await service.refresh(record.operation_id)
        assert after.state == OperationState.AWAITING_INPUT, after
        (spend_ask,) = service.outstanding(after)
        assert spend_ask.kind == "approve"
        assert "0.08" in ask_text(spend_ask)
        run_card = job_card.snapshot(service, after)
        assert run_card is not None
        assert run_card["charge"]["walltime_s"] == 300.0
        assert run_card["charge"]["node_hours"] == round(300.0 / 3600.0, 4)

        # Approving the spend ask submits the run and keeps the 5-minute charge.
        await _approve(service, record.operation_id)
        submitted = service.operation(record.operation_id)
        assert submitted.state == OperationState.QUEUED, submitted
        assert site.calls == ["check", "install", "check", "run"]
        submitted_card = job_card.snapshot(service, submitted)
        assert submitted_card is not None
        assert submitted_card["charge"]["walltime_s"] == 300.0
        assert submitted_card["charge"]["node_hours"] == round(300.0 / 3600.0, 4)
        await service.close()

    asyncio.run(scenario())


def _install_plan(source: str, seconds: int) -> dict[str, Any]:
    """Return a JARVIS install plan for one whole node, sized the way ``source`` says."""
    from clio_relay import jarvis_plan

    estimate: dict[str, Any] = {"source": source}
    if source == "partition_max_time":
        estimate |= {
            "partition_limit": {"max_time": "2-00:00:00", "max_time_s": 172800},
            "estimate": {
                "packages": [
                    {
                        "pkg_id": "demo.hello",
                        "method": "pip",
                        "seconds": None,
                        "basis": "unmeasured: demo.hello (pip) was never installed at this site",
                    }
                ]
            },
        }
    return {
        "schema_version": jarvis_plan.PLAN_SCHEMA,
        "plan_sha256": f"plan-{source}",
        "action": "install",
        "scheduler": "slurm",
        "partition": "compute",
        "time_limit_s": seconds,
        "nodes": 1,
        "install_job": {
            "nodes": 1,
            "exclusive": True,
            "time_limit_s": seconds,
            "time_estimate": estimate,
        },
    }


def _plan_as(monkeypatch: pytest.MonkeyPatch, plans: list[dict[str, Any]]) -> None:
    """Make JARVIS plan each install or check job as the next of ``plans`` (the last repeats)."""

    async def plan_install(
        self: FixtureAdapter, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> dict[str, Any]:
        return plans.pop(0) if len(plans) > 1 else plans[0]

    monkeypatch.setattr(FixtureAdapter, "plan_install", plan_install)


def test_a_build_jarvis_cannot_size_is_stated_not_asked_or_submitted(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A build planned at the partition's longest time is no size: relay says so and stops."""
    _plan_as(monkeypatch, [_install_plan("partition_max_time", 172800)])

    async def scenario() -> None:
        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        done = service.operation(record.operation_id)
        assert done.state == OperationState.FAILED, done
        assert service.outstanding(done) == []
        error = done.error or {}
        assert error["reason"] == RefusalReason.INSTALL_UNSIZED.value
        data = error["data"]
        assert data["size"] == "unknown"
        assert data["job"]["would_take_s"] == 172800
        assert data["job"]["would_take_node_hours"] == 48.0
        assert data["unmeasured"][0]["package"] == "demo.hello"
        assert "attributes.duration" in error["message"]
        assert site.calls == ["check"]
        from clio_relay.surface import job_card

        card = job_card.snapshot(service, done)
        assert card is not None and card["outcome"] == job_card.NOT_SUBMITTED
        assert job_card.site_jobs(service, "fx") == []
        await service.close()

    asyncio.run(scenario())


def test_a_build_sized_by_its_duration_is_asked_with_its_real_size(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _plan_as(monkeypatch, [_install_plan("explicit", 1200)])
    sized = JobSpec.model_validate(
        {
            "package": {"name": "demo.hello", "version": "1", "sha256": "a" * 64},
            "attributes": {"duration": 1200},
        }
    )

    async def scenario() -> None:
        from clio_relay.surface import job_card

        add_site(relay_paths)
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", sized)
        asked = service.operation(record.operation_id)
        (ask,) = service.outstanding(asked)
        assert "duration the agent gave" in ask_text(ask)
        card = job_card.snapshot(service, asked)
        assert card is not None
        assert card["charge"]["walltime_s"] == 1200.0
        assert card["charge"]["node_hours"] == round(1200 / 3600, 4)
        await _approve(service, record.operation_id)
        assert site.calls == ["check", "install"]
        await service.close()

    asyncio.run(scenario())


def _with_choice(report: dict[str, Any]) -> dict[str, Any]:
    root = "/opt/site/spack"
    issue = {
        "issue_id": "spack-1",
        "kind": "spack_missing",
        "subject": "spack",
        "scope": "site",
        "package": "*",
        "answerable": True,
        "question": "Which Spack should JARVIS use on this site?",
        "candidates": [{"id": root, "root": root, "constraint": root, "version": "0.23.1"}],
    }
    return {**report, "issues": [issue]}


@pytest.mark.parametrize("source", ["partition_max_time", "jarvis_estimate"])
def test_the_job_an_answer_replans_is_shown_before_it_starts(
    relay_paths: RelayPaths, site: _Site, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    """After the person answers JARVIS, the job JARVIS plans with that answer is not started
    unseen: one of no size is stated, a sized one is asked with its node-hours first."""
    from clio_relay.surface.install_share import CHOICE_FIELD

    async def install_check(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        site.calls.append("check")
        raise jarvis_report.install_needed(_with_choice(_report(False)), site="fx", walltime=None)

    monkeypatch.setattr(FixtureAdapter, "install_check", install_check)
    _plan_as(monkeypatch, [_install_plan(source, 7200)])

    async def scenario() -> None:
        add_site(relay_paths, spend="always")
        service = RelayService(relay_paths)
        record = await install_op.start(service, "fx", SPEC)
        (choice,) = service.outstanding(service.operation(record.operation_id))
        assert choice.kind == "choose"
        service.answer(choice.ask_id, "accept", {CHOICE_FIELD: "/opt/site/spack"}, by="test")
        held = await service.advance(record.operation_id)
        assert "install" not in site.calls
        if source == "partition_max_time":
            assert held.state == OperationState.FAILED, held
            assert (held.error or {})["reason"] == RefusalReason.INSTALL_UNSIZED.value
            return
        (approval,) = service.outstanding(held)
        assert approval.kind == "approve"
        assert approval.binding["charge"]["node_hours"] == 2.0
        await _approve(service, record.operation_id)
        assert site.calls[-1] == "install"
        await service.close()

    asyncio.run(scenario())
