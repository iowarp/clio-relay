"""JARVIS's own plan fills a package job's card, binds the yes, and its states fill the card."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult
from fastmcp.client.transports import FastMCPTransport

from clio_relay import jarvis_plan, jarvis_report, jarvis_submit
from clio_relay.adapters.hooks import Ask, ask_text
from clio_relay.guard.reviews import Review
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, PackageRef
from clio_relay.surface import confirm, job_card, plan_card
from clio_relay.surface.server import create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths
from clio_relay.testing.fixture_adapter import FixtureAdapter

from ..conftest import add_site

SHA = "a" * 64
SPEC = JobSpec(package=PackageRef(name="demo.hello", version="1", sha256=SHA))
FLAG = {job_card.CONFIRM_META: job_card.CONFIRM_SERVER}


class NoTasksClient(Client[FastMCPTransport]):
    """A modern client that does not opt into the tasks extension."""

    _auto_internal_extensions = False


class Person:
    """An elicitation handler that keeps what it was shown and answers each the same way."""

    def __init__(self, answer: dict[str, Any] | None = None, action: str = "accept") -> None:
        self.shown: list[Any] = []
        self.answer = answer if answer is not None else {"approve": "approve"}
        self.action = action

    async def __call__(self, message: str, response_type: Any, params: Any, context: Any) -> Any:
        self.shown.append(params)
        if self.action != "accept":
            return ElicitResult(action=self.action, content=None)  # pyright: ignore[reportArgumentType]
        return self.answer


def _client(server: Any, mode: str, person: Person | None) -> Client[Any]:
    if mode == "legacy":
        return Client(server, mode="legacy", elicitation_handler=person)
    return NoTasksClient(server, elicitation_handler=person)


def _document(sha: str = "5eed", **extra: Any) -> dict[str, Any]:
    return {
        "schema_version": jarvis_plan.PLAN_SCHEMA,
        "plan_sha256": sha,
        "action": "run",
        "scheduler": "slurm",
        "partition": "compute",
        "account": None,
        "qos": None,
        "time": "01:00:00",
        "time_limit_s": 3600,
        "nodes": 3,
        "components": [
            {
                "id": "solver",
                "package": "demo.hello",
                "label": "Hello solver",
                "nodes": 2,
                "ranks": 8,
                "host_slice": "0:2",
                "node_range": {"first": 0, "end": 2},
                "role": "batch",
            },
            {
                "id": "viewer",
                "package": "demo.view",
                "label": "Viewer",
                "nodes": 1,
                "ranks": 1,
                "host_slice": "2:3",
                "node_range": {"first": 2, "end": 3},
                "role": "service",
            },
        ],
        "couplings": [
            {
                "from": "solver",
                "to": "viewer",
                "kind": "stream",
                "label": "BP",
                "source": "pipeline",
            }
        ],
        "script": {"path": "/x/job.sh", "text": "#!/bin/bash\njarvis ppl run\n", "sha256": "5c"},
        "input_sha256": "11",
        "issues": [],
        "exit_code": 0,
        "would_submit": True,
        "submit_with": ["sbatch", "/x/job.sh"],
        **extra,
    }


def _line(document: dict[str, Any]) -> str:
    return "log line\n" + json.dumps(document, separators=(",", ":"), sort_keys=True) + "\n"


def _state(component: str, state: str, hosts: list[str] | None = None, **extra: Any) -> str:
    entry = {
        "schema_version": jarvis_plan.STATE_SCHEMA,
        "component": component,
        "package": "demo.hello",
        "state": state,
        "hosts": hosts,
        "at": "2026-11-20T10:00:00Z",
        "reason": None,
        **extra,
    }
    return json.dumps(entry)


def test_a_plan_keeps_what_the_card_shows() -> None:
    plan = jarvis_plan.parse(_line(_document()))
    assert plan is not None
    assert plan["plan_sha256"] == "5eed"
    assert [c["id"] for c in plan["components"]] == ["solver", "viewer"]
    assert plan["script"]["text"].startswith("#!/bin/bash")
    assert "submit_with" not in plan
    assert plan["input_sha256"] == "11"
    long = _document(script={"path": "/x", "text": "x" * (jarvis_plan.SCRIPT_LIMIT + 1)})
    kept = jarvis_plan.parse(_line(long))
    assert kept is not None and kept["script"]["text"] is None
    assert jarvis_plan.parse('{"schema_version":"jarvis.execution.handle.v1"}') is None


def test_only_the_plan_mode_exit_is_a_plan() -> None:
    text = _line(_document())
    assert jarvis_plan.planned(jarvis_plan.EXIT_PLANNED, text) is not None
    assert jarvis_plan.planned("10", text) is not None
    assert jarvis_plan.planned(0, text) is None
    assert jarvis_plan.planned(10, "no plan") is None


def test_a_bound_spec_names_the_plan_and_an_unplanned_one_is_untouched() -> None:
    spec = jarvis_plan.bound(SPEC, {"plan_sha256": "5eed"})
    assert spec.environment[jarvis_plan.BIND_ENV] == "sha256:5eed"
    assert jarvis_plan.bound(SPEC, None) is SPEC
    assert jarvis_plan.bound(SPEC, {"plan_sha256": ""}) is SPEC


def test_only_a_changed_plan_is_a_changed_plan() -> None:
    changed = Refusal(RefusalReason.INVALID_SPEC, "x", kinds=[jarvis_plan.PLAN_CHANGED])
    assert jarvis_plan.changed(changed)
    assert not jarvis_plan.changed(Refusal(RefusalReason.INVALID_SPEC, "x", kinds=["other"]))
    assert not jarvis_plan.changed(Refusal(RefusalReason.INVALID_SPEC, "x"))


def test_the_first_terminal_state_of_a_component_wins() -> None:
    text = "\n".join(
        [
            _state("solver", "waiting"),
            _state("solver", "running", ["n1", "n2"]),
            "not json",
            json.dumps({"schema_version": "other", "component": "solver", "state": "x"}),
            _state("viewer", "starting", ["n3"]),
            _state("solver", "done", ["n1", "n2"], reason="returned"),
            _state("solver", "cancelled", None, reason="late"),
        ]
    )
    folded = {entry["component"]: entry for entry in jarvis_plan.component_states(text)}
    assert folded["solver"]["state"] == "done"
    assert folded["solver"]["reason"] == "returned"
    assert folded["solver"]["hosts"] == ["n1", "n2"]
    assert folded["viewer"]["state"] == "starting"
    assert list(folded) == ["solver", "viewer"]


class _Jarvis:
    def __init__(self) -> None:
        self.plans: list[str] = []
        self.submitted: list[JobSpec] = []
        self.sha = "5eed"
        self.refuse_once = False
        self.changed: dict[str, Any] = {"time": "02:00:00", "time_limit_s": 7200}
        """What the plan JARVIS makes after its refusal changes; the walltime by default."""
        self.status = JobStatus(state=JobState.QUEUED)

    def document(self) -> dict[str, Any]:
        return _document(self.sha, **(self.changed if self.sha == "beef" else {}))


@pytest.fixture
def jarvis(monkeypatch: pytest.MonkeyPatch, relay_paths: RelayPaths) -> Iterator[_Jarvis]:
    """A site whose JARVIS plans and submits package jobs, the package already reviewed."""
    state = _Jarvis()

    async def plan_job(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        state.plans.append(operation_id)
        return jarvis_plan.parse(_line(state.document()))

    async def run(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> JobHandle:
        if state.refuse_once:
            state.refuse_once = False
            state.sha = "beef"
            raise Refusal(
                RefusalReason.INVALID_SPEC,
                "JARVIS refused: the plan changed",
                kinds=[jarvis_plan.PLAN_CHANGED],
            )
        state.submitted.append(spec)
        plan = jarvis_plan.parse(_line(state.document()))
        return JobHandle(adapter="fixture", native_id="77", data={jarvis_plan.KEY: plan})

    async def status(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        return state.status

    for name, value in {"plan_job": plan_job, "run": run, "status": status}.items():
        monkeypatch.setattr(FixtureAdapter, name, value)
    add_site(relay_paths)
    guard: Any = RelayService(relay_paths).guard
    guard.reviews.put(
        Review(site="fx", package="demo.hello", version="1", sha256=SHA, answered_by="test")
    )
    yield state


def _card(service: RelayService, record: OperationRecord) -> Ask:
    (ask,) = service.outstanding(service.operation(record.operation_id))
    assert ask.binding["kind"] == confirm.CARD_KIND
    return ask


def test_a_package_card_carries_jarvis_plan_and_the_yes_binds_it(
    relay_paths: RelayPaths, jarvis: _Jarvis
) -> None:
    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = await service.start_run("fx", SPEC, confirm=True)
        ask = _card(service, record)
        assert jarvis.plans == [record.operation_id]
        assert ask.binding["plan_sha256"] == "5eed"
        assert jarvis_plan.summary(_document()) in ask_text(ask)
        card: dict[str, Any] = dict((ask.meta or {})[job_card.JOB_META])
        assert card["source"] == "jarvis"
        assert card["phase"] == "planned"
        assert (card["partition"], card["time_limit_s"], card["scheduler"]) == (
            "compute",
            3600,
            "slurm",
        )
        assert [(c["id"], c["role"], c["nodes"], c["state"]) for c in card["components"]] == [
            ("solver", "compute", 2, "planned"),
            ("viewer", "service", 1, "planned"),
        ]
        assert card["couplings"] == [
            {
                "from": "solver",
                "to": "viewer",
                "kind": "stream",
                "label": "BP",
                "source": "pipeline",
            }
        ]
        assert card["script"]["sha256"] == "5c"
        assert jarvis.submitted == []
        service.answer(ask.ask_id, "accept", {"approve": "approve"}, by="test")
        record = await service.advance(record.operation_id)
        (submitted,) = jarvis.submitted
        assert submitted.environment[jarvis_plan.BIND_ENV] == "sha256:5eed"
        assert record.state == OperationState.QUEUED, record
        queued = job_card.snapshot(service, record) or {}
        assert queued["phase"] == "queued" and queued["job_id"] == "77"
        assert [c["state"] for c in queued["components"]] == ["waiting", "waiting"]
        await service.close()

    asyncio.run(scenario())


def test_a_changed_plan_asks_once_more_with_the_new_plan(
    relay_paths: RelayPaths, jarvis: _Jarvis
) -> None:
    jarvis.refuse_once = True

    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = await service.start_run("fx", SPEC, confirm=True)
        first = _card(service, record)
        service.answer(first.ask_id, "accept", {"approve": "approve"}, by="test")
        record = await service.advance(record.operation_id)
        assert record.state == OperationState.AWAITING_INPUT, record
        second = _card(service, record)
        assert second.ask_id != first.ask_id
        assert ask_text(second).startswith(f"{second.message}\n\n{plan_card.CHANGED}")
        assert "Walltime: 01:00:00, now 02:00:00" in ask_text(second)
        assert ask_text(second).count("Evidence:") == 1
        assert second.binding["plan_sha256"] == "beef"
        assert (record.result or {})[plan_card.ROUNDS] == 1
        assert ((second.meta or {})[job_card.JOB_META])["source"] == "jarvis"
        assert jarvis.submitted == []
        service.answer(second.ask_id, "accept", {"approve": "approve"}, by="test")
        record = await service.advance(record.operation_id)
        (submitted,) = jarvis.submitted
        assert submitted.environment[jarvis_plan.BIND_ENV] == "sha256:beef"
        assert record.state == OperationState.QUEUED, record
        await service.close()

    asyncio.run(scenario())


def test_the_software_check_comes_before_the_card_so_the_yes_submits_its_sha(
    monkeypatch: pytest.MonkeyPatch, relay_paths: RelayPaths, jarvis: _Jarvis
) -> None:
    unchecked: dict[str, Any] = {
        "issue_id": "sha256:" + "2" * 16,
        "kind": jarvis_report.UNCHECKED,
        "scope": "site",
        "subject": "install_check",
        "answerable": False,
        "packages": ["demo.hello"],
    }
    calls: list[str] = []

    async def install_check(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        calls.append("check")
        if "recheck" not in calls:
            report: dict[str, Any] = {
                "schema_version": jarvis_submit.INSTALL_REPORT_SCHEMA,
                "satisfied": False,
                "installers": {},
                "issues": [unchecked],
            }
            raise jarvis_report.install_needed(report, site="fx")
        return {"satisfied": True}

    async def install(
        self: FixtureAdapter, spec: JobSpec, *, operation_id: str, answers: dict[str, Any]
    ) -> JobHandle:
        assert jarvis_submit.is_recheck(answers)
        calls.append("recheck")
        return JobHandle(adapter="fixture", native_id="check", data={"install": True})

    async def status(self: FixtureAdapter, handle: JobHandle) -> JobStatus:
        if handle.native_id == "check":
            return JobStatus(state=JobState.COMPLETED, exit_code=0)
        return jarvis.status

    for name, value in {
        "install_check": install_check,
        "install": install,
        "status": status,
    }.items():
        monkeypatch.setattr(FixtureAdapter, name, value)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = await service.start_run("fx", SPEC, confirm=True)
        assert record.state == OperationState.QUEUED, record
        assert service.outstanding(service.operation(record.operation_id)) == []
        assert jarvis.plans == []
        record = await service.refresh(record.operation_id)
        assert record.state == OperationState.AWAITING_INPUT, record
        card = _card(service, record)
        assert calls == ["check", "recheck", "check"]
        service.answer(card.ask_id, "accept", {"approve": "approve"}, by="test")
        record = await service.advance(record.operation_id)
        (submitted,) = jarvis.submitted
        assert (
            submitted.environment[jarvis_plan.BIND_ENV] == f"sha256:{card.binding['plan_sha256']}"
        )
        assert record.state == OperationState.QUEUED, record
        await service.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["legacy", "modern"])
def test_over_mcp_a_changed_plan_is_a_second_card_and_one_submit(
    relay_paths: RelayPaths, jarvis: _Jarvis, mode: str
) -> None:
    jarvis.refuse_once = True
    person = Person()

    async def scenario() -> None:
        async with _client(create_server(relay_paths), mode, person) as client:
            spec = SPEC.model_dump(mode="json", exclude_none=True)
            result = await client.call_tool(
                "run", {"site": "fx", "spec": spec, "wait_s": 0}, meta=FLAG
            )
            view = result.structured_content or {}
            assert view["state"] == "queued", view
            assert view["job"]["source"] == "jarvis"

    asyncio.run(scenario())
    assert len(person.shown) == 2
    assert f"\n\n{plan_card.CHANGED}\n\n" in person.shown[1].message
    (submitted,) = jarvis.submitted
    assert submitted.environment[jarvis_plan.BIND_ENV] == "sha256:beef"


def test_a_site_jarvis_cannot_plan_for_is_refused_with_no_ask(
    relay_paths: RelayPaths, jarvis: _Jarvis, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A yes submits the plan the person saw, so a job JARVIS cannot plan raises no ask."""

    async def no_plan(self: FixtureAdapter, spec: JobSpec, *, operation_id: str) -> Any:
        raise RuntimeError("no JARVIS here")

    monkeypatch.setattr(FixtureAdapter, "plan_job", no_plan)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        with pytest.raises(Refusal, match="JARVIS made no plan of this job on fx") as refused:
            await service.start_run("fx", SPEC, confirm=True)
        assert "no JARVIS here" in refused.value.message
        assert jarvis.submitted == []
        await service.close()

    asyncio.run(scenario())
