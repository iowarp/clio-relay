"""A tool that confirms itself asks once, with the job's card; the card rides every carrier."""

from __future__ import annotations

import asyncio
from typing import Any

import mcp_types
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult
from fastmcp_tasks.client import (
    call_tool_task,  # pyright: ignore[reportUnknownVariableType]
)

from clio_relay.adapters.hooks import ASK_META, CHOICE_META
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.spec import JobSpec
from clio_relay.surface import job_card
from clio_relay.surface.server import RelayServer, create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths
from clio_relay.testing.packages import PACKAGE_JOB, package_job

from ..conftest import add_site

ECHO: dict[str, Any] = PACKAGE_JOB
LONG: dict[str, Any] = package_job(run_s=300)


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


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return structured  # pyright: ignore[reportUnknownVariableType]


def test_task_status_and_site_report_carry_the_card(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "fx", "spec": ECHO})
            await task.result()
            described = await client.call_tool("describe", {"site": "fx"})
            (listed,) = _structured(described)["jobs"]
            assert listed["operation_id"] == task.task_id
        service = RelayService(relay_paths)
        status = await RelayServer(service).tasks.task_result(service.operation(task.task_id))
        dumped = status.model_dump(by_alias=True, mode="json", exclude_none=True)
        card = dumped["_meta"][job_card.JOB_META]
        assert card["operation_id"] == task.task_id
        assert card["phase"] == "ended"
        assert card["revision"] > 0

    asyncio.run(scenario())


def test_a_waiting_task_carries_its_asks_detail_and_choices(relay_paths: RelayPaths) -> None:
    """``tasks/get`` is the carrier of a task's input requests: their typed ``_meta`` rides it."""
    add_site(relay_paths)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        resources = {
            "node_count": 1,
            "exclusive_node_use": True,
            "process_count": 4,
            "cpu_cores_per_process": 2,
        }
        spec = JobSpec.model_validate(
            {**ECHO, "resources": resources, "attributes": {"duration": 1800}}
        )
        record = await service.start_run("fx", spec, confirm=True)
        (ask,) = service.outstanding(record)
        status = await RelayServer(service).tasks.task_result(record)
        assert status.status == "input_required"
        assert ask.ask_id in (status.input_requests or {})
        meta = status.model_dump(by_alias=True, mode="json", exclude_none=True)["_meta"]
        card = meta[job_card.JOB_META]
        assert card["operation_id"] == record.operation_id
        charge = card["charge"]
        assert card["exclusive"] and card["cores"] is None and charge["cores_claimed"] is None
        assert (charge["amount"], charge["unit"], charge["node_hours"]) == (0.5, "node-hours", 0.5)
        assert (charge["ranks"], charge["ranks_per_node"], charge["threads_per_rank"]) == (4, 4, 2)
        assert charge["steps"] == []
        own = ask.meta or {}
        assert meta[ASK_META][ask.ask_id] == own[ASK_META][ask.ask_id]
        approve = meta[CHOICE_META][ask.ask_id]["approve"]
        assert approve == own[CHOICE_META][ask.ask_id]["approve"]
        assert approve["title"] and all(item["description"] for item in approve["options"])
        await service.cancel(record.operation_id)
        await service.close()

    asyncio.run(scenario())


def test_snapshot_keeps_partial_step_layouts(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)
    steps: list[dict[str, Any]] = [
        {
            "package": "demo.solver",
            "host_slice": "0:2",
            "nodes": 2,
            "ranks": 5,
            "ranks_per_node": 3,
        },
        {
            "package": "demo.viewer",
            "host_slice": "2:",
            "nodes": None,
            "ranks": None,
            "ranks_per_node": None,
        },
    ]
    record = OperationRecord(
        operation_id="op_pipeline",
        kind="run",
        site="fx",
        adapter="fixture",
        spec={"packages": [{"name": step["package"]} for step in steps]},
        spec_digest="pipeline",
        state=OperationState.QUEUED,
        result={
            "charge": {
                "site": "fx",
                "nodes": 3,
                "exclusive": True,
                "cores_per_node": 20,
                "threads_per_node": 40,
                "steps": steps,
                "rationale": "not part of the snapshot",
            }
        },
    )
    card = job_card.snapshot(RelayService(relay_paths), record)
    assert card is not None
    charge = card["charge"]
    assert charge["steps"] == steps
    assert charge["ranks"] is None
    assert charge["ranks_per_node"] is None
    assert charge["threads_per_rank"] is None
    assert "rationale" not in charge


def test_the_snapshot_follows_the_job(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, config={"queue_s": 0.3, "run_s": 1.5})

    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = await service.start_run("fx", JobSpec.model_validate(ECHO))
        phases = [job_card.snapshot(service, record)]
        for _ in range(100):
            record = await service.refresh(record.operation_id)
            phases.append(job_card.snapshot(service, record))
            if record.state.final:
                break
            await asyncio.sleep(0.05)
        seen = [card["phase"] for card in phases if card]
        assert seen[0] == "queued" and seen[-1] == "ended"
        assert "running" in seen
        revisions = [card["revision"] for card in phases if card]
        assert revisions == sorted(revisions)
        await service.close()

    asyncio.run(scenario())


def test_the_revision_rises_with_a_change_that_keeps_the_state(relay_paths: RelayPaths) -> None:
    """A component finishing while the job still runs is a new revision; a bare look is not."""
    add_site(relay_paths)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = await service.start_run("fx", JobSpec.model_validate(LONG))
        operation_id = record.operation_id
        first = job_card.snapshot(service, service.operation(operation_id))
        assert first is not None

        with service.operations.locked(operation_id):
            looked = service.operation(operation_id)
            looked.result = {**(looked.result or {}), "observed_at": "2030-01-01T00:00:00+00:00"}
            service.operations.put(operation_id, looked)
        same = job_card.snapshot(service, service.operation(operation_id))
        assert same is not None and same["revision"] == first["revision"]

        with service.operations.locked(operation_id):
            moved = service.operation(operation_id)
            state = moved.state
            moved.result = {**(moved.result or {}), "message": "lammps done"}
            service.operations.put(operation_id, moved)
        later = service.operation(operation_id)
        card = job_card.snapshot(service, later)
        assert later.state == state
        assert card is not None and card["revision"] > first["revision"]
        assert card["updated_at"] == later.last_change.isoformat()
        status = await RelayServer(service).tasks.task_result(later)
        meta = status.model_dump(by_alias=True, mode="json", exclude_none=True)["_meta"]
        assert meta[job_card.JOB_META]["revision"] == card["revision"]
        await service.cancel(operation_id)
        await service.close()

    asyncio.run(scenario())


def test_a_job_the_scheduler_never_got_is_not_a_site_job(relay_paths: RelayPaths) -> None:
    """A declined run keeps its declined card; the site's job list holds only real jobs, named
    as their asks named them."""
    add_site(relay_paths)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        ran = await service.start_run("fx", JobSpec.model_validate(PACKAGE_JOB))
        held = await service.start_run("fx", JobSpec.model_validate(PACKAGE_JOB), confirm=True)
        (ask,) = service.outstanding(held)
        service.answer(ask.ask_id, "decline", {"action": "decline"}, by="test")
        declined = await service.advance(held.operation_id)
        assert declined.state.final
        card = job_card.snapshot(service, declined)
        assert card is not None and card["outcome"] == "declined"
        listed = [c["operation_id"] for c in job_card.site_jobs(service, "fx")]
        assert listed == [ran.operation_id]
        (row,) = job_card.site_jobs(service, "fx")
        assert row["label"] == "Run hello"
        await service.cancel(ran.operation_id)
        await service.close()

    asyncio.run(scenario())


def test_every_change_to_a_job_announces_its_resource(relay_paths: RelayPaths) -> None:
    """The job's end reaches ``relay://jobs/{op}`` whoever observed it, not only the watcher."""
    add_site(relay_paths, config={"queue_s": 0.2, "run_s": 0.2})

    async def scenario() -> None:
        service = RelayService(relay_paths)
        relay = RelayServer(service)
        relay.build()
        announced: list[str] = []

        async def updated(uri: str) -> None:
            announced.append(uri)

        relay.changes.resource_updated = updated  # type: ignore[method-assign]
        record = await service.start_run("fx", JobSpec.model_validate(ECHO))
        uri = job_card.job_uri(record.operation_id)
        for _ in range(60):
            record = await service.refresh(record.operation_id)
            if record.state.final:
                break
            await asyncio.sleep(0.05)
        for _ in range(3):
            await asyncio.sleep(0)
        assert record.state == OperationState.COMPLETED
        assert announced and set(announced) == {uri}
        count = len(announced)
        await service.refresh(record.operation_id)
        await asyncio.sleep(0)
        assert len(announced) == count
        ended = job_card.snapshot(service, record)
        assert ended is not None and ended["phase"] == "ended" and ended["ended_at"]
        await service.close()

    asyncio.run(scenario())
    _ = mcp_types
