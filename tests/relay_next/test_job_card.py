"""A tool that confirms itself asks once, with the job's card; the card rides every carrier."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import mcp_types
import pytest
from fastmcp import Client
from fastmcp.client.elicitation import ElicitResult
from fastmcp.client.transports import FastMCPTransport
from fastmcp_tasks.client import (
    call_tool_task,  # pyright: ignore[reportUnknownVariableType]
)

from clio_relay.adapters.hooks import ASK_META, CHOICE_META, ask_text
from clio_relay.jobs.handles import JobHandle
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.spec import JobSpec
from clio_relay.links import LinkEvent, LinkPath
from clio_relay.surface import confirm, held_services, job_card, job_watch
from clio_relay.surface.server import RelayServer, create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

from .conftest import add_site

ECHO: dict[str, Any] = {"executable": "echo", "arguments": ["hello-relay"]}
LONG: dict[str, Any] = {"executable": "sleep", "arguments": ["300"]}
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


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return structured  # pyright: ignore[reportUnknownVariableType]


def _client(server: Any, mode: str, person: Person | None) -> Client[Any]:
    if mode == "legacy":
        return Client(server, mode="legacy", elicitation_handler=person)
    return NoTasksClient(server, elicitation_handler=person)


def _the_card(person: Person) -> Any:
    (params,) = person.shown
    schema = params.requested_schema
    assert [item["const"] for item in schema["properties"]["approve"]["oneOf"]] == [
        "approve",
        "decline",
    ]
    return params


@pytest.fixture
def rounds(monkeypatch: pytest.MonkeyPatch) -> list[mcp_types.InputRequiredResult]:
    """Every modern input request the client received, as it parsed it off the wire."""
    import fastmcp.client.client as mcp_client

    seen: list[mcp_types.InputRequiredResult] = []
    driver: Any = vars(mcp_client)["run_input_required_driver"]

    async def recording(first: mcp_types.InputRequiredResult, *args: Any, **kwargs: Any) -> Any:
        seen.append(first)
        return await driver(first, *args, **kwargs)

    monkeypatch.setattr(mcp_client, "run_input_required_driver", recording)
    return seen


def _job_on(params: Any, mode: str, seen: list[mcp_types.InputRequiredResult]) -> Any:
    """The card's job, from the elicitation's ``_meta`` or, modern, the result's."""
    if mode == "legacy":
        shown: dict[str, Any] = dict(params.meta or {})
        return shown[job_card.JOB_META]
    (first,) = seen
    assert params.meta is None
    meta: dict[str, Any] = dict(first.meta or {})
    found: Any = meta[job_card.JOB_META]
    return found


def test_the_confirming_tools_say_so(relay_paths: RelayPaths) -> None:
    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            tools = {tool.name: tool for tool in await client.list_tools()}
        for name, tool in tools.items():
            declared = (tool.meta or {}).get(job_card.CONFIRM_META)
            expected = (
                job_card.CONFIRM_TOOL
                if name in ("run", "serve", "exec", "site_clean", "site_fact", "cancel")
                else None
            )
            assert declared == expected, name

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["legacy", "modern"])
@pytest.mark.parametrize("spend", ["never", "always"])
def test_a_flagged_run_asks_once_with_its_card(
    relay_paths: RelayPaths, mode: str, spend: str, rounds: list[mcp_types.InputRequiredResult]
) -> None:
    add_site(relay_paths, spend=spend)
    person = Person()

    async def scenario() -> None:
        async with _client(create_server(relay_paths), mode, person) as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": ECHO, "wait_s": 30}, meta=FLAG
            )
            view = _structured(result)
            assert view["state"] == "completed", view
            assert view["job"]["phase"] == "ended"
            assert view["job"]["outcome"] == "succeeded"

    asyncio.run(scenario())
    params = _the_card(person)
    assert "left this call's confirm to relay" in params.message
    (asked,) = RelayService(relay_paths).asks.all()
    assert params.message == ask_text(asked) != asked.message
    card = _job_on(params, mode, rounds)
    assert card["phase"] == "planned"
    assert card["site"] == {"id": "fx", "label": "fx"}
    assert [c["id"] for c in card["components"]] == ["job"]
    assert card["components"][0]["state"] == "planned"
    asks = RelayService(relay_paths).asks.all()
    assert [ask.binding["kind"] for ask in asks] == [confirm.CARD_KIND]


def test_an_unflagged_run_asks_as_before(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)
    person = Person()

    async def scenario() -> None:
        async with _client(create_server(relay_paths), "legacy", person) as client:
            result = await client.call_tool("run", {"site": "fx", "spec": ECHO, "wait_s": 30})
            assert _structured(result)["state"] == "completed"
            assert job_card.CONFIRM_META not in (result.meta or {})

    asyncio.run(scenario())
    assert person.shown == []


def test_a_declined_card_cancels_the_job(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)
    person = Person(action="decline")

    async def scenario() -> None:
        async with _client(create_server(relay_paths), "legacy", person) as client:
            result = await client.call_tool("run", {"site": "fx", "spec": ECHO}, meta=FLAG)
            view = _structured(result)
            assert view["state"] == "cancelled"
            assert view["error"] is None
            assert view["declined"]["operation_id"] == view["operation_id"]
            assert view["job"]["outcome"] == "declined"

    asyncio.run(scenario())


def test_a_flagged_run_without_forms_is_refused_and_nothing_runs(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": ECHO}, meta=FLAG, raise_on_error=False
            )
            assert result.is_error
            refusal = _structured(result)["refusal"]
            assert refusal["reason"] == "needs_approval"
            operation_id = refusal["data"]["operation_id"]
            again = await client.call_tool(
                "run",
                {"resume": operation_id, "site": "fx", "spec": ECHO, "wait_s": 0},
                meta=FLAG,
                raise_on_error=False,
            )
            assert again.is_error
            assert _structured(again)["refusal"]["reason"] == "needs_approval"

    asyncio.run(scenario())
    service = RelayService(relay_paths)
    (record,) = service.operations.all()
    assert record.state == OperationState.AWAITING_INPUT
    assert record.handle is None


def test_a_flagged_resume_after_the_answer_says_no_confirm_was_needed(
    relay_paths: RelayPaths,
) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": ECHO}, meta=FLAG, raise_on_error=False
            )
            refusal = _structured(result)["refusal"]
            (shown,) = refusal["data"]["asks"]
            RelayService(relay_paths).answer(
                shown["ask_id"], "accept", {"approve": "approve"}, by="test"
            )
            resumed = await client.call_tool(
                "run",
                {
                    "resume": refusal["data"]["operation_id"],
                    "site": "fx",
                    "spec": ECHO,
                    "wait_s": 30,
                },
                meta=FLAG,
            )
            assert _structured(resumed)["state"] == "completed"
            assert (resumed.meta or {})[job_card.CONFIRM_META] == job_card.CONFIRM_NOT_NEEDED

    asyncio.run(scenario())


@pytest.mark.parametrize("answer", ["approve", "decline"])
def test_a_flagged_exec_asks_once_for_that_command(relay_paths: RelayPaths, answer: str) -> None:
    add_site(relay_paths)
    person = Person({"approve": answer})

    async def scenario() -> None:
        async with _client(create_server(relay_paths), "modern", person) as client:
            result = await client.call_tool(
                "exec", {"site": "fx", "command": ["echo", "hi"]}, meta=FLAG, raise_on_error=False
            )
            view = _structured(result)
            if answer == "approve":
                assert view["stdout"] == "hi\n"
                assert view["ask_id"]
            else:
                assert not result.is_error
                assert view["declined"]["not_done"] == "Relay did not run the command."
                assert view["declined"]["operation_id"] is None
            plain = await client.call_tool("exec", {"site": "fx", "command": ["echo", "hi"]})
            assert _structured(plain)["stdout"] == "hi\n"

    asyncio.run(scenario())
    params = _the_card(person)
    (ask,) = RelayService(relay_paths).asks.all()
    assert params.message == ask_text(ask) and "echo hi" in params.message
    assert ask.binding["kind"] == confirm.EXEC_CONFIRM_KIND
    assert ask.completed_at is not None


@pytest.mark.parametrize("mode", ["legacy", "modern"])
def test_a_flagged_cancel_asks_once_with_the_card(
    relay_paths: RelayPaths, mode: str, rounds: list[mcp_types.InputRequiredResult]
) -> None:
    add_site(relay_paths)
    person = Person()

    async def scenario() -> None:
        async with _client(create_server(relay_paths), mode, person) as client:
            started = await client.call_tool("run", {"site": "fx", "spec": LONG, "wait_s": 0})
            operation_id = _structured(started)["operation_id"]
            assert person.shown == []
            cancelled = await client.call_tool("run", {"cancel": operation_id}, meta=FLAG)
            assert _structured(cancelled)["state"] == "cancelled"
            again = await client.call_tool("run", {"cancel": operation_id}, meta=FLAG)
            assert (again.meta or {})[job_card.CONFIRM_META] == job_card.CONFIRM_NOT_NEEDED

    asyncio.run(scenario())
    params = _the_card(person)
    assert params.message.startswith("Cancel op_")
    assert _job_on(params, mode, rounds)["phase"] in ("queued", "running")


def test_a_guarded_sites_running_job_asks_before_its_cancel(
    relay_paths: RelayPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unflagged, the end of a running job on a guarded site still asks, with what it ends."""
    add_site(relay_paths, policy="guarded", spend="always")
    service = RelayService(relay_paths)
    started = datetime.now(UTC) - timedelta(minutes=72)
    record = OperationRecord(
        operation_id="op_held",
        kind="run",
        site="fx",
        adapter="fixture",
        spec=LONG,
        spec_digest="d",
        state=OperationState.RUNNING,
        handle=JobHandle(adapter="fixture", native_id="30561"),
        result={
            "started_at": started.isoformat(),
            "charge": {"site": "fx", "nodes": 9, "node_hours": 63.0},
        },
    )
    service.operations.put(record.operation_id, record)
    ended: list[str] = []

    async def _cancel(self: RelayService, operation_id: str) -> OperationRecord:
        ended.append(operation_id)
        found = self.operation(operation_id)
        found.move(OperationState.CANCELLED)
        self.operations.put(operation_id, found)
        return found

    monkeypatch.setattr(RelayService, "cancel", _cancel)
    person = Person()

    async def scenario() -> None:
        async with _client(create_server(relay_paths), "legacy", person) as client:
            result = await client.call_tool("cancel", {"operation": "op_held"})
            assert _structured(result)["state"] == "cancelled"

    asyncio.run(scenario())
    message = _the_card(person).message
    assert "scheduler job 30561" in message and "1 h 12 min on 9 nodes" in message
    assert "10.8 node-hours" in message and "guarded" in message
    assert ended == ["op_held"]


def test_the_card_folds_the_running_services_choice(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, config={"queue_s": 0.1, "run_s": 0.1})

    async def scenario() -> None:
        service = RelayService(relay_paths)
        pilot = OperationRecord(
            operation_id="op_pilot",
            kind="serve",
            site="fx",
            adapter="fixture",
            spec={"job": {"executable": "pvserver"}},
            spec_digest="d",
            state=OperationState.RUNNING,
            caller=service.caller(),
        )
        service.operations.put(pilot.operation_id, pilot)
        cancelled: list[str] = []

        async def _cancel(operation_id: str) -> OperationRecord:
            cancelled.append(operation_id)
            record = service.operation(operation_id)
            record.move(OperationState.CANCELLED)
            return record

        service.cancel = _cancel  # type: ignore[method-assign]
        record = await service.start_run("fx", JobSpec.model_validate(ECHO), confirm=True)
        (ask,) = service.outstanding(record)
        assert "pvserver" in ask_text(ask) and "op_pilot" not in ask_text(ask)
        schema = ask.requested_schema or {}
        assert schema["properties"][held_services.FIELD]["default"] == held_services.KEEP
        # The card shows in place of the message, so the field itself names the service.
        assert "pvserver" in schema["properties"][held_services.FIELD]["description"]
        assert "op_pilot" not in schema["properties"][held_services.FIELD]["description"]
        assert held_services.ask_ids(service.operation(record.operation_id)) == set()
        content = {"approve": "approve", held_services.FIELD: held_services.END}
        service.answer(ask.ask_id, "accept", content, by="test")
        record = await service.advance(record.operation_id)
        assert record.state not in (OperationState.AWAITING_INPUT, OperationState.FAILED)
        assert cancelled == ["op_pilot"]
        await service.close()

    asyncio.run(scenario())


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
        record = await service.start_run("fx", JobSpec.model_validate(ECHO), confirm=True)
        (ask,) = service.outstanding(record)
        status = await RelayServer(service).tasks.task_result(record)
        assert status.status == "input_required"
        assert ask.ask_id in (status.input_requests or {})
        meta = status.model_dump(by_alias=True, mode="json", exclude_none=True)["_meta"]
        assert meta[job_card.JOB_META]["operation_id"] == record.operation_id
        own = ask.meta or {}
        assert meta[ASK_META][ask.ask_id] == own[ASK_META][ask.ask_id]
        approve = meta[CHOICE_META][ask.ask_id]["approve"]
        assert approve == own[CHOICE_META][ask.ask_id]["approve"]
        assert approve["title"] and all(item["description"] for item in approve["options"])
        await service.cancel(record.operation_id)
        await service.close()

    asyncio.run(scenario())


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


def test_a_services_link_reaches_its_card_the_moment_it_changes(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        service = RelayService(relay_paths)
        record = OperationRecord(
            operation_id="op_view",
            kind="serve",
            site="fx",
            adapter="fixture",
            spec={"job": {"executable": "pvserver"}},
            spec_digest="d",
            state=OperationState.RUNNING,
            caller=service.caller(),
            result={"endpoint": {"local_port": 11111}},
        )
        service.operations.put(record.operation_id, record)
        first = job_card.snapshot(service, service.operation("op_view"))
        assert first is not None and first["link"] is None

        lost = LinkPath(
            requested="stcp",
            carrying="stcp",
            state="reconnecting",
            since="2030-01-01T00:00:00.000Z",
            event=LinkEvent(at="2030-01-01T00:00:00.000Z", error="lost the rendezvous host"),
        )
        job_watch.link_changed(service, "op_view", lost)
        card = job_card.snapshot(service, service.operation("op_view"))
        assert card is not None and card["revision"] > first["revision"]
        assert card["link"]["state"] == "reconnecting"
        assert card["link"]["since"] == "2030-01-01T00:00:00.000Z"
        assert "connecting again on the same desktop port" in card["link"]["note"]

        back = lost.model_copy(update={"state": "up", "since": "2030-01-01T00:00:09.000Z"})
        job_watch.link_changed(service, "op_view", back)
        again = job_card.snapshot(service, service.operation("op_view"))
        assert again is not None and again["link"]["state"] == "up"
        endpoint = (service.operation("op_view").result or {})["endpoint"]
        assert endpoint["local_port"] == 11111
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
