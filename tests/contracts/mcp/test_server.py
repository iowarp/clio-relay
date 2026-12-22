"""Relay's MCP surface through real MCP clients (LQ41, LQ43).

Every client here is a stock FastMCP client on top of the ``mcp`` SDK, with no
relay-specific code: legacy (initialize handshake), modern without the tasks
extension (multi-round-trip input), and modern with tasks.
"""

from __future__ import annotations

import asyncio
from typing import Any

import mcp_types
import pytest
from fastmcp import Client
from fastmcp_tasks.client import (
    call_tool_task,  # pyright: ignore[reportUnknownVariableType]
)
from fastmcp_tasks.client_models import (
    ClientGetTaskResult,
    GetTaskRequest,
    GetTaskRequestParams,
    UpdateTaskRequest,
    UpdateTaskRequestParams,
)

from clio_relay.jobs.records import OperationState
from clio_relay.surface.server import create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths
from clio_relay.testing.packages import PACKAGE_JOB, package_job

from ..conftest import add_site, answer_page

pytestmark = pytest.mark.release_platform("posix")

ECHO: dict[str, Any] = PACKAGE_JOB
LONG: dict[str, Any] = package_job(run_s=300)


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return structured  # pyright: ignore[reportUnknownVariableType]


def _dumped(request: Any) -> dict[str, Any]:
    if isinstance(request, dict):
        return dict(request)  # pyright: ignore[reportUnknownArgumentType]
    return request.model_dump(by_alias=True)


def _ask_answers(paths: RelayPaths) -> list[str | None]:
    service = RelayService(paths)
    return [ask.answered_by for ask in service.asks.all()]


def test_tools_are_the_verbs_and_operations(relay_paths: RelayPaths) -> None:
    async def scenario() -> None:
        for mode in ("auto", "legacy"):
            async with Client(create_server(relay_paths), mode=mode) as client:
                tools = {tool.name: tool for tool in await client.list_tools()}
                assert set(tools) == {
                    "describe",
                    "run",
                    "install",
                    "exec",
                    "exec_read",
                    "files",
                    "files_read",
                    "serve",
                    "packages",
                    "packages_read",
                    "runs_read",
                    "shutdown",
                    "cancel",
                    "site_clean",
                    "site_fact",
                    "vault",
                }
                for tool in tools.values():
                    listed = tool.model_dump(by_alias=True, mode="json", exclude_none=True)
                    # 2026-07-28 tasks are negotiated per call, not listed; 2025-11-25
                    # core tasks are not served, so no tool may claim them.
                    support = listed.get("execution", {}).get("taskSupport", "forbidden")
                    assert support == "forbidden", (mode, tool.name)

    asyncio.run(scenario())


def test_failed_job_is_an_error_result(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": package_job(exit_code=1)}, raise_on_error=False
            )
            assert result.is_error
            assert _structured(result)["state"] == "failed"

    asyncio.run(scenario())


@pytest.mark.usefixtures("stub_guard")
def test_refusals_are_typed(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, "guarded", policy="guarded")

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            missing = await client.call_tool(
                "run", {"site": "nope", "spec": ECHO}, raise_on_error=False
            )
            assert missing.is_error
            assert _structured(missing)["refusal"]["reason"] == "site_not_found"
            guarded = await client.call_tool(
                "exec", {"site": "guarded", "command": ["echo", "hi"]}, raise_on_error=False
            )
            assert _structured(guarded)["refusal"]["reason"] == "guard_unavailable"
            served = await client.call_tool(
                "serve",
                {"site": "guarded", "spec": {"job": ECHO, "ports": [{"name": "m", "port": 1}]}},
                raise_on_error=False,
            )
            assert _structured(served)["refusal"]["reason"] == "verb_not_implemented"

    asyncio.run(scenario())


def test_task_run_completes(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "fx", "spec": ECHO})
            record = RelayService(relay_paths).operation(task.task_id)
            assert record.task
            result = await task.result()
            assert result.is_error is False
            view = _structured(result)
            assert view["operation_id"] == task.task_id
            assert view["state"] == "completed"
            assert (await task.status()).status == "completed"

    asyncio.run(scenario())


def test_task_asks_with_input_required_and_takes_tasks_update(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, spend="always")

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "fx", "spec": ECHO})
            parked = await task.status()
            assert parked.status == "input_required"
            assert parked.input_requests is not None
            (ask_id,) = parked.input_requests
            request = parked.input_requests[ask_id]
            dumped = _dumped(request)
            answer = dumped["params"]["requestedSchema"]["properties"]["approve"]
            assert answer["type"] == "string"
            assert [item["const"] for item in answer["oneOf"]] == ["approve", "decline"]
            await client.session.send_request(
                UpdateTaskRequest(
                    params=UpdateTaskRequestParams(
                        task_id=task.task_id,
                        input_responses={
                            ask_id: {
                                "action": "accept",
                                "content": {"approve": "approve"},
                                "_meta": {"io.iowarp/approval": {"comment": "one node is enough"}},
                            }
                        },
                    )
                ),
                mcp_types.Result,
            )
            result = await task.result()
            assert _structured(result)["state"] == "completed"
            assert _structured(result)["asks"][0]["comment"] == "one node is enough"

    asyncio.run(scenario())
    assert _ask_answers(relay_paths) == ["tasks/update"]


def test_task_cancel(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "fx", "spec": LONG})
            assert (await task.status()).status == "working"
            await task.cancel()
            assert (await task.status()).status == "cancelled"
        record = RelayService(relay_paths).operation(task.task_id)
        assert record.state == OperationState.CANCELLED

    asyncio.run(scenario())


def test_task_outlives_the_server(relay_paths: RelayPaths) -> None:
    add_site(relay_paths, config={"queue_s": 0.5, "run_s": 1.0})

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "fx", "spec": ECHO})
            task_id = task.task_id
        async with Client(create_server(relay_paths), mode="auto") as client:
            status = "working"
            for _ in range(100):
                got = await client.session.send_request(
                    GetTaskRequest(params=GetTaskRequestParams(task_id=task_id)),
                    ClientGetTaskResult,
                )
                status = got.status
                if status == "completed":
                    break
                await asyncio.sleep(0.1)
            assert status == "completed"

    asyncio.run(scenario())


def test_client_without_elicitation_gets_a_typed_refusal_and_a_page(
    relay_paths: RelayPaths,
) -> None:
    add_site(relay_paths, spend="always")

    async def scenario() -> None:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": ECHO, "wait_s": 0}, raise_on_error=False
            )
            assert result.is_error
            refusal = _structured(result)["refusal"]
            assert refusal["reason"] == "needs_approval"
            (ask,) = refusal["data"]["asks"]
            assert ask["page"].startswith("http://127.0.0.1:")
            assert await asyncio.to_thread(answer_page, ask["page"]) == 200
            operation_id = refusal["data"]["operation_id"]
            changed = package_job(stdout="something-else")
            mismatch = await client.call_tool(
                "run",
                {"resume": operation_id, "site": "fx", "spec": changed, "wait_s": 0},
                raise_on_error=False,
            )
            assert mismatch.is_error
            assert _structured(mismatch)["refusal"]["reason"] == "approval_mismatch"
            resumed = await client.call_tool(
                "run", {"resume": operation_id, "site": "fx", "spec": ECHO, "wait_s": 30}
            )
            assert _structured(resumed)["state"] == "completed"

    asyncio.run(scenario())
