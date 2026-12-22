"""The Compute page: listing rules, action tokens, and each card action through the site store.

These run as a client that renders only the Basic catalog, which gets a card per
endpoint. The endpoint table a client with relay's catalog gets is in
``test_compute_table.py``.
"""

from __future__ import annotations

import asyncio

import pytest
from fastmcp import Client

from clio_relay.surface.a2ui import ACTIONS, TAB_URI
from clio_relay.surface.a2ui import tab as compute_tab
from clio_relay.surface.a2ui.dialog import passed
from clio_relay.surface.a2ui.newsite import draft_key
from clio_relay.surface.a2ui.surfaces import (
    CLOSE_DIALOG,
    REACHES,
    STEP_NEXT,
    STOP_TEST,
    TEST_ENDPOINT,
    TabState,
)
from clio_relay.surface.server import create_server
from clio_relay.surface.settings import RelayPaths

from ..conftest import add_site
from .a2ui_host import AD, TOOLS, Host, a2ui_client, basic_client, said


def test_plain_clients_see_the_tools_and_no_tab(relay_paths: RelayPaths) -> None:
    async def scenario() -> None:
        for mode in ("auto", "legacy"):
            async with Client(create_server(relay_paths), mode=mode) as client:
                assert {tool.name for tool in await client.list_tools()} == TOOLS
                uris = {str(item.uri) for item in await client.list_resources()}
                assert TAB_URI not in uris
                contents = await client.read_resource(TAB_URI)
                assert contents[0].mime_type == "text/plain"
                result = await client.call_tool("compute_probe_site", {}, raise_on_error=False)
                assert result.is_error

    asyncio.run(scenario())


def test_a2ui_clients_see_app_only_tools_that_refuse_without_a_token(
    relay_paths: RelayPaths,
) -> None:
    add_site(relay_paths)

    async def scenario() -> None:
        async with basic_client(relay_paths) as client:
            tools = {tool.name: tool for tool in await client.list_tools()}
            assert set(tools) == TOOLS | set(ACTIONS) | {REACHES}
            for name in (*ACTIONS, REACHES):
                assert (tools[name].meta or {}).get("ui", {}).get("visibility") == ["app"]
            for name in TOOLS:
                assert "visibility" not in (tools[name].meta or {}).get("ui", {})
            uris = {str(item.uri) for item in await client.list_resources()}
            assert TAB_URI in uris
            for args in ({}, {"token": "made-up"}):
                result = await client.call_tool("compute_probe_site", args, raise_on_error=False)
                assert result.is_error
                assert "out of date" in said(result)

            host = Host(client)
            await host.open()
            name, context = host.action("relay-sites", "s-fx-probe-button")
            result = await client.call_tool("compute_remove_site", context, raise_on_error=False)
            assert result.is_error, "a token is for one action only"
            again = await client.call_tool(name, context, raise_on_error=False)
            assert again.is_error, "a token misused once is spent"
            await host.open()
            name, context = host.action("relay-sites", "s-fx-probe-button")
            result = await client.call_tool(name, context, raise_on_error=False)
            assert not result.is_error
            again = await client.call_tool(name, context, raise_on_error=False)
            assert again.is_error, "a token is single use"

    asyncio.run(scenario())


def test_a_token_rendered_by_one_relay_is_spent_by_another_once(
    relay_paths: RelayPaths,
) -> None:
    """A host reads the tab over one connection and calls actions over others."""
    add_site(relay_paths)

    async def scenario() -> None:
        async with (
            basic_client(relay_paths) as reader,
            basic_client(relay_paths) as first,
            basic_client(relay_paths) as second,
        ):
            host = Host(reader)
            await host.open()
            name, context = host.action("relay-sites", "s-fx-edit")
            result = await first.call_tool(name, context, raise_on_error=False)
            assert not result.is_error, said(result)
            again = await second.call_tool(name, context, raise_on_error=False)
            assert again.is_error, "a token is single use across relays"
            # What one relay's action changed, the reader's next read shows.
            await host.open()
            assert "s-fx-edit-divider" in host.visible("relay-sites")
            assert "out of date" in host.text("relay-sites")

    asyncio.run(scenario())


def test_a_tested_worker_draft_stays_savable_after_its_token_is_scrubbed() -> None:
    draft = {
        "tab": "add-catalog",
        "site": "ares",
        "protocol": "worker",
        "config": {"worker": {"ssh_profile": "ares", "rendezvous": {"address": "", "token": ""}}},
    }
    state = TabState(
        add={"draft": draft, "test": {"state": "needs_sign_in", "key": draft_key(draft)}}
    )
    read_back = TabState.from_dict(state.to_dict())
    assert "token" not in read_back.add["draft"]["config"]["worker"]["rendezvous"]
    assert passed(read_back)


def test_add_dialog_test_runs_off_lock_shows_busy_status_and_stops_cleanly(
    relay_paths: RelayPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def slow_try_site(*_args: object, **_kwargs: object) -> tuple[str, str | None, object]:
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return ("unreachable", None, None)

    monkeypatch.setattr(compute_tab, "try_site", slow_try_site)

    async def scenario() -> None:
        async with a2ui_client(relay_paths, {**AD, "clioSchemas": "0.9.12"}) as client:
            host = Host(client)
            await host.open()
            await host.add()
            step1 = host.component("add-dialog")
            next_event = step1["confirm"]["action"]["event"]
            assert next_event["name"] == STEP_NEXT
            await host.call(
                STEP_NEXT,
                {
                    "token": next_event["context"]["token"],
                    "values": {"step": 1, "address": "demo-host"},
                },
            )
            dialog = host.component("add-dialog")
            test_action = dialog["confirm"]["action"]["event"]
            assert test_action["name"] == TEST_ENDPOINT
            values = {
                "step": 2,
                "address": "demo-host",
                "protocol": "ssh",
                "own": {"name": "demo"},
                "config": {"ssh": {"ssh_profile": "demo-host"}},
            }
            test_task = asyncio.create_task(
                client.call_tool(
                    TEST_ENDPOINT, {"token": test_action["context"]["token"], "values": values}
                )
            )
            await asyncio.wait_for(started.wait(), 5)
            await host.open()
            # Step 3 shows the test's status and Stop on its step list, not the dialog.
            live = host.component("add-test-steps")
            assert live["status"] == "running"
            assert "demo" in live["title"]
            assert live["stop"]["label"] == "Stop"
            stop_event = live["stop"]["action"]["event"]
            assert stop_event["name"] == STOP_TEST
            await asyncio.wait_for(client.call_tool(STOP_TEST, stop_event["context"]), 5)
            await asyncio.wait_for(cancelled.wait(), 5)
            await asyncio.wait_for(test_task, 5)
            await host.open()
            after = host.component("add-test-steps")
            assert after["status"] == "stopped"
            assert "stop" not in after

    asyncio.run(scenario())


def test_closing_add_dialog_cancels_test_and_never_reopens(
    relay_paths: RelayPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def slow_try_site(*_args: object, **_kwargs: object) -> tuple[str, str | None, object]:
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return ("ready", "ok", None)

    monkeypatch.setattr(compute_tab, "try_site", slow_try_site)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            step1 = host.component("add-dialog")
            next_event = step1["confirm"]["action"]["event"]
            await host.call(
                STEP_NEXT,
                {
                    "token": next_event["context"]["token"],
                    "values": {"step": 1, "address": "demo-host"},
                },
            )
            dialog = host.component("add-dialog")
            test_token = dialog["confirm"]["action"]["event"]["context"]["token"]
            close_event = dialog["onClose"]["event"]
            assert close_event["name"] == CLOSE_DIALOG
            values = {
                "step": 2,
                "address": "demo-host",
                "protocol": "ssh",
                "own": {"name": "demo"},
                "config": {"ssh": {"ssh_profile": "demo-host"}},
            }
            test_task = asyncio.create_task(
                client.call_tool(TEST_ENDPOINT, {"token": test_token, "values": values})
            )
            await asyncio.wait_for(started.wait(), 5)
            await asyncio.wait_for(client.call_tool(CLOSE_DIALOG, close_event["context"]), 5)
            await asyncio.wait_for(cancelled.wait(), 5)
            await asyncio.wait_for(test_task, 5)
            await host.open()
            assert not host.is_open("add-dialog")

    asyncio.run(scenario())


def test_another_relay_reads_testing_status_and_stops_test(
    relay_paths: RelayPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stop or Close on a second relay process cancels the first relay's in-flight test."""
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def slow_try_site(*_args: object, **_kwargs: object) -> tuple[str, str | None, object]:
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return ("ready", "ok", None)

    monkeypatch.setattr(compute_tab, "try_site", slow_try_site)
    monkeypatch.setattr(compute_tab, "TEST_CANCEL_POLL_S", 0.02)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as runner, a2ui_client(relay_paths) as reader:
            reader_host = Host(reader)
            await reader_host.open()
            await reader_host.add()
            step1 = reader_host.component("add-dialog")
            next_event = step1["confirm"]["action"]["event"]
            await reader_host.call(
                STEP_NEXT,
                {
                    "token": next_event["context"]["token"],
                    "values": {"step": 1, "address": "demo-host"},
                },
            )
            dialog = reader_host.component("add-dialog")
            test_token = dialog["confirm"]["action"]["event"]["context"]["token"]
            values = {
                "step": 2,
                "address": "demo-host",
                "protocol": "ssh",
                "own": {"name": "demo"},
                "config": {"ssh": {"ssh_profile": "demo-host"}},
            }
            test_task = asyncio.create_task(
                runner.call_tool(TEST_ENDPOINT, {"token": test_token, "values": values})
            )
            await asyncio.wait_for(started.wait(), 5)
            await reader_host.open()
            # A client before clio-schemas 0.9.12 gets the step list as text and a Stop button.
            assert "running" in reader_host.component("add-test-steps-s1")["text"]
            stop_event = reader_host.component("add-test-steps-stop")["action"]["event"]
            assert stop_event["name"] == STOP_TEST
            await asyncio.wait_for(reader.call_tool(STOP_TEST, stop_event["context"]), 5)
            await asyncio.wait_for(cancelled.wait(), 5)
            await asyncio.wait_for(test_task, 5)
            await reader_host.open()
            after = reader_host.component("add-test-steps")
            assert after["children"][0] == "add-test-steps-t"
            assert "Stopped testing" in reader_host.component("add-test-steps-t")["text"]
            assert "add-test-steps-stop" not in after["children"]

    asyncio.run(scenario())
