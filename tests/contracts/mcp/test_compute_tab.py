"""The Compute page: listing rules, action tokens, and each card action through the site store.

These run as a client that renders only the Basic catalog, which gets a card per
endpoint. The endpoint table a client with relay's catalog gets is in
``test_compute_table.py``.
"""

from __future__ import annotations

import asyncio

from fastmcp import Client

from clio_relay.surface.a2ui import ACTIONS, TAB_URI
from clio_relay.surface.a2ui.dialog import passed
from clio_relay.surface.a2ui.newsite import draft_key
from clio_relay.surface.a2ui.surfaces import REACHES, TabState
from clio_relay.surface.server import create_server
from clio_relay.surface.settings import RelayPaths

from ..conftest import add_site
from .a2ui_host import TOOLS, Host, basic_client, said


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
