"""run takes a JARVIS package: a bare command is refused at the MCP surface, in relay's words."""

from __future__ import annotations

import asyncio
from typing import Any

from fastmcp import Client

from clio_relay.guard.submission import run_refusal
from clio_relay.surface.server import create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

from ..conftest import add_site


def test_run_refuses_a_bare_command_in_relays_own_words(relay_paths: RelayPaths) -> None:
    add_site(relay_paths)
    bare = {"executable": "echo", "arguments": ["hello-relay"]}

    async def scenario() -> dict[str, Any]:
        async with Client(create_server(relay_paths), mode="legacy") as client:
            result = await client.call_tool(
                "run", {"site": "fx", "spec": bare}, raise_on_error=False
            )
            assert result.is_error
            structured = result.structured_content
            assert isinstance(structured, dict), result
            return structured["refusal"]

    refusal = asyncio.run(scenario())
    message, data = run_refusal("fx", "echo")
    assert refusal["reason"] == "policy_refused"
    assert refusal["message"] == message
    assert refusal["data"]["next_step"] == data["next_step"]
    assert RelayService(relay_paths).operations.all() == [], "a refused run records nothing"
