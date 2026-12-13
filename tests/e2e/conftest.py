"""What every journey shares: a fresh relay home, relay's own CLI, and an MCP session.

A journey drives relay the way CLIO does. It starts the installed ``clio-relay``
entry point as an MCP server over stdio from a fresh home, adds its sites with
``clio-relay site add`` as a person would, and makes real tool calls. It asserts
what the person sees: the operation's state and outcome, the bytes that came
back, the ask that appeared. It never reaches into relay's objects.

The fixture sites (``scripts/ares/fixtures.sh up``) name themselves in the env
file ``CLIO_RELAY_FIXTURES_ENV`` points at. A journey that needs them fails when
it is missing: a journey is never skipped.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import pytest
from fastmcp import Client
from fastmcp.client.transports import StdioTransport


def relay_command() -> list[str]:
    """Return the argv of the installed ``clio-relay`` beside the running Python."""
    scripts = Path(sys.executable).parent
    name = "clio-relay.exe" if os.name == "nt" else "clio-relay"
    if (scripts / name).is_file():
        return [str(scripts / name)]
    return [sys.executable, "-m", "clio_relay"]


@dataclass(frozen=True)
class RelayHome:
    """One person's relay: its config and state directories and the environment it runs in."""

    root: Path
    extra_env: dict[str, str] = field(default_factory=dict[str, str])

    @property
    def config_dir(self) -> Path:
        return self.root / "config"

    @property
    def state_dir(self) -> Path:
        return self.root / "state"

    def env(self) -> dict[str, str]:
        """Return the environment relay runs in: this home, and nothing from the runner's."""
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("CLIO_RELAY_") or key == "CLIO_RELAY_FIXTURES_ENV"
        }
        env["CLIO_RELAY_CONFIG_DIR"] = str(self.config_dir)
        env["CLIO_RELAY_STATE_DIR"] = str(self.state_dir)
        env.update(self.extra_env)
        return env

    def cli(self, *args: str, check: bool = True, timeout: float = 120) -> Any:
        """Run ``clio-relay <args>`` in this home and return its JSON output, or its text."""
        done = subprocess.run(
            [*relay_command(), *args],
            env=self.env(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if check and done.returncode != 0:
            raise AssertionError(f"clio-relay {' '.join(args)} exited {done.returncode}:\n{done}")
        text = done.stdout.strip()
        return json.loads(text) if text.startswith(("{", "[")) else text

    def add_site(
        self,
        site_id: str,
        adapter: str,
        config: Mapping[str, Any],
        *,
        policy: str = "open",
        spend: str = "never",
    ) -> Any:
        """Add a site with ``clio-relay site add``, as a person would."""
        return self.cli(
            "site",
            "add",
            site_id,
            "--adapter",
            adapter,
            "--config",
            json.dumps(dict(config)),
            "--policy",
            policy,
            "--spend",
            spend,
        )


@pytest.fixture
def relay_home(tmp_path: Path) -> RelayHome:
    """Return a fresh relay home under the test's own directory."""
    home = RelayHome(tmp_path / "relay")
    home.config_dir.mkdir(parents=True)
    home.state_dir.mkdir(parents=True)
    return home


@asynccontextmanager
async def relay_session(home: RelayHome, *, timeout_s: float = 600) -> AsyncGenerator[Client[Any]]:
    """Start relay over stdio in ``home`` and yield an MCP client connected to it."""
    command = relay_command()
    transport = StdioTransport(
        command=command[0],
        args=[*command[1:], "serve"],
        env=home.env(),
        cwd=str(home.root),
        keep_alive=False,
    )
    async with Client(transport, timeout=timeout_s) as client:
        yield client


def structured(result: Any) -> dict[str, Any]:
    """Return a tool result's structured content: what CLIO reads and shows the person."""
    data = result.structured_content
    assert isinstance(data, dict), result
    return cast(dict[str, Any], data)


async def call(client: Client[Any], tool: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Call ``tool`` and return its structured content, whether it succeeded or was refused."""
    result = await client.call_tool(tool, dict(arguments), raise_on_error=False)
    return structured(result)


def fixtures_env() -> dict[str, str]:
    """Return the fixture sites' env file as a mapping; fail when the sites are not up."""
    named = os.environ.get("CLIO_RELAY_FIXTURES_ENV")
    if not named or not Path(named).is_file():
        pytest.fail("the fixture sites are not up: run scripts/ares/fixtures.sh up first")
    values: dict[str, str] = {}
    for line in Path(named).read_text(encoding="utf-8").splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and not key.startswith("#"):
            values[key.removeprefix("export ").strip()] = value.strip().strip("'\"")
    return values
