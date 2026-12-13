"""The current relay opens the homes released relays left, in place.

``scripts/record_golden_homes.py`` installs each released version it lists from
PyPI and drives that release's own CLI and MCP server the way a person would: a
local site with a finished run, an ssh site on the fx-ssh fixture with a finished
run and a file put there, an answered ask and a pending one, and whatever
ownership record the release writes. The homes are recorded here, every run,
because they hold absolute paths and point at the fixture's key.

This checkout's relay then opens each home with nothing migrated by hand, and a
person who upgrades sees what they left: their sites, their operations with the
state and outcome they ended in, their files, their asks as they left them. The
operation the old release left waiting is taken over by this version once its ask
is answered, and ``site clean`` on the old ssh site breaks none of it.

Needs the fx-ssh fixture (``FX_SITES=ssh scripts/ares/fixtures.sh up``) and its
env file at ``$CLIO_RELAY_FIXTURES_ENV``, uv on PATH and PyPI. A missing fixture
fails, never skips.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any, cast

import pytest
from fastmcp import Client
from typer.testing import CliRunner

from clio_relay import __version__, cli
from clio_relay.sites.store import SiteStore
from clio_relay.surface.server import create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

pytestmark = pytest.mark.release_platform("posix")

ROOT = Path(__file__).resolve().parents[3]
RECORDER = ROOT / "scripts" / "record_golden_homes.py"
FINAL = {"completed", "failed", "cancelled"}


def _recorder() -> ModuleType:
    spec = importlib.util.spec_from_file_location("record_golden_homes", RECORDER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


recorder = _recorder()
VERSIONS = cast(tuple[str, ...], recorder.VERSIONS)

Golden = dict[str, Any]


@pytest.fixture(scope="session")
def golden(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Golden]]:
    """Record one home per released version, once, and clean the fixture after."""
    env_file = cast(Path, recorder.fixtures_env_file())
    try:
        ssh_config = cast(Path, recorder.fixture_ssh_config(env_file))
    except Exception as exc:
        pytest.fail(f"cannot record golden homes: {exc}", pytrace=False)
    out = tmp_path_factory.mktemp("golden-homes")
    try:
        done = subprocess.run(
            [sys.executable, str(RECORDER), "--out", str(out)],
            capture_output=True,
            text=True,
            timeout=3600,
            check=False,
        )
        if done.returncode != 0:
            pytest.fail(f"recording failed:\n{done.stdout}\n{done.stderr}", pytrace=False)
        yield {
            version: cast(Golden, json.loads((out / version / "golden.json").read_text()))
            for version in VERSIONS
        }
    finally:
        subprocess.run(
            cast(list[str], recorder.remote_cleanup(ssh_config)),
            capture_output=True,
            timeout=120,
            check=False,
        )


def _cli(paths: RelayPaths, *args: str) -> Any:
    env = {
        "CLIO_RELAY_CONFIG_DIR": str(paths.config_dir),
        "CLIO_RELAY_STATE_DIR": str(paths.state_dir),
        "CLIO_RELAY_KEYRING": "file",
    }
    result = CliRunner().invoke(cli.app, list(args), env=env)
    assert result.exit_code == 0, (args, result.output, result.exception)
    return json.loads(result.stdout)


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return cast(dict[str, Any], structured)


def _ended(described: dict[str, Any]) -> dict[str, Any]:
    job = described.get("job")
    card = cast(dict[str, Any], job) if isinstance(job, dict) else {}
    return {
        "state": described["state"],
        "exit_code": described.get("exit_code"),
        "outcome": card.get("outcome"),
    }


def _ask_states(paths: RelayPaths) -> dict[str, str]:
    rows = cast(list[dict[str, Any]], _cli(paths, "asks", "list", "--all"))
    return {str(row["ask_id"]): str(row["state"]) for row in rows}


async def _sees_what_was_left(paths: RelayPaths, home: Golden) -> None:
    """Describe the old operations and read the old file, over relay's MCP server."""
    operations = cast(dict[str, dict[str, Any]], home["operations"])
    put = cast(dict[str, str], home["file"])
    async with Client(create_server(paths), mode="legacy") as client:
        for name in ("local_done", "ssh_done"):
            recorded = operations[name]
            assert recorded["state"] == "completed", (name, recorded)
            described = _structured(
                await client.call_tool("describe", {"job": recorded["id"]}, raise_on_error=False)
            )
            assert described["operation_id"] == recorded["id"]
            assert _ended(described) == {
                key: recorded[key] for key in ("state", "exit_code", "outcome")
            }, name
            assert described["state"] in FINAL
        read = await client.call_tool(
            "files_read", {"site": put["site"], "op": "read", "path": put["path"]}
        )
        assert _structured(read)["text"] == put["content"]


async def _adopts(paths: RelayPaths, home: Golden) -> dict[str, Any]:
    """Answer the ask the old release left pending; this version takes the operation over."""
    pending = cast(dict[str, dict[str, Any]], home["asks"])["pending"]
    operation_id = str(cast(dict[str, dict[str, Any]], home["operations"])["pending"]["id"])
    service = RelayService(paths)
    try:
        before = service.operation(operation_id)
        assert before.state.value == "awaiting_input"
        service.answer(str(pending["id"]), "accept", {"approve": True}, by="golden")
        await service.advance(operation_id)
        owner = service.operation(operation_id).owner
        assert owner is not None and owner.version == __version__, owner
        for _ in range(120):
            record = await service.refresh(operation_id)
            if record.state.final:
                return {"state": record.state.value, "exit_code": record.exit_code}
            await asyncio.sleep(1.0)
        raise AssertionError(f"{operation_id} never ended after adoption")
    finally:
        await service.close()


@pytest.mark.parametrize("version", VERSIONS)
def test_this_relay_opens_a_released_home(golden: dict[str, Golden], version: str) -> None:
    home = golden[version]
    paths = RelayPaths(config_dir=Path(home["config_dir"]), state_dir=Path(home["state_dir"]))
    asks = cast(dict[str, dict[str, Any]], home["asks"])

    assert {site.id for site in SiteStore(paths.sites_file).list()} >= set(home["sites"])
    asyncio.run(_sees_what_was_left(paths, home))
    states = _ask_states(paths)
    assert states[str(asks["answered"]["id"])] == asks["answered"]["state"] == "accepted"
    assert states[str(asks["pending"]["id"])] == asks["pending"]["state"] == "pending"

    pending_op = str(cast(dict[str, dict[str, Any]], home["operations"])["pending"]["id"])
    left_by = cast(dict[str, Any], home["owners"])["operations"].get(pending_op)
    assert left_by is not None and left_by["version"] == version, left_by
    adopted = asyncio.run(_adopts(paths, home))
    assert adopted == {"state": "completed", "exit_code": 0}

    _cli(paths, "site", "clean", "fx", "--yes")
    assert {site.id for site in SiteStore(paths.sites_file).list()} >= set(home["sites"])
    asyncio.run(_sees_what_was_left(paths, home))
    after = _ask_states(paths)
    assert after[str(asks["answered"]["id"])] == "accepted"
    assert after[str(asks["pending"]["id"])] == "accepted"
