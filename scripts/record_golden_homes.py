"""Record relay homes the way released versions of relay leave them.

For each version in :data:`VERSIONS` this installs that release from PyPI into
its own venv with uv, then drives *that* release's ``clio-relay``, over its CLI
and its MCP server on stdio, in a fresh home, as a person would:

- a local site, ``here``, that asks before every job, with a finished run whose
  ask was answered, and a second run left waiting on its ask;
- an ssh site, ``fx``, on the fx-ssh fixture, with a finished run and a file put
  outside relay's directories.

Each home lands under ``OUT/<version>/home`` with ``OUT/<version>/golden.json``
saying what is in it. The homes hold absolute paths and point at the fixture's
key, so they are recorded where they are used, never committed.

The fixture is read from the env file ``CLIO_RELAY_FIXTURES_ENV`` names (written
by ``scripts/ares/fixtures.sh up``): ``FX_SSH_CONFIG`` holds a ``Host fx-ssh``
entry with its host, port, user and key.

Usage::

    uv run python scripts/record_golden_homes.py --out DIR [--version 2.0.0 ...]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

#: Released versions whose homes the current relay must open. 2.0.7 stands for
#: the latest release until 2.0.8 is on PyPI; then it becomes 2.0.8.
VERSIONS: tuple[str, ...] = ("2.0.0", "2.0.7")
FIXTURES_ENV = "CLIO_RELAY_FIXTURES_ENV"
DEFAULT_FIXTURES_ENV = Path.home() / "clio-relay-rework" / "state" / "w2-fixtures" / "fixtures.env"
SSH_HOST = "fx-ssh"
REMOTE_ROOT = ".clio-relay-golden"
FILES_ROOT = "clio-relay-golden-files"
FINAL = {"completed", "failed", "cancelled"}
WAIT_S = 180.0


class RecordError(RuntimeError):
    """A release did not do what a person would have seen it do."""


def fixtures_env_file(environ: dict[str, str] | None = None) -> Path:
    """Return the fixture env file: ``CLIO_RELAY_FIXTURES_ENV``, else the default."""
    value = (environ if environ is not None else dict(os.environ)).get(FIXTURES_ENV, "").strip()
    return Path(value).expanduser() if value else DEFAULT_FIXTURES_ENV


def read_fixtures_env(path: Path) -> dict[str, str]:
    """Read ``KEY=VALUE`` lines; ``#`` comments, ``export`` and quotes allowed."""
    found: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.removeprefix("export ").split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        found[key.strip()] = value
    return found


def fixture_ssh_config(path: Path) -> Path:
    """Return the fixture's ssh config, refusing when it has no fx-ssh."""
    if not path.is_file():
        raise RecordError(
            f"no fixture env file at {path}: start the fixtures (FX_SITES=ssh "
            f"scripts/ares/fixtures.sh up) and set {FIXTURES_ENV}"
        )
    values = read_fixtures_env(path)
    config = Path(values.get("FX_SSH_CONFIG", "")).expanduser()
    if not values.get("FX_SSH_CONFIG") or not config.is_file():
        raise RecordError(f"{path} names no readable FX_SSH_CONFIG")
    if f"Host {SSH_HOST}" not in config.read_text(encoding="utf-8"):
        raise RecordError(f"{config} has no {SSH_HOST}: start the fixtures with FX_SITES=ssh")
    return config


def remote_cleanup(ssh_config: Path) -> list[str]:
    """The command that removes what recording put on fx-ssh."""
    script = f"rm -rf {shlex.quote(REMOTE_ROOT)} {shlex.quote(FILES_ROOT)}"
    return ["ssh", "-F", str(ssh_config), "-o", "BatchMode=yes", SSH_HOST, script]


class Release:
    """One released relay, installed in its own venv, with its own home."""

    def __init__(self, version: str, root: Path) -> None:
        self.version = version
        self.root = root
        self.home = root / "home"
        self.config_dir = self.home / "config"
        self.state_dir = self.home / "state"
        self.venv = root / "venv"
        scripts = self.venv / ("Scripts" if os.name == "nt" else "bin")
        self.binary = scripts / ("clio-relay.exe" if os.name == "nt" else "clio-relay")

    def install(self) -> None:
        """Create the venv and install this release from PyPI."""
        uv = shutil.which("uv")
        if uv is None:
            raise RecordError("uv is not on PATH")
        python = f"{sys.version_info.major}.{sys.version_info.minor}"
        _check([uv, "venv", "--quiet", "--python", python, str(self.venv)])
        interpreter = self.venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        _check(
            [
                uv,
                "pip",
                "install",
                "--quiet",
                "--python",
                str(interpreter),
                f"clio-relay=={self.version}",
            ]
        )

    @property
    def env(self) -> dict[str, str]:
        """The environment this release runs in: only this home's relay settings."""
        env = {key: value for key, value in os.environ.items() if not key.startswith("CLIO_")}
        env.update(
            CLIO_RELAY_CONFIG_DIR=str(self.config_dir),
            CLIO_RELAY_STATE_DIR=str(self.state_dir),
            CLIO_RELAY_KEYRING="file",
        )
        return env

    def cli(self, *args: str) -> Any:
        """Run this release's CLI; return its JSON output, or its text."""
        done = _check([str(self.binary), *args], env=self.env, cwd=self.root)
        try:
            return json.loads(done.stdout)
        except ValueError:
            return done.stdout


def _check(
    command: list[str], *, env: dict[str, str] | None = None, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    done = subprocess.run(
        command, env=env, cwd=cwd, capture_output=True, text=True, timeout=600, check=False
    )
    if done.returncode != 0:
        raise RecordError(
            f"{shlex.join(command)} exited {done.returncode}\n{done.stdout}\n{done.stderr}"
        )
    return done


def _strings(value: Any, key: str) -> Iterator[str]:
    """Every string under ``key`` anywhere in a JSON value."""
    if isinstance(value, dict):
        for name, item in cast(dict[str, Any], value).items():
            if name == key and isinstance(item, str):
                yield item
            yield from _strings(item, key)
    elif isinstance(value, list):
        for item in cast(list[Any], value):
            yield from _strings(item, key)


def _structured(result: Any) -> dict[str, Any]:
    structured = getattr(result, "structured_content", None)
    if not isinstance(structured, dict):
        raise RecordError(f"no structured result: {result}")
    found = cast(dict[str, Any], structured)
    inner = found.get("result")
    return cast(dict[str, Any], inner) if isinstance(inner, dict) and len(found) == 1 else found


def _pending_asks(release: Release) -> list[dict[str, Any]]:
    listed = release.cli("asks", "list")
    if not isinstance(listed, list):
        raise RecordError(f"asks list printed no list: {listed}")
    return [cast(dict[str, Any], item) for item in cast(list[Any], listed)]


async def _run_waiting_on_ask(
    release: Release, client: Any, spec: dict[str, Any]
) -> tuple[str, str]:
    """Run on ``here``, which asks first; return the new ask's id and its operation's."""
    before = {str(ask["ask_id"]) for ask in _pending_asks(release)}
    await client.call_tool("run", {"site": "here", "spec": spec, "wait_s": 0}, raise_on_error=False)
    new = [ask for ask in _pending_asks(release) if str(ask["ask_id"]) not in before]
    if len(new) != 1 or not new[0].get("operation_id"):
        raise RecordError(f"{release.version}: a run on here did not wait on one ask: {new}")
    return str(new[0]["ask_id"]), str(new[0]["operation_id"])


async def _until_final(release: Release, client: Any, operation_id: str) -> dict[str, Any]:
    deadline = time.monotonic() + WAIT_S
    while True:
        described = _structured(
            await client.call_tool("describe", {"job": operation_id}, raise_on_error=False)
        )
        if described.get("state") in FINAL:
            return described
        if time.monotonic() > deadline:
            raise RecordError(f"{release.version}: {operation_id} never ended: {described}")
        await asyncio.sleep(1.0)


def _outcome(described: dict[str, Any]) -> dict[str, Any]:
    job = described.get("job")
    card = cast(dict[str, Any], job) if isinstance(job, dict) else {}
    return {
        "state": described.get("state"),
        "exit_code": described.get("exit_code"),
        "outcome": card.get("outcome"),
    }


async def _drive(release: Release) -> dict[str, Any]:
    from fastmcp import Client
    from fastmcp.client.transports import StdioTransport

    version = release.version
    note = f"{FILES_ROOT}/{version}/note.txt"
    content = f"written by clio-relay {version}\n"
    transport = StdioTransport(
        command=str(release.binary),
        args=["serve"],
        env=release.env,
        cwd=str(release.root),
        keep_alive=False,
        log_file=release.root / "serve.log",
    )
    async with Client(transport, mode="legacy", timeout=WAIT_S) as client:
        local = {"executable": "/bin/echo", "arguments": [f"golden-local-{version}"]}
        answered, local_op = await _run_waiting_on_ask(release, client, local)
        release.cli("asks", "answer", answered)
        local_done = await _until_final(release, client, local_op)

        remote = {"executable": "/bin/echo", "arguments": [f"golden-ssh-{version}"]}
        started = await client.call_tool(
            "run", {"site": "fx", "spec": remote, "wait_s": 0}, raise_on_error=False
        )
        ids = [item for item in _strings(_structured(started), "operation_id") if item]
        if not ids:
            raise RecordError(f"{version}: the ssh run returned no operation: {started}")
        ssh_done = await _until_final(release, client, ids[0])
        put = {
            "site": "fx",
            "op": "write",
            "path": f"~/{note}",
            "content": content,
            "overwrite": True,
        }
        wrote = await client.call_tool("files", put, raise_on_error=False)
        if wrote.is_error:
            raise RecordError(f"{version}: files write failed: {wrote}")

        later = {"executable": "/bin/echo", "arguments": [f"golden-pending-{version}"]}
        pending, pending_op = await _run_waiting_on_ask(release, client, later)
    states = {
        str(item["ask_id"]): item.get("state")
        for item in cast(list[dict[str, Any]], release.cli("asks", "list", "--all"))
    }
    return {
        "operations": {
            "local_done": {"id": local_op, **_outcome(local_done)},
            "ssh_done": {"id": ids[0], **_outcome(ssh_done)},
            "pending": {"id": pending_op},
        },
        "asks": {
            "answered": {"id": answered, "state": states.get(answered)},
            "pending": {"id": pending, "state": states.get(pending)},
        },
        "file": {"site": "fx", "path": f"~/{note}", "content": content},
    }


def _owners(release: Release) -> dict[str, Any]:
    """The ownership records the release left: each operation's owner, and its leases."""
    found: dict[str, Any] = {}
    operations = release.state_dir / "operations"
    for path in sorted(operations.glob("*.json")):
        data: Any = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            found[path.stem] = cast(dict[str, Any], data).get("owner")
    return {
        "operations": found,
        "leases": sorted(p.name for p in (operations / ".serves").glob("*") if p.is_file()),
    }


def record(version: str, out: Path, ssh_config: Path) -> dict[str, Any]:
    """Install ``version``, leave a home the way a person would, and describe it."""
    root = out / version
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    release = Release(version, root)
    release.install()
    release.cli(
        "site",
        "add",
        "here",
        "--adapter",
        "local",
        "--config",
        json.dumps({"scheduler": "none"}),
        "--policy",
        "open",
        "--spend",
        "always",
    )
    fx = {
        "ssh_profile": SSH_HOST,
        "ssh_config": str(ssh_config),
        "remote_dir": f"{REMOTE_ROOT}/{version}",
    }
    release.cli(
        "site",
        "add",
        "fx",
        "--adapter",
        "ssh",
        "--config",
        json.dumps(fx),
        "--policy",
        "open",
        "--spend",
        "never",
    )
    golden = asyncio.run(_drive(release))
    owners = _owners(release)
    limitations: list[str] = []
    if not any(owners["operations"].values()):
        limitations.append(f"{version} records no operation owner")
    golden.update(
        version=version,
        config_dir=str(release.config_dir),
        state_dir=str(release.state_dir),
        sites=["here", "fx"],
        owners=owners,
        limitations=limitations,
    )
    (root / "golden.json").write_text(json.dumps(golden, indent=2) + "\n", encoding="utf-8")
    return golden


def main(argv: list[str] | None = None) -> int:
    """Record one home per version under ``--out``."""
    parser = argparse.ArgumentParser(description="Record relay homes from released wheels.")
    parser.add_argument("--out", type=Path, required=True, help="Where the homes go")
    parser.add_argument(
        "--version",
        action="append",
        dest="versions",
        help="A released version; repeatable. All of VERSIONS when left out",
    )
    args = parser.parse_args(argv)
    try:
        ssh_config = fixture_ssh_config(fixtures_env_file())
        out = cast(Path, args.out).resolve()
        for version in cast(list[str] | None, args.versions) or list(VERSIONS):
            golden = record(version, out, ssh_config)
            print(f"recorded {version} in {out / version}")
            for limitation in golden["limitations"]:
                print(f"  {limitation}")
    except RecordError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
