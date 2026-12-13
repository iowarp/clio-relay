"""Relay's wire, checked against the code and files that consume it.

The consumers are vendored verbatim under ``tests/contracts/consumers/`` by
``scripts/refresh_consumer_contracts.py``. Where a consumer is Python, its own
functions and constants are loaded from the vendored source with :mod:`ast` and
run over what relay really writes and answers, so a refresh carries the new
expectations. What a person reviewed is in ``consumers/expectations.json``.

Consumed here:

- the marketplace's ``tools.json`` and ``mcp.json`` (relay's own ``ai.iowarp.clio``
  catalog is the one the marketplace copies);
- CLIO's ``gact/routes/compute.py`` (``sites.yaml`` and the job card);
- CLIO's ``gact/relay_quit.py`` (the ``shutdown`` tool's ``relay.shutdown.v1``);
- CLIO's ``tools/mcp_extension_registry.py`` and ``gact/protocol/constants.py``
  (the extensions CLIO declares to relay).
"""

from __future__ import annotations
import __future__

import ast
import asyncio
import hashlib
import json
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import mcp_types
import pytest
import yaml
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp_tasks.client import (
    call_tool_task,  # pyright: ignore[reportUnknownVariableType]
)
from mcp.client.extension import advertise
from typer.testing import CliRunner

from clio_relay import cli
from clio_relay.adapters.hooks import ASK_META, CHOICE_META, READS_ASK_META
from clio_relay.jobs.spec import JobSpec
from clio_relay.serve.desktop import CONNECTOR_PIDFILE
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface import job_card
from clio_relay.surface.a2ui import EXTENSION_ID, TAB_URI
from clio_relay.surface.a2ui.components import COMPONENTS
from clio_relay.surface.a2ui.protocol import MIME_TYPE, RELAY_CATALOG_ID
from clio_relay.surface.a2ui.saved import SAVED_ENV, saved_file
from clio_relay.surface.server import RelayServer, create_server
from clio_relay.surface.service import RelayService
from clio_relay.surface.settings import RelayPaths

ROOT = Path(__file__).resolve().parents[3]
CONSUMERS = ROOT / "tests" / "contracts" / "consumers"
MARKETPLACE = "iowarp/clio-agent-marketplace"
AGENT = "iowarp/clio-agent"
PLUGIN = "plugins/clio-relay"
COMPUTE_CATALOG = ROOT / "plugin" / "ai.iowarp.clio" / "a2ui" / "clio-relay-compute"
COMPUTE = "src/clio_agent/gact/routes/compute.py"
RELAY_QUIT = "src/clio_agent/gact/relay_quit.py"
REGISTRY = "src/clio_agent/tools/mcp_extension_registry.py"
CONSTANTS = "src/clio_agent/gact/protocol/constants.py"
GIVEN: dict[str, Any] = {"Any": Any, "Mapping": Mapping, "datetime": datetime, "UTC": UTC}
GIVEN["Path"] = Path


def _json(path: Path) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))


MANIFEST = _json(CONSUMERS / "MANIFEST.json")
EXPECTATIONS = _json(CONSUMERS / "expectations.json")
GAPS = cast(dict[str, dict[str, str]], EXPECTATIONS["known_gaps"])


def vendored(repo: str, path: str) -> Path:
    """Return the vendored copy of ``repo``'s ``path``."""
    suffix = str(MANIFEST["py_suffix"]) if path.endswith(".py") else ""
    return CONSUMERS.joinpath(*repo.split("/"), *f"{path}{suffix}".split("/"))


def _manifest_files() -> Iterator[tuple[str, str, str]]:
    for repo, recorded in cast(dict[str, dict[str, Any]], MANIFEST["consumers"]).items():
        for path, blob in cast(dict[str, str], recorded["files"]).items():
            yield repo, path, blob


def _blob(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def _defined(node: ast.stmt) -> str | None:
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return node.name
    if isinstance(node, ast.Assign) and len(node.targets) == 1:
        target = node.targets[0]
        return target.id if isinstance(target, ast.Name) else None
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
        return node.target.id
    return None


def _tree(repo: str, path: str) -> ast.Module:
    return ast.parse(vendored(repo, path).read_text(encoding="utf-8"))


def _top(repo: str, path: str, name: str) -> ast.stmt:
    for node in _tree(repo, path).body:
        if _defined(node) == name:
            return node
    raise AssertionError(
        f"{repo} {path} no longer defines {name}: read the new code and update this contract"
    )


def consumer(repo: str, path: str, *names: str) -> dict[str, Any]:
    """Run the named top-level definitions of a vendored consumer file; return them."""
    module = ast.Module(body=[_top(repo, path, name) for name in names], type_ignores=[])
    flags = __future__.annotations.compiler_flag
    code = compile(module, str(vendored(repo, path)), "exec", flags=flags, dont_inherit=True)
    namespace: dict[str, Any] = dict(GIVEN)
    exec(code, namespace)
    return namespace


def _constants(repo: str, path: str, prefix: str) -> dict[str, str]:
    """The module's top-level string constants whose value starts with ``prefix``."""
    found: dict[str, str] = {}
    for node in _tree(repo, path).body:
        name = _defined(node)
        value = getattr(node, "value", None)
        if name and isinstance(value, ast.Constant) and isinstance(value.value, str):
            text = value.value
            if text.startswith(prefix):
                found[name] = text
    return found


def _structured(result: Any) -> dict[str, Any]:
    structured = result.structured_content
    assert isinstance(structured, dict), result
    return cast(dict[str, Any], structured)


def _paths(tmp_path: Path) -> RelayPaths:
    return RelayPaths(config_dir=tmp_path / "config", state_dir=tmp_path / "state")


def _add(paths: RelayPaths, data: dict[str, Any]) -> SiteEntry:
    return SiteStore(paths.sites_file).add(SiteEntry.model_validate(data))


class NoTasksClient(Client[FastMCPTransport]):
    """A modern client that does not opt into the tasks extension."""

    _auto_internal_extensions = False


# The vendored files


def test_the_vendored_files_are_the_reviewed_ones() -> None:
    reviewed = cast(dict[str, dict[str, str]], EXPECTATIONS["reviewed"])
    listed = list(_manifest_files())
    assert listed, "MANIFEST.json lists no consumer files"
    for repo, path, blob in listed:
        assert _blob(vendored(repo, path).read_bytes()) == blob, (
            f"the vendored {repo} {path} is not the manifest's blob: "
            "run scripts/refresh_consumer_contracts.py"
        )
        assert reviewed.get(repo, {}).get(path) == blob, (
            f"{repo} {path} changed to blob {blob}: re-read it, update this contract if what "
            "it reads changed, then record the blob in consumers/expectations.json"
        )
    assert {(repo, path) for repo, path, _ in listed} == {
        (repo, path) for repo, files in reviewed.items() for path in files
    }, "expectations.json reviews a file the manifest no longer lists"


# The marketplace's tools.json and mcp.json


def _relay_tools(paths: RelayPaths) -> dict[str, dict[str, Any]]:
    async def listed() -> dict[str, dict[str, Any]]:
        async with Client(create_server(paths), mode="legacy") as client:
            tools = await client.list_tools()
        return {
            tool.name: tool.model_dump(by_alias=True, mode="json", exclude_none=True)
            for tool in tools
        }

    return asyncio.run(listed())


def _resolve(schema: dict[str, Any], root: dict[str, Any]) -> dict[str, Any]:
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        defs = cast(dict[str, Any], root.get("$defs") or {})
        return cast(dict[str, Any], defs.get(ref.removeprefix("#/$defs/")) or {})
    return schema


def _types(schema: dict[str, Any], root: dict[str, Any]) -> set[str]:
    schema = _resolve(schema, root)
    found: set[str] = set()
    kind = schema.get("type")
    if isinstance(kind, str):
        found.add(kind)
    elif isinstance(kind, list):
        found.update(str(item) for item in cast(list[Any], kind))
    elif "$ref" in schema or "properties" in schema:
        found.add("object")
    for key in ("anyOf", "oneOf"):
        for part in cast(list[Any], schema.get(key) or []):
            if isinstance(part, dict):
                found |= _types(cast(dict[str, Any], part), root)
    return found


def test_every_tool_the_marketplace_lists_is_relays(tmp_path: Path) -> None:
    listed = _json(vendored(MARKETPLACE, f"{PLUGIN}/tools.json"))
    tools = _relay_tools(_paths(tmp_path))
    for tool in cast(list[dict[str, Any]], listed["tools"]):
        name = str(tool["name"])
        assert name in tools, f"the marketplace lists {name}, which relay no longer has"
        theirs = cast(dict[str, Any], tool.get("inputSchema") or {})
        ours = cast(dict[str, Any], tools[name].get("inputSchema") or {})
        sent = cast(dict[str, Any], theirs.get("properties") or {})
        accepted = cast(dict[str, Any], ours.get("properties") or {})
        for prop, schema in sent.items():
            assert prop in accepted, f"{name} no longer accepts {prop}, which CLIO may send"
            want = _types(cast(dict[str, Any], schema), theirs)
            have = _types(cast(dict[str, Any], accepted[prop]), ours)
            if "number" in have:
                have.add("integer")
            if want and have:
                assert want <= have, f"{name}.{prop}: CLIO sends {want}, relay takes {have}"
        required = set(cast(list[str], ours.get("required") or []))
        assert required <= set(sent), (
            f"{name} requires {sorted(required - set(sent))}, which CLIO does not know"
        )
        hints = cast(dict[str, Any], tool.get("annotations") or {})
        if "readOnlyHint" in hints:
            own = cast(dict[str, Any], tools[name].get("annotations") or {})
            assert own.get("readOnlyHint", False) is hints["readOnlyHint"], name


# What relay does with each variable mcp.json sets, given the value it would have.
ENV_READERS: dict[str, Callable[[str], bool]] = {
    "CLIO_RELAY_CONFIG_DIR": lambda value: (
        RelayPaths.from_env({"CLIO_RELAY_CONFIG_DIR": value}).config_dir == Path(value)
    ),
    "CLIO_RELAY_STATE_DIR": lambda value: (
        RelayPaths.from_env({"CLIO_RELAY_STATE_DIR": value}).state_dir == Path(value)
    ),
    "CLIO_RELAY_GRANT_FILE_GLOBUS": lambda value: (
        RelayPaths.from_env({"CLIO_RELAY_GRANT_FILE_GLOBUS": value}).grant_files.get("globus")
        == Path(value)
    ),
    SAVED_ENV: lambda value: saved_file({SAVED_ENV: value}) == Path(value),
}


def test_the_marketplace_starts_relay_and_relay_reads_its_env(tmp_path: Path) -> None:
    declared = _json(vendored(MARKETPLACE, f"{PLUGIN}/mcp.json"))
    servers = cast(dict[str, dict[str, Any]], declared["mcpServers"])
    assert servers, "mcp.json declares no server"
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    scripts = cast(dict[str, str], project["project"]["scripts"])
    for server in servers.values():
        args = [str(arg) for arg in cast(list[Any], server.get("args") or [])]
        assert args[-2:] == ["clio-relay", "serve"], args
        assert scripts.get("clio-relay") == "clio_relay.cli:main"
        assert CliRunner().invoke(cli.app, ["serve", "--help"]).exit_code == 0
        for key in cast(dict[str, str], server.get("env") or {}):
            reader = ENV_READERS.get(key)
            assert reader is not None, f"mcp.json sets {key}: add its reader to ENV_READERS"
            assert reader(str(tmp_path / key.lower())), f"relay does not read {key}"


# Relay's ai.iowarp.clio catalog. Relay owns it; the marketplace copies it by blob
# (its scripts/repin_clio_relay.py), so it is read from relay's plugin/ here.


def test_the_compute_catalog_is_the_one_relay_draws_with() -> None:
    catalog = _json(COMPUTE_CATALOG / "catalog.json")
    clio = _json(COMPUTE_CATALOG / "catalog.clio.json")
    assert catalog["catalogId"] == clio["catalogId"] == RELAY_CATALOG_ID
    assert set(COMPONENTS) <= set(cast(dict[str, Any], catalog["components"]))
    assert set(COMPONENTS) <= set(cast(dict[str, Any], clio["implements"]))
    instructions = (COMPUTE_CATALOG / "instructions.md").read_text(encoding="utf-8")
    assert TAB_URI in instructions


def test_clio_gets_the_compute_page_it_reads(tmp_path: Path) -> None:
    """CLIO declares A2UI with the versions it speaks and the plugin's catalog ids."""
    ids = _constants(AGENT, REGISTRY, "")
    assert ids["A2UI_EXTENSION_ID"] == EXTENSION_ID
    assert ids["A2UI_MIME_TYPE"] == MIME_TYPE
    names = consumer(AGENT, CONSTANTS, "A2UI_V091", "A2UI_V091_WIRE", "A2UI_WIRE_VERSIONS")
    versions = sorted(cast(frozenset[str], names["A2UI_WIRE_VERSIONS"]))
    catalogs = [str(_json(COMPUTE_CATALOG / "catalog.clio.json")["catalogId"])]
    settings = {
        "versions": versions,
        "clientCapabilities": {version: {"supportedCatalogIds": catalogs} for version in versions},
    }
    paths = _paths(tmp_path)

    async def scenario() -> None:
        server = create_server(paths)
        async with Client(server, extensions=[advertise(EXTENSION_ID, settings)]) as client:
            uris = {str(item.uri) for item in await client.list_resources()}
            assert TAB_URI in uris
            contents = await client.read_resource(TAB_URI)
            assert contents[0].mime_type == ids["A2UI_MIME_TYPE"]
            assert isinstance(contents[0], mcp_types.TextResourceContents)
            messages = cast(list[dict[str, Any]], json.loads(contents[0].text))
            created = [m["createSurface"] for m in messages if "createSurface" in m]
            assert created and all(item["catalogId"] in catalogs for item in created)

    asyncio.run(scenario())


# CLIO's compute.py: sites.yaml


def _ssh_config(tmp_path: Path) -> Path:
    path = tmp_path / "ssh_config"
    path.write_text("Host cluster-login\n  HostName login.example.org\n  User ada\n")
    return path


@pytest.mark.release_platform("posix")
def test_sites_yaml_carries_what_compute_reads(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    laptop = _add(
        paths,
        {
            "id": "laptop",
            "name": "My laptop",
            "adapter": "local",
            "config": {"scheduler": "none"},
            "policy": "open",
            "spend": {"ask": "never"},
            "defaults": {"account": "acct", "queue": "debug"},
        },
    )
    cluster = _add(
        paths,
        {
            "id": "cluster",
            "name": "Cluster",
            "adapter": "ssh",
            "config": {
                "ssh_profile": "cluster-login",
                "ssh_config": str(_ssh_config(tmp_path)),
                "scheduler": "slurm",
            },
            "policy": "guarded",
            "spend": {"ask": 2.5},
            "defaults": {"account": "proj", "queue": "batch"},
        },
    )
    normalize = consumer(AGENT, COMPUTE, "_str", "_normalize_site_entry")["_normalize_site_entry"]
    loaded: Any = yaml.safe_load(paths.sites_file.read_text(encoding="utf-8"))
    assert isinstance(loaded, list), "compute.py reads a list of sites, or a mapping with sites"
    entries = cast(list[dict[str, Any]], loaded)
    seen = {str(item["id"]): normalize(item, index) for index, item in enumerate(entries)}
    gaps: dict[str, bool] = dict.fromkeys(GAPS["sites"], False)
    for entry, address in ((laptop, None), (cluster, "cluster-login")):
        shown = cast(dict[str, Any], seen[entry.id])
        assert shown["id"] == entry.id
        assert shown["name"] == entry.title
        assert shown["scheduler"] == entry.config["scheduler"]
        if address is not None:
            assert shown["address"] == address
        means = {
            "protocol": entry.adapter,
            "local": entry.adapter == "local",
            "account": entry.defaults.account,
            "queue": entry.defaults.queue,
            "security": entry.policy,
            "spending": str(entry.spend.ask),
        }
        for field, value in means.items():
            if field in gaps:
                gaps[field] = gaps[field] or shown[field] != value
            else:
                assert shown[field] == value, f"compute.py shows {field} {shown[field]!r}"
    closed = sorted(field for field, open_ in gaps.items() if not open_)
    assert not closed, f"compute.py now reads relay's {closed}: remove them from known_gaps.sites"


# CLIO's compute.py: the job card


COMPUTE_JOB = (
    "_str",
    "_num",
    "_parse_iso",
    "_format_last_seen_time",
    "_format_state_label",
    "_normalize_job_state",
    "_extract_charged_units",
    "_extract_results",
    "_compute_time_used_s",
    "_normalize_job_dict",
    "JOB_META_KEY",
    "_ACTIVE_STATES",
    "_STATE_WORDS",
)


@pytest.mark.release_platform("posix")
def test_the_job_card_carries_what_compute_reads(tmp_path: Path) -> None:
    """A real local run, through MCP's tasks/get, read by compute.py's own code."""
    paths = _paths(tmp_path)
    _add(
        paths,
        {
            "id": "here",
            "adapter": "local",
            "config": {"scheduler": "none"},
            "policy": "open",
            "spend": {"ask": "never"},
        },
    )
    spec = {"executable": sys.executable, "arguments": ["-c", "print('hello-relay')"]}
    names = consumer(AGENT, COMPUTE, *COMPUTE_JOB)
    key = str(names["JOB_META_KEY"])
    assert key == job_card.JOB_META

    async def scenario() -> tuple[str, dict[str, Any]]:
        async with Client(create_server(paths), mode="auto") as client:
            task = await call_tool_task(client, "run", {"site": "here", "spec": spec})
            await task.result()
            status = await task.status()
        operation_id = str(task.task_id)
        meta = cast(dict[str, Any], status.meta or {})
        if key not in meta:
            # The client kept no _meta; read what relay's tasks/get answers instead.
            service = RelayService(paths)
            try:
                answered = await RelayServer(service).tasks.task_result(
                    service.operation(operation_id)
                )
            finally:
                await service.close()
            dumped = answered.model_dump(by_alias=True, mode="json", exclude_none=True)
            meta = cast(dict[str, Any], dumped.get("_meta") or {})
        assert key in meta, f"tasks/get carries no {key}: {sorted(meta)}"
        return operation_id, cast(dict[str, Any], meta[key])

    operation_id, card = asyncio.run(scenario())
    job = cast(dict[str, Any], names["_normalize_job_dict"](card, state_source="recorded"))
    assert job["operation_id"] == operation_id
    assert job["site_id"] == "here"
    assert (job["state"], job["outcome"]) == ("completed", "succeeded")
    assert job["snapshot"] is not None, "compute.py keeps no snapshot of the card"
    parse = names["_parse_iso"]
    assert parse(job["started_at"]) is not None and parse(job["ended_at"]) is not None
    assert job["time_used_s"] is not None


def _words(node: ast.expr | None) -> set[str]:
    """The strings an expression can evaluate to: constants, both arms, a lookup's values."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return {node.value}
    if isinstance(node, ast.IfExp):
        return _words(node.body) | _words(node.orelse)
    if isinstance(node, ast.Dict):
        return set[str]().union(*(_words(value) for value in node.values))
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and isinstance(node.func.value, ast.Dict)
    ):
        default = node.args[1] if len(node.args) > 1 else None
        return _words(node.func.value) | _words(default)
    return set()


def _returned(function: ast.FunctionDef) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(function):
        if isinstance(node, ast.Return):
            found |= _words(node.value)
    return found


def _relay_function(name: str) -> ast.FunctionDef:
    tree = ast.parse(Path(cast(str, job_card.__file__)).read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    raise AssertionError(f"job_card has no {name}: update this contract")


# What each word of relay's card means; CLIO must show the same.
PHASE_MEANS = {"planned": "queued", "submitted": "queued", "queued": "queued", "running": "running"}
OUTCOME_MEANS = {
    "succeeded": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
    "declined": "cancelled",
    "time_limit": "timed_out",
}
STATE_MEANS = {
    "planned": "queued",
    "waiting": "queued",
    "starting": "running",
    "running": "running",
    "done": "completed",
    "failed": "failed",
    "time_limit": "timed_out",
    "cancelled": "cancelled",
}


def test_every_word_of_the_card_means_the_same_to_compute() -> None:
    state_of = consumer(AGENT, COMPUTE, "_normalize_job_state")["_normalize_job_state"]
    phases = _returned(_relay_function("_phase"))
    assert "ended" in phases, phases
    for phase in phases - {"ended"}:
        assert phase in PHASE_MEANS, f"relay has a new phase {phase}: say what CLIO shows"
        assert state_of(phase, None, None) == PHASE_MEANS[phase], phase
    for outcome in _returned(_relay_function("_outcome")):
        assert outcome in OUTCOME_MEANS, f"relay has a new outcome {outcome}: say what CLIO shows"
        shown = state_of("ended", outcome, None)
        if outcome in GAPS["job_outcomes"]:
            assert shown != OUTCOME_MEANS[outcome], (
                f"compute.py now reads {outcome}: remove it from known_gaps.job_outcomes"
            )
        else:
            assert shown == OUTCOME_MEANS[outcome], f"compute.py shows {outcome} as {shown}"
    # compute.py reads the card's state before its phase and outcome; a word it
    # knows must mean what relay means by it.
    for word in _returned(_relay_function("_state")):
        assert word in STATE_MEANS, f"relay has a new state {word}: say what CLIO shows"
        shown = state_of(None, None, word)
        if shown != "unknown":
            assert shown == STATE_MEANS[word], f"compute.py reads state {word} as {shown}"


# CLIO's relay_quit.py: the shutdown tool


def _shutdown_arguments() -> dict[str, Any]:
    """The arguments ``_call_shutdown`` sends, its timeout given a value."""
    function = _top(AGENT, RELAY_QUIT, "_call_shutdown")
    for node in ast.walk(function):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "call_tool_result"
        ):
            sent = node.args[1]
            assert isinstance(sent, ast.Dict)
            arguments: dict[str, Any] = {}
            for key, value in zip(sent.keys, sent.values, strict=True):
                assert isinstance(key, ast.Constant)
                given = value.value if isinstance(value, ast.Constant) else None
                arguments[str(key.value)] = 5.0 if key.value == "timeout_s" else given
            return arguments
    raise AssertionError("relay_quit no longer calls call_tool_result: update this contract")


def _row_keys() -> dict[str, tuple[set[str], set[str]]]:
    """Per list, the row keys ``_log_result`` reads without a default, then with one."""
    function = _top(AGENT, RELAY_QUIT, "_log_result")
    found: dict[str, tuple[set[str], set[str]]] = {}
    for loop in ast.walk(function):
        if not isinstance(loop, ast.For) or not isinstance(loop.target, ast.Name):
            continue
        listed = [
            node.args[0].value
            for node in ast.walk(loop.iter)
            if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant)
        ]
        required: set[str] = set()
        optional: set[str] = set()
        for node in ast.walk(loop):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "get"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == loop.target.id
                and isinstance(node.args[0], ast.Constant)
            ):
                (optional if len(node.args) > 1 else required).add(str(node.args[0].value))
        found[str(listed[0])] = (required, optional)
    assert found, "relay_quit no longer logs the result's rows: update this contract"
    return found


@pytest.mark.release_platform("posix")
def test_shutdown_answers_what_relay_quit_reads(tmp_path: Path) -> None:
    """A running job, a connector relay can stop and a record it cannot."""
    names = consumer(AGENT, RELAY_QUIT, "SHUTDOWN_TOOL", "SHUTDOWN_SCHEMA", "_rows", "_structured")
    arguments = _shutdown_arguments()
    rows = _row_keys()
    paths = _paths(tmp_path)
    _add(
        paths,
        {
            "id": "fx",
            "adapter": "fixture",
            "config": {"queue_s": 0.1, "run_s": 300},
            "policy": "open",
            "spend": {"ask": "never"},
        },
    )
    connector = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(120)", "clio_relay", "connect"]
    )

    async def scenario() -> tuple[str, Any]:
        service = RelayService(paths)
        try:
            spec = JobSpec.model_validate({"executable": "sleep", "arguments": ["300"]})
            record = await service.start_run("fx", spec)
            held = paths.state_dir / "serve" / "connect" / record.operation_id
            held.mkdir(parents=True)
            (held / CONNECTOR_PIDFILE).write_text(str(connector.pid))
            lost = paths.state_dir / "serve" / "connect" / "op_unreadable"
            lost.mkdir(parents=True)
            (lost / CONNECTOR_PIDFILE).write_text("not a pid")
            async with Client(create_server(paths), mode="legacy") as client:
                tools = {tool.name for tool in await client.list_tools()}
                assert names["SHUTDOWN_TOOL"] in tools
                result = await client.call_tool(names["SHUTDOWN_TOOL"], arguments)
            await service.cancel(record.operation_id)
            return record.operation_id, result
        finally:
            await service.close()

    try:
        operation_id, result = asyncio.run(scenario())
        deadline = time.monotonic() + 10
        while connector.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        assert connector.poll() is not None, "shutdown left the connector running"
    finally:
        if connector.poll() is None:
            connector.kill()
        connector.wait()
    structured = names["_structured"](result)
    assert structured is not None, "relay_quit cannot read the result"
    assert structured.get("schema") == names["SHUTDOWN_SCHEMA"]
    found = {key: cast(list[dict[str, Any]], names["_rows"](structured.get(key))) for key in rows}
    for key, (required, _optional) in rows.items():
        for row in found[key]:
            missing = required - set(row)
            assert not missing, f"a {key} row lacks {sorted(missing)}: {row}"
    assert {"stopped", "still_running", "failures"} <= set(rows)
    assert any(
        row.get("kind") == "job" and row.get("id") == operation_id for row in found["still_running"]
    ), found["still_running"]
    assert any(
        row.get("kind") == "connector" and row.get("pid") == connector.pid
        for row in found["stopped"]
    ), found["stopped"]
    assert found["failures"], "the unreadable record is not a failure"


# CLIO's mcp_extension_registry.py: the ask and choice extensions


def test_the_ids_clio_negotiates_are_relays() -> None:
    ids = _constants(AGENT, REGISTRY, "io.iowarp.clio-relay/")
    assert ids["RELAY_ASK_EXTENSION_ID"] == ASK_META
    assert ids["RELAY_CHOICE_EXTENSION_ID"] == CHOICE_META
    assert ids["RELAY_JOB_META"] == job_card.JOB_META
    assert {ids["RELAY_ASK_EXTENSION_ID"], ids["RELAY_CHOICE_EXTENSION_ID"]} <= set(READS_ASK_META)


class Person:
    """An elicitation handler that approves and keeps each message it was shown."""

    def __init__(self) -> None:
        self.messages: list[str] = []

    async def __call__(self, message: str, response_type: Any, params: Any, context: Any) -> Any:
        self.messages.append(message)
        return {"approve": True}


@pytest.mark.release_platform("posix")
@pytest.mark.parametrize("declared", ["RELAY_ASK_EXTENSION_ID", "RELAY_CHOICE_EXTENSION_ID"])
def test_relay_honours_the_extension_clio_declares(tmp_path: Path, declared: str) -> None:
    """A client that declares it gets the question alone; one that does not, the whole text.

    The ask is a guarded delete's, whose text always has a sentence after its question.
    """
    identifier = _constants(AGENT, REGISTRY, "io.iowarp.clio-relay/")[declared]
    shown: dict[bool, str] = {}
    for declares in (True, False):
        paths = _paths(tmp_path / str(declares))
        _add(
            paths,
            {
                "id": "fx",
                "adapter": "fixture",
                "config": {"queue_s": 0.1, "run_s": 0.1},
                "policy": "guarded",
            },
        )
        person = Person()
        extensions = [advertise(identifier)] if declares else []

        async def scenario(
            paths: RelayPaths = paths, person: Person = person, extensions: list[Any] = extensions
        ) -> None:
            server = create_server(paths)
            async with NoTasksClient(
                server, extensions=extensions, elicitation_handler=person
            ) as client:
                written = {"site": "fx", "op": "write", "path": "a.txt", "content": "1"}
                await client.call_tool("files", written)
                gone = await client.call_tool(
                    "files", {"site": "fx", "op": "delete", "path": "a.txt"}
                )
                assert _structured(gone)["deleted"] is True

        asyncio.run(scenario())
        assert len(person.messages) == 1, person.messages
        shown[declares] = person.messages[0]
    assert shown[True].endswith("?"), f"the declaring client got more than the question: {shown}"
    assert shown[False].startswith(shown[True] + "\n\n"), shown
