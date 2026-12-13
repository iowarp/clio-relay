"""Relay's package catalog: what each site's JARVIS root lists (RL24, RL42)."""

from __future__ import annotations

from pathlib import Path

import pytest

from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import PackageRef
from clio_relay.packages import ADD_COMMAND, PackageCatalog, describe_package

from .conftest import listed, make_repo

CONTRACT = """\
version: 0.3.0
kind: simulation
summary: >-
  Says hello
  and writes a file.
parameters:
  required: [out]
  properties:
    out: {minLength: 1}
    steps: {type: integer, minimum: 1}
outputs:
  - {name: greeting, path: "{run_dir}/out.txt", format: text, reader: none, extra: 1}
progress: {unit: step, output: greeting, step_pattern: "step (\\\\d+)"}
"""


def _with_contract(tmp_path: Path) -> Path:
    repo = make_repo(tmp_path)
    (repo / "demo" / "hello" / "contract.yaml").write_text(CONTRACT)
    return repo


def test_a_listed_package_says_what_it_runs_without_running_it(tmp_path: Path) -> None:
    entry = describe_package(listed(_with_contract(tmp_path), "demo.hello"))
    assert (entry.name, entry.version, entry.kind) == ("demo.hello", "0.3.0", "simulation")
    assert entry.summary == "Says hello and writes a file."
    assert entry.parameters == {
        "type": "object",
        "properties": {
            "out": {"description": "where", "type": "string", "default": "out.txt", "minLength": 1},
            "steps": {"type": "integer", "minimum": 1},
        },
        "required": ["out"],
    }
    assert entry.outputs == [
        {"name": "greeting", "path": "{run_dir}/out.txt", "format": "text", "reader": "none"}
    ]
    assert entry.progress == {"unit": "step", "output": "greeting"}


def test_the_catalog_pins_what_the_site_holds_now(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    catalog = PackageCatalog(tmp_path / "packages")
    assert catalog.all("hpc") == []
    first = listed(repo, "demo.hello")
    catalog.store("hpc", [first, listed(repo, "demo.other")])
    alone = catalog.resolve("hpc", PackageRef(name="demo.hello", parameters={"out": "x"}))
    assert alone.pinned() == (first["digest"][:12], first["digest"])
    assert alone.parameters == {"out": "x"}
    assert catalog.all("other") == []

    (repo / "demo" / "hello" / "pkg.py").write_text("# edited\n")
    second = listed(repo, "demo.hello")
    catalog.store("hpc", [second])
    assert [entry.digest for entry in catalog.all("hpc")] == [second["digest"]]
    with pytest.raises(Refusal) as moved:
        catalog.resolve("hpc", PackageRef(name="demo.hello", sha256=first["digest"]))
    assert moved.value.data["next_step"] == "pin_package"
    assert catalog.entry("hpc", PackageRef(name="demo.hello", sha256=first["digest"])) is None

    with pytest.raises(Refusal) as raised:
        catalog.resolve("hpc", PackageRef(name="demo.nothing"))
    assert raised.value.reason == RefusalReason.INVALID_SPEC
    assert "It has: demo.hello" in raised.value.message
    assert ADD_COMMAND in raised.value.message
    with pytest.raises(ValueError, match="version and SHA-256"):
        PackageRef(name="demo.hello").pinned()


def test_jarvis_builtin_packages_are_never_run(tmp_path: Path) -> None:
    pinned = PackageRef(name="builtin.hello", version="1", sha256="a" * 64)
    with pytest.raises(Refusal) as run:
        PackageCatalog(tmp_path / "packages").resolve("hpc", pinned)
    assert run.value.reason is RefusalReason.POLICY_REFUSED
    assert run.value.data["next_step"] == "write_package"
