"""A clean names a run's outputs and keeps them by default; a plan that submits says so."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from clio_relay.jobs.handles import OutputRef
from clio_relay.site_clean import describe_plan, run_outputs, with_writes
from clio_relay.surface.exec_plan import ExecPlan, _message  # pyright: ignore[reportPrivateUsage]

TARGETS = ["/home/u/clio/site", "~/.clio-relay", "~/.config/clio-relay"]


def _record(site: str, kind: str, *outputs: OutputRef) -> Any:
    return SimpleNamespace(site=site, kind=kind, operation_id=f"op_{kind}", outputs=list(outputs))


def _service(*records: Any) -> Any:
    return SimpleNamespace(operations=SimpleNamespace(all=lambda: list(records)))


def test_outputs_outside_their_job_directories_are_listed_once() -> None:
    service = _service(
        _record(
            "ares",
            "run",
            OutputRef(name="case", path="/home/u/clio-cases/tgv/", size=11_000_000_000),
            OutputRef(name="field", path="/home/u/clio-cases/tgv/data.bp"),
            OutputRef(name="log", path="/home/u/clio/site/jobs/op_run/out.log"),
            OutputRef(name="state", path="/home/u/.clio-relay/naca_production"),
            OutputRef(name="relative", path="out.txt"),
        ),
        _record("other", "run", OutputRef(name="o", path="/elsewhere/o")),
        _record("ares", "install", OutputRef(name="i", path="/home/u/spack-build")),
    )
    found = run_outputs(service, "ares", TARGETS)
    # A case a run wrote inside relay's state is still the person's: it is listed and kept.
    assert [item["path"] for item in found] == [
        "/home/u/.clio-relay/naca_production",
        "/home/u/clio-cases/tgv",
    ]
    assert found[1]["operation_id"] == "op_run" and found[1]["size"] == 11_000_000_000


def test_a_runs_outputs_directory_is_listed_once_for_all_it_holds() -> None:
    runs = "/home/u/clio-relay-runs/op_run/relay_op_run/executions/op_run"
    service = _service(
        _record(
            "ares",
            "run",
            OutputRef(name="environment-input", path=f"{runs}/input/environment.yaml", size=9),
            OutputRef(name="pipeline-input", path=f"{runs}/input/pipeline.yaml", size=9),
        ),
    )
    found = run_outputs(service, "ares", TARGETS)
    assert found == [
        {
            "path": "/home/u/clio-relay-runs/op_run",
            "name": "op_run",
            "operation_id": "op_run",
            "size": None,
        }
    ]


def test_every_job_that_reached_the_site_lists_its_outputs_directory() -> None:
    runs = "/home/u/clio-relay-runs/op_run/relay_op_run/executions/op_run"
    recorded = _record("ares", "run", OutputRef(name="input", path=f"{runs}/input/p.yaml"))
    recorded.handle = object()
    failed = SimpleNamespace(
        site="ares", kind="run", operation_id="op_failed", outputs=[], handle=object()
    )
    unsent = SimpleNamespace(site="ares", kind="run", operation_id="op_unsent", outputs=[])
    staged = SimpleNamespace(
        site="ares",
        kind="run",
        operation_id="op_staged",
        outputs=[],
        handle=None,
        result={"install": {"stage": "installing", "rounds": 3}},
    )
    planned = SimpleNamespace(
        site="ares",
        kind="run",
        operation_id="op_planned",
        outputs=[],
        handle=None,
        result={"plan": {"plan_sha256": "5c"}, "partition_facts": {}},
    )
    install = _record("ares", "install", OutputRef(name="pkg", path="/home/u/spack/opt/x"))
    service = _service(recorded, failed, unsent, staged, planned, install)
    found = run_outputs(service, "ares", TARGETS, ["clio-relay-runs"])
    # An install's check and build, a run that ended with nothing recorded, a run
    # that failed in its install stage before its job was sent, and one cancelled at
    # the card JARVIS planned, all left their JARVIS shared directories; a recorded
    # one is not listed twice.
    assert [item["path"] for item in found] == [
        "/home/u/clio-relay-runs/op_run",
        "~/clio-relay-runs/op_failed",
        "~/clio-relay-runs/op_install",
        "~/clio-relay-runs/op_planned",
        "~/clio-relay-runs/op_staged",
    ]
    assert all(item["size"] is None for item in found)
    assert [item["path"] for item in run_outputs(service, "ares", TARGETS, ["/scratch/u/"])] == [
        "/home/u/clio-relay-runs/op_run",
        "/scratch/u/op_failed",
        "/scratch/u/op_install",
        "/scratch/u/op_planned",
        "/scratch/u/op_run",
        "/scratch/u/op_staged",
    ]


def _planned(remove: bool) -> dict[str, Any]:
    return {
        "site": "ares",
        "targets": TARGETS,
        "keep": ["/home/u/clio/site/spack", "/home/u/clio/site/jarvis-cd/site/decisions.yaml"],
        "cancels": [],
        "outputs": [{"path": "/home/u/clio-cases/tgv", "size": 11_000_000_000}],
        "remove_outputs": remove,
    }


def test_the_clean_ask_names_the_outputs_it_keeps_or_deletes() -> None:
    kept = describe_plan(_planned(False))
    assert "It keeps what CLIO's runs and file uploads wrote" in kept
    assert "/home/u/clio-cases/tgv (11.0 GB)" in kept
    assert "remove_outputs" in kept
    removed = describe_plan(_planned(True))
    assert "It also deletes what CLIO's runs and file uploads wrote" in removed


def test_files_relay_wrote_are_listed_unless_a_target_or_an_output_holds_them() -> None:
    outputs = [{"path": "/home/u/clio-relay-runs/op_run", "operation_id": "op_run"}]
    written = {
        "/home/u/clio-relay-runs/bundle.zip": {"size": 9},
        "/home/u/clio-relay-runs/op_run/input.yaml": {"size": 1},
        "/home/u/clio/site/jobs/x.txt": {"size": 1},
    }
    found = with_writes(outputs, written, TARGETS)
    assert [item["path"] for item in found] == [
        "/home/u/clio-relay-runs/bundle.zip",
        "/home/u/clio-relay-runs/op_run",
    ]
    assert found[0] == {
        "path": "/home/u/clio-relay-runs/bundle.zip",
        "name": "bundle.zip",
        "operation_id": None,
        "size": 9,
    }


def test_a_plan_that_submits_a_job_does_not_say_it_runs_on_the_login_node() -> None:
    site: Any = SimpleNamespace(title="Ares")
    submits = ExecPlan(kind="resource_graph", summary="Collects the networks.", submits=True)
    text = _message(site, ["jarvis", "ppl", "submit"], submits)
    assert text.startswith("Submit a resource_graph job from Ares's login node?")
    assert "not on the login node" in text
    plain = ExecPlan(kind="probe", summary="Reads a file.")
    plain_text = _message(site, ["cat", "x"], plain)
    assert plain_text.startswith("Run a command on Ares's login node?")
    assert "sha256" not in plain_text and plain_text.endswith("- Command: cat x")
