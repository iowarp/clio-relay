from __future__ import annotations

import json

import pytest

from clio_relay.adapters.sched_info import SCHEMA as SCHED_SCHEMA
from clio_relay.adapters.sched_info import partitions as sched_partitions
from clio_relay.adapters.sched_info import report as sched_report
from clio_relay.adapters.sched_info import site_facts as sched_facts
from clio_relay.jarvis_report import (
    applied_decisions,
    blocking_issues,
    choice_details,
    choice_issues,
    choice_message,
)
from clio_relay.jarvis_submit import (
    graph_pipeline,
    graph_report,
    input_paths,
    jarvis_refused,
    pipeline_document,
    record_status,
)
from clio_relay.jobs.handles import JobState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec
from clio_relay.login_load import light_argv
from clio_relay.site.scripts import (
    exec_script,
    jarvis_command,
    relay_jarvis,
)


@pytest.mark.parametrize(
    "value", ["{job_dir}/body.stl", "$CLIO_RELAY_JOB_DIR/body.stl", "<job>/body.stl"]
)
def test_a_placeholder_around_an_input_name_is_refused(value: str) -> None:
    spec = JobSpec.model_validate(
        {
            "package": {
                "name": "demo.hello",
                "version": "1",
                "sha256": "b" * 64,
                "parameters": {"stl": value},
            },
            "inputs": [{"name": "body.stl", "sha256": "c" * 64}],
        }
    )
    with pytest.raises(Refusal) as raised:
        pipeline_document(spec, pipeline="p", job_dir="/scratch/job")
    assert raised.value.reason == RefusalReason.INVALID_SPEC
    assert "'body.stl'" in raised.value.message
    assert spec.package is not None
    dotted = spec.model_copy(
        update={"package": spec.package.model_copy(update={"parameters": {"stl": "./body.stl"}})}
    )
    assert pipeline_document(dotted, pipeline="p", job_dir="/scratch/job")["pkgs"] == [
        {"pkg_type": "demo.hello", "pkg_name": "hello", "stl": "/scratch/job/body.stl"}
    ]


def test_a_parameter_naming_an_input_becomes_its_path_in_the_job() -> None:
    spec = JobSpec.model_validate(
        {
            "package": {
                "name": "demo.hello",
                "version": "1",
                "sha256": "b" * 64,
                "parameters": {"stl": "body.stl", "label": "body", "count": 2},
            },
            "inputs": [
                {"name": "body.stl", "sha256": "c" * 64},
                {"name": "notes.txt", "sha256": "d" * 64},
            ],
        }
    )
    assert input_paths(spec, "/scratch/job") == {
        "body.stl": "/scratch/job/body.stl",
        "notes.txt": "/scratch/job/notes.txt",
    }
    entry = pipeline_document(spec, pipeline="p", job_dir="/scratch/job")["pkgs"]
    assert entry == [
        {
            "pkg_type": "demo.hello",
            "pkg_name": "hello",
            "count": 2,
            "label": "body",
            "stl": "/scratch/job/body.stl",
        }
    ]
    kept = pipeline_document(spec, pipeline="p")["pkgs"]
    assert isinstance(kept, list)
    assert kept[0]["stl"] == "body.stl"


def test_a_refusal_keeps_jarvis_typed_issues_even_pretty_printed() -> None:
    text = (
        "some log line\n"
        "{\n"
        '  "schema_version": "jarvis.refusal.v1",\n'
        '  "refused": true,\n'
        '  "issues": [\n'
        '    {"kind": "execution_move_refused", "field": "queue",\n'
        '     "message": "the job is already running"}\n'
        "  ]\n"
        "}\n"
    )
    refusal = jarvis_refused(text, site="lab", what="the move")
    assert refusal.reason == RefusalReason.INVALID_SPEC
    assert refusal.data["kinds"] == ["execution_move_refused"]
    assert "queue: the job is already running" in refusal.message


def test_the_graph_collection_runs_on_compute_nodes() -> None:
    assert graph_pipeline("slurm") == {
        "name": "site_net",
        "pkgs": [{"pkg_type": "clio_relay_site.net_graph"}],
        "scheduler": {"nodes": 2, "time": "00:05:00"},
    }
    assert graph_pipeline("none")["scheduler"] == {"name": "local"}


def test_the_graph_report_is_jarvis_json_or_none() -> None:
    report = '{"schema_version": "jarvis.resource-graph.net-report.v1", "data": "x"}\ntrailing'
    found = graph_report("noise\n" + report)
    assert found is not None
    assert found["data"] == "x"
    assert graph_report("no graph yet") is None


def test_a_failed_job_says_jarvis_typed_issues() -> None:
    issue = {
        "kind": "mpi_network",
        "field": "resource_graph.net.override",
        "message": "ranks reached the wrong node",
    }
    status = record_status({"state": "failed", "return_code": 14, "metadata": {"issues": [issue]}})
    assert status.state == JobState.FAILED
    assert status.issues == [issue]
    assert status.message is not None
    assert "ranks reached the wrong node" in status.message


def test_only_decisions_jarvis_replayed_are_applied() -> None:
    report = {
        "applied_decisions": [
            {"issue_id": "a", "source": "decisions_file", "constraint": "^mpi/abc"},
            {"issue_id": "b", "source": "answers", "constraint": "%gcc"},
        ]
    }
    assert [item["issue_id"] for item in applied_decisions(report)] == ["a"]


def test_a_missing_spack_is_a_choice_of_the_site_spacks() -> None:
    root = "/opt/site/spack"
    issue = {
        "issue_id": "spack-1",
        "kind": "spack_missing",
        "subject": "spack",
        "scope": "site",
        "package": "*",
        "answerable": True,
        "question": "Which Spack should JARVIS use on this site?",
        "candidates": [{"id": root, "root": root, "constraint": root, "version": "0.23.1"}],
        "site_spacks": [{"id": root, "root": root, "constraint": root, "version": "0.23.1"}],
    }
    report = {"issues": [issue]}
    assert choice_issues(report) == [issue]
    assert blocking_issues(report) == []
    assert choice_message(issue) == "Which Spack should JARVIS use on this site?"
    (only,) = choice_details(issue)
    assert only.label == root
    assert "0.23.1" in (only.description or "")


def test_no_site_spack_blocks_the_install() -> None:
    issue: dict[str, object] = {
        "issue_id": "spack-2",
        "kind": "spack_missing",
        "answerable": True,
        "candidates": [],
    }
    report: dict[str, object] = {"issues": [issue]}
    assert choice_issues(report) == []
    assert blocking_issues(report) == [issue]


def test_describe_reads_jarvis_sched_info() -> None:
    document = {
        "schema_version": SCHED_SCHEMA,
        "provider": "slurm",
        "partitions": [
            {
                "partition": "small",
                "default": True,
                "total_nodes": 4,
                "idle_nodes": 3,
                "allocated_nodes": 1,
                "cpus_per_node": 40,
                "memory_mb_per_node": 1000,
                "max_time": "1:00:00",
                "max_time_s": 3600,
                "gres": "gpu:2",
                "limits": {"min_nodes": 0, "max_nodes": "UNLIMITED"},
            },
            {"name": "unnamed-is-skipped"},
            {"partition": ""},
        ],
        "mpi": {"choice_needed": True},
        "site_skills": [{"name": "lab", "description": "the lab's notes"}],
        "issues": [],
    }
    found = sched_report("[jarvis] noise\n" + json.dumps(document, indent=2) + "\n")
    assert found == document
    assert sched_report('{"schema_version": "other"}') is None
    listed = sched_partitions(found)
    assert [entry.name for entry in listed] == ["small", "unnamed-is-skipped"]
    small = listed[0]
    assert (small.default, small.nodes, small.idle, small.allocated) == (True, 4, 3, 1)
    assert (small.cpus_per_node, small.memory_mb, small.max_time_s) == (40, 1000, 3600)
    assert small.gres == ["gpu:2"]
    # Slurm's MinNodes=0 is no minimum, and UNLIMITED no per-job maximum.
    assert (small.min_nodes, small.max_nodes) == (1, None)
    assert (listed[1].min_nodes, listed[1].max_nodes) == (None, None)
    facts = sched_facts(found)
    assert facts["provider"] == "slurm"
    assert facts["site_skills"] == [{"name": "lab", "description": "the lab's notes"}]
    assert sched_partitions(None) == []


def test_describe_passes_jarvis_queue_limits_through_unchanged() -> None:
    from clio_relay.guard import limits

    queue_limits = {"min_nodes": 1, "max_nodes": None, "max_time": "24:00:00", "state": "UP"}
    source = {"provider": "pbs", "command": "qstat -Qf", "fields": {"max_time": "walltime"}}
    document = {
        "schema_version": SCHED_SCHEMA,
        "provider": "pbs",
        "providers_queues_readable": ["slurm", "pbs", "lsf", "flux"],
        "partitions": [
            {
                "partition": "prod",
                "total_nodes": 512,
                "limits": queue_limits,
                "limits_unknown": ["max_nodes"],
                "limits_source": source,
            }
        ],
    }
    prod = sched_partitions(document)[0]
    assert prod.limits == queue_limits and prod.limits_source == source
    assert prod.state == "UP"
    # Unknown is not unlimited: the guard reports it, and neither enforces nor waves it.
    assert prod.max_nodes is None and prod.limits_unknown == ["max_nodes"]
    assert limits.facts(prod)["limits_unknown"] == ["max_nodes"]
    assert sched_facts(document)["providers_queues_readable"] == ["slurm", "pbs", "lsf", "flux"]


def test_a_bare_jarvis_in_exec_is_relays_jarvis_with_its_arguments_unparsed() -> None:
    home = "/home/me/.clio-relay"
    read = ["jarvis", "rg", "facts", "show", "+json"]
    assert relay_jarvis(read, home) == [*jarvis_command(home), "rg", "facts", "show", "+json"]
    light = light_argv(["jarvis", "rg", "facts", "answer", "id; rm -rf ~", "+json"])
    wrapped = relay_jarvis(light, home)
    assert wrapped[:4] == light[:4]
    assert wrapped[4:8] == jarvis_command(home)
    assert wrapped[8:] == ["rg", "facts", "answer", "id; rm -rf ~", "+json"]
    for other in (["ls", "jarvis"], ["/opt/jarvis", "ppl", "list"], ["sh", "-c", "jarvis"]):
        assert relay_jarvis(other, home) == other
    script = exec_script(read, home)
    assert "set -- sh -c " in script and "jarvis rg facts show +json\n" in script
    assert "relay-exec jarvis rg facts show +json\n" in exec_script(read)
