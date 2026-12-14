from __future__ import annotations

import json
from typing import Any

import pytest

from clio_relay import install_failures
from clio_relay.jarvis_submit import INSTALL_REPORT_SCHEMA
from clio_relay.jobs.records import OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.surface import installing

OUTPUT = "/home/u/.clio-relay/install/failures/install-ares-comp-05-0123456789ab.log"
BUILD: dict[str, Any] = {
    "schema": "jarvis.install-issue.v1",
    "failure_schema": "jarvis.failure.v1",
    "issue_id": "sha256:f1",
    "kind": "failure",
    "package": "paraview",
    "subject": "install",
    "scope": "run",
    "answerable": False,
    "candidates": [],
    "evidence": [],
    "stage": "install",
    "doing": "building paraview@5.13.1 with Spack",
    "message": (f"spack install paraview failed on ares-comp-05 (exit 1); full output: {OUTPUT}"),
    "question": (f"spack install paraview failed on ares-comp-05 (exit 1); full output: {OUTPUT}"),
    "host": "ares-comp-05",
    "command": "spack install paraview@5.13.1",
    "cwd": "/home/u/jobs/op/executions/e1",
    "exit_code": 1,
    "packages": ["paraview"],
    "failed_node": "paraview@5.13.1",
    "output_tail": "\n".join(f"line {n}" for n in range(40)),
    "output_path": OUTPUT,
    "output_bytes": 81234,
    "paths": {"install_log": "/x/install.log", "issues": "/x/issues.jsonl", "build_log": "/b"},
}
PROBE: dict[str, Any] = {
    **BUILD,
    "issue_id": "sha256:p1",
    "stage": "compiler_probe",
    "package": "*",
    "message": "gcc@12.3.0 cannot create executables on ares-comp-05; full output: /p.log",
    "question": "gcc@12.3.0 cannot create executables on ares-comp-05; full output: /p.log",
    "compiler": "gcc@12.3.0",
    "probe_step": "compile",
}


def _report(*issues: dict[str, Any], failures: list[str] | None = None) -> str:
    document: dict[str, Any] = {
        "schema_version": INSTALL_REPORT_SCHEMA,
        "failed": True,
        "exit_code": 6,
        "satisfied": False,
        "failures": failures if failures is not None else [i["issue_id"] for i in issues],
        "installers": {},
        "issues": list(issues),
        "open_issues": [i["issue_id"] for i in issues],
        "issues_path": "/x/issues.jsonl",
        "record_path": "/x/install-check.json",
    }
    return f"spack said things\n{json.dumps(document)}\n"


def test_a_failure_is_never_an_ask_even_with_candidates_beside_it() -> None:
    question = {
        "issue_id": "q1",
        "kind": "ambiguous_provider",
        "answerable": True,
        "question": "Which MPI?",
        "candidates": [{"id": "openmpi", "constraint": "^openmpi"}],
    }
    refusal = install_failures.refusal(_report(PROBE, question, failures=["sha256:p1"]))
    assert installing.install_kind(refusal) is None
    assert refusal.message == PROBE["message"]
    assert refusal.data["failures"] == [PROBE]
    assert refusal.data["issues"] == [PROBE, question]


def test_raise_for_raises_only_on_6() -> None:
    install_failures.raise_for(5, _report(BUILD), site="Ares")
    install_failures.raise_for(None, _report(BUILD), site="Ares")
    with pytest.raises(Refusal):
        install_failures.raise_for("6", _report(BUILD), site="Ares")


def test_issues_jsonl_keeps_the_last_line_per_issue() -> None:
    text = "\n".join([json.dumps({**BUILD, "message": "first"}), "not json", json.dumps(BUILD)])
    found = install_failures.records(install_failures.read_jsonl(text))
    assert found == [BUILD]


def test_a_job_s_other_unanswerable_issues_are_not_failures() -> None:
    missing = {"issue_id": "n1", "kind": "not_installed", "answerable": False}
    unchecked = {"issue_id": "u1", "kind": "install_unchecked", "answerable": False}
    no_compiler = {"issue_id": "c1", "kind": "compiler_unavailable", "answerable": False}
    pickable = {**no_compiler, "issue_id": "c2", "answerable": True}
    found = install_failures.records([missing, unchecked, BUILD, no_compiler, pickable])
    assert found == [BUILD, no_compiler]


TMPDIR_ID = "sha256:" + "7" * 64
TMPDIR_SETTING: dict[str, Any] = {
    "setting": "install_tmpdir",
    "issue_id": TMPDIR_ID,
    "scope": "site",
    "question": "Which directory should this site's install jobs use for temporary files?",
    "answer": "a directory with room for the build's temporary files; recorded for this site",
    "value": None,
    "tmpdir": None,
    "build_stage": None,
    "source": None,
    "unset": "the job's own TMPDIR and Spack's own config:build_stage apply",
    "recorded_in": "/home/u/.clio-relay/jarvis/decisions.yaml",
    "forget": "jarvis ppl install --forget install_tmpdir",
}


def _failed_op(site: str, settings: list[dict[str, Any]], *, job: bool = False) -> Any:
    from clio_relay.jobs.records import OperationRecord

    found = [{**BUILD, "settings": settings}]
    if job:
        # A failed install job keeps JARVIS's records in its result, as a run job does.
        error, result = None, install_failures.outcome(found)[1]
    else:
        error, result = install_failures.failed(found).to_dict(), None
    return OperationRecord(
        operation_id="op-f",
        kind="install",
        site=site,
        adapter="ssh",
        spec={},
        spec_digest="d",
        state=OperationState.FAILED,
        error=error,
        result=result,
    )


def _job(*settings: dict[str, Any]) -> Any:
    from clio_relay.jobs.spec import JobSpec

    return JobSpec.model_validate(
        {"package": {"name": "clio_jarvis.gray_scott"}, "install_settings": list(settings)}
    )


def test_install_settings_take_only_what_a_failure_on_the_site_offered() -> None:
    offers = install_failures.site_offers([_failed_op("ares", [TMPDIR_SETTING])], "ares")
    assert offers == {TMPDIR_ID: TMPDIR_SETTING}
    ended = install_failures.site_offers([_failed_op("ares", [TMPDIR_SETTING], job=True)], "ares")
    assert ended == offers
    job = _job({"issue_id": TMPDIR_ID, "value": "/mnt/scratch/u/tmp", "basis": "the person"})
    install_failures.check_settings(job, offers, site="ares")
    assert install_failures.setting_answers(job) == {
        TMPDIR_ID: {
            "constraint": "/mnt/scratch/u/tmp",
            "answered_by": "agent",
            "basis": "the person",
        }
    }
    elsewhere = install_failures.site_offers([_failed_op("other", [TMPDIR_SETTING])], "ares")
    with pytest.raises(Refusal) as refused:
        install_failures.check_settings(job, elsewhere, site="ares")
    assert refused.value.reason == RefusalReason.INVALID_SPEC
    assert refused.value.data["unknown"] == [TMPDIR_ID]
