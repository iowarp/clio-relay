from __future__ import annotations

import json
from typing import Any

import pytest

from clio_relay import install_failures, site_facts
from clio_relay.jarvis_submit import record_status
from clio_relay.jobs.refusals import Refusal, RefusalReason


def _issue(severity: str, issue_id: str = "sha256:aa") -> dict[str, Any]:
    return {
        "schema_version": "jarvis.issue.v1",
        "kind": "site_fact_uncertain",
        "subject": "net",
        "field": "resource_graph.site_facts.net.launch",
        "issue_id": issue_id,
        "severity": severity,
        "blocking": severity == "block",
        "message": "the job asks 4 nodes; the graph saw 2",
        "details": {"severity": severity, "fact": "net.launch", "probes": [{"command": "ip -j a"}]},
        "candidates": [{"rank": 1, "cidr": "10.0.0.0/24"}],
    }


def test_the_execution_carries_jarvis_site_facts_untouched() -> None:
    facts = {
        "schema_version": "jarvis.site-facts.v1",
        "issues": [_issue("advisory")],
        "confirmed": [],
        "stages": [{"stage": "check", "blocking": False}],
    }
    status = record_status({"state": "running", "metadata": {"site_facts": facts}})
    assert status.site_facts == facts
    assert record_status({"state": "running"}).site_facts is None


def test_jarvis_check_exit_3_blocks_only_on_a_blocking_question() -> None:
    """JARVIS's check output: a blocking question refuses, an advisory passes on."""
    blocking = _issue("block")
    advisory = _issue("advisory", "sha256:bb")
    asked = {"ok": False, "questions": [blocking], "warnings": [advisory]}
    with pytest.raises(Refusal) as caught:
        install_failures.raise_for(3, json.dumps(asked), site="site-a")
    refusal = caught.value
    assert refusal.reason == RefusalReason.INPUT_MISSING
    assert refusal.data["issues"] == [blocking]
    assert refusal.data["needs"] == "jarvis rg facts answer"

    warned = json.dumps({"ok": True, "questions": [], "warnings": [advisory]})
    install_failures.raise_for(3, warned, site="site-a")
    assert site_facts.questions(warned) == []
    facts = {"schema_version": "jarvis.site-facts.v1", "issues": [advisory], "confirmed": []}
    assert (
        record_status({"state": "succeeded", "metadata": {"site_facts": facts}}).site_facts == facts
    )
