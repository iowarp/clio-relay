from __future__ import annotations

from typing import Any

from clio_relay.jarvis_submit import record_status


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
