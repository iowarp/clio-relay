"""JARVIS's site-fact questions (``site_fact_uncertain``), passed on untouched.

When a deployment pick rests on a site fact JARVIS cannot settle by itself
(the MPI launch network, first), JARVIS raises a ``site_fact_uncertain``
issue with its evidence, candidates and read-only probes. A blocking one stops
``ppl check`` (``questions[]``) and ``ppl submit`` with exit 3 before anything
reaches the scheduler; an advisory one rides along in the check's
``warnings[]`` and the execution's ``metadata.site_facts``.

Relay adds no network logic. It refuses the run with JARVIS's issues as they
are, and the agent answers through relay's JARVIS exec (``rg facts show
+json``, then, once the person confirms, ``rg facts answer <issue_id> --value
... --reason ... --set_by <person> --proposed_by <agent> +json``) before it
submits again.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any, cast

from clio_relay.jobs.refusals import Refusal, RefusalReason

KIND = "site_fact_uncertain"
ANSWER = "jarvis rg facts answer"

# Every reason code JARVIS can emit in ``site_fact_uncertain`` issues (both
# ``net_launch_reasons`` / ``net_not_collected`` and UCX per-host statuses),
# kept here in one place so no site-fact reason falls through to raw text.
PLAIN_REASONS: dict[str, str] = {
    "no_reachable_network": "no single cluster network reaches every node",
    "near_equal_data": (
        "multiple cluster networks have similar speed, so this run may not use the fastest one"
    ),
    "interface_names_differ": (
        "network interface names differ across nodes, so MPI may need an explicit network choice"
    ),
    "rdma_not_active": (
        "the fast interconnect is not active on every node, so this run uses "
        "standard networking instead (slower, but correct)"
    ),
    "mpi_no_rdma_transport": (
        "the MPI picked for this run was built without fast-interconnect support, "
        "so this run uses standard networking instead (slower, but correct)"
    ),
    "ucx_device_unusable": (
        "the fast interconnect could not be verified for MPI on all nodes, so "
        "this run uses standard networking instead (slower, but correct)"
    ),
    "ucx_info_missing": (
        "the MPI interconnect tool (ucx_info) was not found on the compute nodes, so "
        "this run uses standard networking instead (slower, but correct)"
    ),
    "ucx_info_failed": (
        "checking the fast interconnect for MPI failed on the compute nodes, so "
        "this run uses standard networking instead (slower, but correct)"
    ),
    "not_listed_by_ucx": (
        "the fast interconnect is not available to MPI on all nodes, so "
        "this run uses standard networking instead (slower, but correct)"
    ),
    "port_not_active": (
        "the fast interconnect port is not active on every node, so "
        "this run uses standard networking instead (slower, but correct)"
    ),
    "unverified": ("the fast interconnect has not been verified on every node yet"),
    "device_unverified": (
        "the fast interconnect will be checked on the compute nodes when the job starts"
    ),
    "control_fallback": (
        "no single network reaches every node by hostname, so MPI startup uses "
        "the data network instead"
    ),
    "collected_outside_allocation": (
        "cluster network details were gathered outside a compute job, so they "
        "may differ on compute nodes"
    ),
    "hosts_not_in_graph": (
        "cluster network details have not been collected on all of this job's nodes yet, "
        "so they will be checked when the job starts"
    ),
    "net_not_collected": (
        "cluster network details have not been collected yet, "
        "so they will be checked when the job starts"
    ),
}

_PREFIX_RE = re.compile(r"^the mpi launch network rests on uncertain cluster facts:\s*", re.I)
_GUIDANCE_RE = re.compile(r"\.?\s*investigate with details\.probes\b.*$", re.I | re.S)


def _clean_detail(raw: object) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    text = _PREFIX_RE.sub("", text)
    text = _GUIDANCE_RE.sub("", text)
    return text.strip(" .;")


def _reason_details(issue: Mapping[str, Any]) -> tuple[list[str], dict[str, str]]:
    details = issue.get("details")
    detail_map: dict[str, str] = {}
    reason_codes: list[str] = []
    if isinstance(details, Mapping):
        raw_reasons = cast(Mapping[str, Any], details).get("reasons")
        if isinstance(raw_reasons, list):
            for item in cast(list[object], raw_reasons):
                if not isinstance(item, Mapping):
                    continue
                reason = cast(Mapping[str, Any], item)
                code = str(reason.get("code") or "").strip()
                if not code:
                    continue
                if code not in reason_codes:
                    reason_codes.append(code)
                msg = _clean_detail(reason.get("message"))
                if msg and code not in detail_map:
                    detail_map[code] = msg
    top_codes = issue.get("reason_codes")
    if isinstance(top_codes, list):
        ordered: list[str] = []
        for raw_code in cast(list[object], top_codes):
            code = str(raw_code or "").strip()
            if code and code not in ordered:
                ordered.append(code)
        for code in reason_codes:
            if code not in ordered:
                ordered.append(code)
        reason_codes = ordered
    return reason_codes, detail_map


def plain_message(issue: Mapping[str, Any]) -> str | None:
    """Plain, localized person-facing summary for any ``site_fact_uncertain`` issue.

    Known reason codes map through :data:`PLAIN_REASONS`. Any unknown or future
    code falls back to a plain localized sentence that still carries JARVIS's
    own detail, so a site-fact issue never falls through to raw text.
    """
    if issue.get("kind") != KIND:
        return None
    from clio_relay.surface.a2ui.i18n import _

    codes, detail_map = _reason_details(issue)
    issue_detail = _clean_detail(issue.get("message"))
    parts: list[str] = []
    seen: set[str] = set()
    for code in codes:
        template = PLAIN_REASONS.get(code)
        if template is not None:
            translated = _(template)
        else:
            detail = detail_map.get(code) or issue_detail
            translated = (
                _(
                    "a cluster network setting could not be confirmed automatically ({detail})",
                    detail=detail,
                )
                if detail
                else _("a cluster network setting could not be confirmed automatically")
            )
        if translated not in seen:
            seen.add(translated)
            parts.append(translated)
    if not parts:
        fallback = (
            _(
                "a cluster network setting could not be confirmed automatically ({detail})",
                detail=issue_detail,
            )
            if issue_detail
            else _("a cluster network setting could not be confirmed automatically")
        )
        parts.append(fallback)
    joined = "; ".join(parts)
    return joined[0].upper() + joined[1:] + ("." if joined[-1] not in ".!?" else "")


def _documents(text: str) -> list[dict[str, Any]]:
    decoder = json.JSONDecoder()
    found: list[dict[str, Any]] = []
    for match in re.finditer(r"(?m)^\s*\{", text):
        try:
            document, _end = decoder.raw_decode(text[match.start() :].lstrip())
        except ValueError:
            continue
        if isinstance(document, dict):
            found.append(cast(dict[str, Any], document))
    return found


def _blocking(issue: dict[str, Any]) -> bool:
    details = issue.get("details")
    severity = cast(dict[str, Any], details).get("severity") if isinstance(details, dict) else None
    return issue.get("blocking") is True or "block" in (issue.get("severity"), severity)


def questions(text: str) -> list[dict[str, Any]]:
    """Return the blocking ``site_fact_uncertain`` issues in JARVIS's output, once each."""
    found: dict[str, dict[str, Any]] = {}
    for document in _documents(text):
        for key in ("questions", "issues"):
            listed = document.get(key)
            for item in cast(list[object], listed) if isinstance(listed, list) else []:
                if isinstance(item, dict):
                    issue = cast(dict[str, Any], item)
                    if issue.get("kind") == KIND and _blocking(issue):
                        found[str(issue.get("issue_id") or len(found))] = issue
    return list(found.values())


def refusal(issues: list[dict[str, Any]], *, site: str) -> Refusal:
    """The refusal for a run JARVIS holds until the person confirms a site fact."""
    first = issues[0]
    fact = first.get("field") or first.get("subject") or "a site fact"
    said = "; ".join(str(issue["message"]) for issue in issues if issue.get("message"))
    message = (
        f"JARVIS on {site} needs a person to confirm {fact} before it submits"
        f"{': ' + said if said else ''}. Investigate with the issue's probes, propose a "
        f"value, and once the person confirms, answer with exec through the JARVIS set up here "
        f"({ANSWER} <issue_id> ...); then run again"
    )
    return Refusal(
        RefusalReason.INPUT_MISSING,
        message,
        kind=KIND,
        issues=issues,
        needs=ANSWER,
        retry=True,
    )


def raise_for(text: str, *, site: str) -> None:
    """Raise :func:`refusal` when JARVIS's output holds a blocking site-fact question."""
    found = questions(text)
    if found:
        raise refusal(found, site=site)
