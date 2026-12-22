"""Read :func:`scripts.describe_script`'s output into the site's :class:`SiteInfo`.

The site layer (:mod:`clio_relay.site.jobs`) runs the script on the login node,
over ``ssh`` or where relay's worker runs, so every adapter reports the same
scheduler, partition, MPI and resource graph facts. The ``local`` adapter runs
it on its own POSIX host.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, cast

from clio_relay import jarvis_remote, jarvis_submit, site_outputs
from clio_relay.adapters import sched_info
from clio_relay.adapters.base import PartitionInfo, SiteInfo, Verb
from clio_relay.jobs.handles import utc_now
from clio_relay.quoting import quoted
from clio_relay.site import graph_offers, scripts


@dataclass(frozen=True)
class Described:
    """What the describe script said, as relay reports it."""

    info: SiteInfo
    compute_cores: dict[str, dict[str, Any]]
    partitions: list[PartitionInfo]


def site_info(
    text: str,
    *,
    adapter: str,
    address: str | None,
    verbs: Iterable[Verb],
    remote_dir: str,
    jarvis: str,
    graph_setting: str,
    outputs_dir: str | None,
) -> Described:
    """Return the site's facts from the describe script's ``text``."""
    sections = jarvis_remote.parse_sections(text)

    def first(key: str) -> str | None:
        values = [value for value in sections.get(key, []) if value.strip()]
        return values[0].strip() if values else None

    cpus = first("cpus")
    queues = sorted({line.strip() for line in sections.get("queues", []) if line.strip()})
    accounts = sorted(
        {
            line.strip()
            for line in sections.get("accounts", [])
            if line.strip()
            and not line.strip().startswith("#")
            and " " not in line.strip()
            and not line.strip().lower().startswith("error")
        }
    )
    sched_text = "\n".join(sections.get("sched", []))
    sched = sched_info.report(sched_text)
    sinfo = None
    if sched is None and "sinfo" in sections:
        listed = sched_info.sinfo_partitions("\n".join(sections["sinfo"]))
        sinfo = {"partitions": listed} if listed else None
    partitions = sched_info.partitions(sched or sinfo)
    cpu = sched_info.graph_cpu(sched)
    compute_cores = sched_info.compute_cores(
        partitions,
        sched_info.graph_topology(sched),
        why=sched_info.NO_TOPOLOGY if sched is not None else sched_info.NOT_READ,
    )
    scheduler = first("scheduler") or "none"
    graph_text = "\n".join(sections.get("graph", []))
    pipeline = jarvis_submit.graph_pipeline(scheduler)
    job: dict[str, Any] | None = pipeline["scheduler"] if scheduler != "none" else None
    where = f"on {job['nodes']} compute nodes for up to {job['time']}" if job else "here"
    source = first("graph_source") or ("setting" if graph_setting else "relay")
    summary = (
        f"The network collection job runs {where} with JARVIS and collects the "
        "networks it sees "
        + (
            "into the site's resource graph."
            if source == "relay"
            else "as a proposal for the site's resource graph; nothing is written to it."
        )
    )
    net = jarvis_submit.graph_report(graph_text)
    status = net.get("graph_status") if net else None
    one = graph_offers.one_graph(status, first("graph_path"))
    graph: dict[str, Any] = {
        # The one file JARVIS reads, describe, sizing and the job alike.
        "path": one["path"],
        # setting: the site's jarvis_graph; site: the graph the site publishes as
        # $JARVIS_RESOURCE_GRAPH; relay: the home's own, which collection fills.
        "source": source,
        "published": source != "relay",
        "origin": one.get("origin"),
        "site_home": first("site_home"),
        "decisions": first("decisions_path"),
        "net": net,
    }
    for key in ("copy", "unused"):
        if key in one:
            graph[key] = one[key]
    if "unused" in one:
        graph["unused_note"] = (
            "Files an older release or JARVIS kept beside this graph; nothing reads them, "
            "and none are deleted"
        )
    proposals = graph_offers.offers(
        jarvis_submit.graph_report("\n".join(sections.get("proposals", []))),
        lambda section, chosen: scripts.graph_confirm_command(
            remote_dir, section, chosen, jarvis, graph_setting
        ),
        one["path"],
    )
    if proposals is not None:
        graph["proposals"] = proposals
    graph["node_facts"] = _node_facts(sections)
    billing = _billing_fact(sched, sections)
    if billing is not None:
        graph["billing"] = billing
    if source == "site":
        graph["note"] = (
            "The site publishes this resource graph ($JARVIS_RESOURCE_GRAPH) and every "
            "JARVIS call made here reads it alone. A gap in it is filled by a proposal the "
            "person confirms into it"
        )
        if "graph" not in sections:
            graph["note"] += (
                ". Its net section is read with the JARVIS set up here, so net shows once "
                "JARVIS is set up on the site; null until then is not empty"
            )
    form = net.get("form") if net else None
    if source != "site" or (net is not None and form != "v1"):
        unset = (
            "The site's jarvis_graph setting is relay: the graph kept here, whatever the "
            "site publishes. "
            if graph_setting == jarvis_submit.OWN_GRAPH
            else "The site's jarvis_graph setting names this graph. "
            if source == "setting"
            else "The site's graph has no net section in JARVIS's v1 form. "
            if source == "site"
            else "The site publishes no resource graph ($JARVIS_RESOURCE_GRAPH is unset). "
        )
        lands = (
            "into the graph kept here"
            if source == "relay"
            else "as a proposal the person then confirms into the graph"
        )
        graph["collect"] = {
            "exec": scripts.graph_collect_command(remote_dir, scheduler, jarvis, graph_setting),
            "pipeline": pipeline,
            "plan": {"kind": "resource_graph", "summary": summary, "submits": job is not None},
            "note": (
                unset + "The network collection job collects the networks on compute "
                f"nodes, {lands}; run this with exec (and this plan on a guarded site) once "
                "the person approves, then describe again"
            ),
        }
    if graph["net"] is None and graph_text.strip():
        graph["detail"] = quoted(graph_text)
    info = SiteInfo(
        adapter=adapter,
        address=address,
        scheduler=scheduler if scheduler != "none" else None,
        queues=queues or [partition.name for partition in partitions],
        partitions=partitions,
        accounts=accounts,
        mpi=cast(dict[str, Any], (sched or {}).get("mpi") or {}),
        facts={
            "host": first("host"),
            "os": first("os"),
            "machine": first("machine"),
            # The host relay reaches, a login node on most sites: not a compute fact.
            "login_cpus": int(cpus) if cpus and cpus.isdigit() else None,
            "compute_cores": compute_cores,
            "cpu": cpu,
            "home": first("home"),
            **site_outputs.dir_facts(remote_dir, outputs_dir),
            "resource_graph": graph,
            "sched": _sched_facts(sched, sections, sched_text, sinfo),
            "jarvis": _jarvis_facts(
                remote_dir, jarvis, graph_setting, python_version=first("jarvis_python")
            ),
        },
        verbs=sorted(verbs),
    )
    return Described(info=info, compute_cores=compute_cores, partitions=partitions)


def _billing_fact(sched: dict[str, Any] | None, sections: dict[str, list[str]]) -> Any:
    """Return the site's billing section from JARVIS or its resource graph, or None."""
    if sched is not None and sched.get("billing") is not None:
        return sched["billing"]
    text = "\n".join(sections.get("billing", [])).strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _node_facts(sections: dict[str, list[str]]) -> dict[str, Any] | None:
    """The per-node facts the person confirmed into the graph, as JARVIS reports them.

    None before relay has set up JARVIS on the site. A JARVIS that cannot report
    them yet gives a ``note`` and the output it printed.
    """
    if "node_facts" not in sections:
        return None
    printed = "\n".join(sections["node_facts"])
    report = jarvis_submit.graph_report(printed)
    if report is None or not isinstance(report.get("nodes"), dict):
        return {
            "nodes": None,
            "note": "JARVIS gave no node facts report",
            "detail": quoted(printed),
        }
    return {
        "nodes": report["nodes"],
        "count": report.get("count"),
        "unknown": report.get("unknown"),
        "note": (
            "Facts the person confirmed about single nodes, each with who measured it, how, "
            "when and the evidence. None of them is acted on; propose one with site_fact"
        ),
    }


def _sched_facts(
    sched: dict[str, Any] | None,
    sections: dict[str, list[str]],
    text: str,
    sinfo: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if sched is not None:
        return sched_info.site_facts(sched)
    if "nosched" in sections:
        if sinfo is not None:
            return {
                "source": "sinfo",
                "observed_at": utc_now().isoformat(),
                "note": (
                    "JARVIS is not set up on this site yet, so the partitions are "
                    "the sinfo query JARVIS's sched info reads, as of observed_at; "
                    "JARVIS's report replaces them once it is set up"
                ),
            }
        return {"note": "JARVIS is not set up on this site yet; a package job asks to"}
    return {"note": "jarvis sched info gave no report", "detail": quoted(text) or None}


def _jarvis_facts(
    remote_dir: str,
    jarvis: str,
    graph_setting: str,
    *,
    python_version: str | None = None,
) -> dict[str, Any]:
    home = remote_dir.rstrip("/") or "/"
    facts: dict[str, Any] = {
        "exec": scripts.jarvis_command(remote_dir, jarvis, graph_setting),
        "read": ["jarvis"],
        "root": jarvis_submit.site_root(home),
        "spack_root": posixpath.join(home, jarvis_submit.SPACK_DIR),
        "note": (
            "exec_read + sched info|rg facts show|rg nodefacts show|rg skill list|show NAME "
            "+json: no plan. "
            "exec_read + spack find|info|spec, named bare: the Spack at spack_root. "
            "exec + rg facts answer|rg skill set|rg net set|spack prepare --root <spack_root> "
            "--site_spack <root> +json, once the person agrees; a guarded site asks a plan"
        ),
    }
    if python_version is not None:
        facts["python_version"] = python_version
    return facts
