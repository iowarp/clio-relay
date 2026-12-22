"""The question relay asks before JARVIS installs a package's software on a site.

It is built from JARVIS's install report (``ppl install +check +json``): what is
reused, what is built, which choices JARVIS replays from the site's decisions
record, and how many questions follow.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, cast

from clio_relay.adapters.charge import Charge
from clio_relay.install_size import sizing_text
from clio_relay.jarvis_report import (
    applied_decisions,
    build_facts,
    choice_issues,
    install_summary,
    site_copy_facts,
)
from clio_relay.surface.guarding import cost_text, node_hours_text


def install_message(
    report: Mapping[str, Any],
    *,
    site: str,
    package: str,
    names: Mapping[str, str] | None = None,
    walltime: str | None = None,
    run: bool = True,
    settings: Sequence[tuple[str, str]] = (),
    plan: Mapping[str, Any] | None = None,
    charge: Charge | None = None,
) -> str:
    """Return the approval question for installing the package's software on the site.

    ``walltime`` is the install job's, when the adapter reported it; ``plan`` is
    JARVIS's planned install job (partition, nodes, cores, walltime, and whether
    the build time estimate is known). ``run`` is False for an install ahead of
    any run, which launches nothing after it. The choices JARVIS replays from its
    decisions record (:func:`applied_decisions`) are named, so the person sees
    what is reused without being asked again. ``settings`` are the job's install
    settings, ``(JARVIS's question, value)``, which JARVIS records for the site
    with this install.
    """
    return _install_message(
        report,
        site=site,
        package=package,
        names=names,
        walltime=walltime,
        run=run,
        given=_settings_line(settings, site=site),
        plan=plan,
        charge=charge,
    )


def _settings_line(settings: Sequence[tuple[str, str]], *, site: str) -> str:
    if not settings:
        return ""
    named = "; ".join(f"{question} {value}" for question, value in settings)
    return f"With the install setting(s) the agent gives, which JARVIS records for {site}: {named}."


def _plan_job_phrase(
    plan: Mapping[str, Any] | None,
    walltime: str | None,
    *,
    kind: str = "a build job",
    charge: Charge | None = None,
) -> str:
    """Describe JARVIS's planned install or check job using the shared spend wording."""
    raw_install_job = plan.get("install_job") if plan else None
    install_job: Mapping[str, Any] = (
        cast(Mapping[str, Any], raw_install_job) if isinstance(raw_install_job, Mapping) else {}
    )
    partition = (
        install_job.get("partition")
        or (plan.get("partition") if plan else None)
        or (charge.queue if charge is not None else None)
    )
    cost = cost_text(charge) if charge is not None else None
    if cost is not None:
        where = f" on {partition}" if isinstance(partition, str) and partition else ""
        return f"{kind}{where} for {cost}"
    if not plan:
        return f"{kind} of up to {walltime}" if walltime else kind
    bits: list[str] = []
    nodes = install_job.get("nodes") or plan.get("nodes")
    exclusive = install_job.get("exclusive") is True
    if exclusive:
        n = nodes if isinstance(nodes, int) and not isinstance(nodes, bool) and nodes > 0 else 1
        bits.append("1 whole node" if n == 1 else f"{n} whole nodes")
    else:
        cores = install_job.get("cpus_per_task") or install_job.get("ntasks")
        if isinstance(cores, int) and not isinstance(cores, bool) and cores > 0:
            bits.append(f"{cores} core" if cores == 1 else f"{cores} cores")
        if isinstance(nodes, int) and not isinstance(nodes, bool) and nodes > 1:
            bits.append(f"{nodes} nodes")
        elif not bits and isinstance(nodes, int) and not isinstance(nodes, bool) and nodes == 1:
            bits.append("1 node")
    if isinstance(partition, str) and partition:
        bits.append(f"on {partition}")
    time_text = install_job.get("time") or plan.get("time") or walltime
    if isinstance(time_text, str) and time_text:
        bits.append(f"up to {time_text}")
    return f"{kind} ({', '.join(bits)})" if bits else kind


def check_message(
    *,
    site: str,
    package: str,
    walltime: str | None = None,
    run: bool = True,
    plan: Mapping[str, Any] | None = None,
    charge: Charge | None = None,
) -> str:
    """Return the approval question for submitting a JARVIS dependency check job."""
    job = _plan_job_phrase(plan, walltime, kind="a dependency check job", charge=charge)
    after = f"before {package} runs" if run else f"for {package} (nothing runs after it)"
    sized = sizing_text(plan, site=site)
    return (
        f"JARVIS has no recorded software check for {package} on {site} yet. "
        f"It runs {job} {after} that builds nothing; if software is missing, the build "
        f"follows as its own job on one whole node with its own approval ask. "
        f"{sized + ' ' if sized else ''}Submit the dependency check job on {site}?"
    )


def check_meanings(
    *, site: str, package: str, run: bool = True, charge: Charge | None = None
) -> tuple[str, str, str]:
    """Return the dependency-check approval's title and what Approve and Decline each do."""
    then = f", then continues with {package}." if run else "; nothing runs after it."
    stops = f" and {package} does not run." if run else "."
    cost = cost_text(charge) if charge is not None else None
    using = f" ({cost})" if cost else ""
    return (
        f"Dependency check for {package} on {site}",
        (
            f"JARVIS submits a dependency check job on {site}{using} (builds nothing; "
            f"any build follows as its own job with its own ask){then}"
        ),
        f"No job is submitted on {site}{stops}",
    )


def _install_message(
    report: Mapping[str, Any],
    *,
    site: str,
    package: str,
    names: Mapping[str, str] | None,
    walltime: str | None,
    run: bool,
    given: str,
    plan: Mapping[str, Any] | None = None,
    charge: Charge | None = None,
) -> str:
    summary = install_summary(report, names)
    applied = applied_decisions(report)
    asked = len(choice_issues(report))
    found = build_facts(report, names)
    reuse = ""
    if applied:
        named = ", ".join(
            f"{item.get('subject') or item.get('package') or 'a choice'} {item['constraint']}"
            for item in applied
        )
        where = report.get("decisions_path")
        kept = f" in {where}" if isinstance(where, str) and where else ""
        reuse = f" JARVIS applies the {named} chosen for {site} before (kept{kept})."
    if given:
        reuse = f"{reuse} {given}"
    before = f"before {package} runs" if run else f"for {package}"
    then = "then the run goes ahead" if run else "and nothing runs after it"
    last = "before the run" if run else "ahead of any run; nothing runs after it"
    if not found and asked:
        return (
            f"JARVIS needs {asked} choice(s) from you {before} on {site}; nothing has to be "
            f"installed. It applies your answers in a short job on the site, {then}.{reuse} "
            f"Answer JARVIS's questions for {package} on {site}?"
        )
    if not found:
        return (
            f"JARVIS applies its recorded choices for {site} in a short job {before}; "
            f"nothing has to be installed.{reuse} Apply them for {package} on {site}?"
        )
    parts = [_finding(item, site=site) for item in found]
    parts[:0] = _no_site_copy(report)
    if summary["reuse"]:
        parts.append(f"Already on {site}: " + ", ".join(summary["reuse"]) + ".")
    if asked:
        parts.append(f"JARVIS has {asked} question(s) for you after this.")
    if reuse:
        parts.append(reuse.strip())
    job = _plan_job_phrase(plan, walltime, charge=charge)
    parts.append(_where_built(report, site=site, job=job, last=last))
    sized = sizing_text(plan, site=site)
    if _build_choice(report) != "login_limited" and sized:
        parts.append(sized)
    parts.append(f"Install the software {package} needs on {site}?")
    return " ".join(parts)


def resized_build(
    *,
    site: str,
    package: str,
    run: bool,
    plan: Mapping[str, Any] | None,
    charge: Charge | None,
    approved: float | None,
) -> tuple[str, str, str, str]:
    """Return the question, title, Approve and Decline for a build JARVIS planned anew.

    After the person's answers JARVIS plans the build job again; when it now
    holds more than the person approved, the new job is asked for itself.
    """
    job = _plan_job_phrase(plan, None, charge=charge)
    before = f", more than the {node_hours_text(approved)} approved before" if approved else ""
    sized = sizing_text(plan, site=site)
    then = f", then {package} runs." if run else "; nothing runs after it."
    stops = f" and {package} does not run." if run else "."
    cost = cost_text(charge) if charge is not None else None
    using = f" ({cost})" if cost else ""
    return (
        f"With the answers given, JARVIS plans the build for {package} on {site} as "
        f"{job}{before}.{' ' + sized if sized else ''} Submit the build job on {site}?",
        f"Build for {package} on {site}",
        f"JARVIS submits the build job on {site}{using}{then}",
        f"No job is submitted on {site}{stops}",
    )


def _no_site_copy(report: Mapping[str, Any]) -> list[str]:
    """State JARVIS's ``site_copy_none`` facts: where it searched and found no site copy."""
    stated: list[str] = []
    for fact in site_copy_facts(report):
        text = fact.get("question") or fact.get("detail")
        if not isinstance(text, str) or not text.strip():
            package = fact.get("package") or fact.get("subject")
            if not isinstance(package, str) or not package:
                continue
            text = f"No site copy of {package} was found; JARVIS installs {package} with Spack."
        text = text.strip()
        stated.append(text if text.endswith((".", "!", "?")) else text + ".")
    return stated


def _finding(item: Mapping[str, Any], *, site: str) -> str:
    """Say what JARVIS's check found for one package and what it does about it.

    Only what JARVIS reported is said: the spec it looked for, how many of the
    spec's Spack packages the site already has, the MPI it builds against and
    its build estimate.
    """
    what = item["spec"] or item["package"]
    if item["method"] not in (None, "", "spack"):
        return f"JARVIS finds no {what} on {site} and installs it with {item['method']}."
    sentence = f"JARVIS's Spack check finds no installed {what} on {site}, so it builds one"
    total, present = item.get("total"), item.get("present")
    if isinstance(total, int) and isinstance(present, int):
        sentence += (
            f": {present} of the {total} Spack packages it needs are on {site} already "
            f"and {total - present} are built"
        )
    else:
        sentence += " with Spack"
    if item.get("estimate"):
        sentence += f", {item['estimate']} by JARVIS's estimate"
    sentence += "."
    mpi = _mpi_text(item.get("mpi"))
    if mpi:
        sentence += f" It builds against {mpi}."
    picked = _providers_text(item.get("providers"))
    return f"{sentence} Spack picks {picked}." if picked else sentence


def _providers_text(providers: object) -> str | None:
    """Name the provider Spack picked for each virtual other than MPI."""
    if not isinstance(providers, list):
        return None
    named: list[str] = []
    for raw in cast(list[object], providers):
        if not isinstance(raw, dict):
            continue
        facts = cast(dict[str, Any], raw)
        virtual, name, version = facts.get("virtual"), facts.get("name"), facts.get("version")
        if virtual == "mpi" or not isinstance(virtual, str) or not isinstance(name, str):
            continue
        label = f"{name} {version}" if isinstance(version, str) and version else name
        text = f"{label} for {virtual}"
        if text not in named:
            named.append(text)
    return ", ".join(named) or None


def _mpi_text(mpi: object) -> str | None:
    """Name the MPI JARVIS builds against: the site module when it comes from one."""
    if not isinstance(mpi, dict):
        return None
    facts = cast(dict[str, Any], mpi)
    name = facts.get("name")
    if not isinstance(name, str) or not name:
        return None
    version = facts.get("version")
    label = f"{name} {version}" if isinstance(version, str) and version else name
    modules = facts.get("modules")
    if isinstance(modules, list) and modules:
        listed = ", ".join(str(module) for module in cast(list[object], modules))
        return f"{label}, the site module {listed}"
    prefix = facts.get("prefix")
    return f"{label} at {prefix}" if isinstance(prefix, str) and prefix else label


def install_meanings(
    report: Mapping[str, Any],
    *,
    site: str,
    package: str,
    names: Mapping[str, str] | None = None,
    run: bool = True,
    charge: Charge | None = None,
) -> tuple[str, str, str]:
    """Return the install approval's title and what Approve and Decline each do.

    Built from the same JARVIS report as :func:`install_message`. Relay
    recommends neither answer; the person decides.
    """
    found = build_facts(report, names)
    then = f", then {package} runs." if run else "; nothing runs after it."
    stops = f" and {package} does not run." if run else "."
    if not found:
        return (
            f"JARVIS's choices for {package} on {site}",
            f"JARVIS applies the choices in a short job on {site}{then}",
            f"Nothing changes on {site}{stops}",
        )
    actions: list[str] = []
    for item in found:
        what = item["spec"] or item["package"]
        if item["method"] in (None, "", "spack"):
            took = f" ({item['estimate']})" if item.get("estimate") else ""
            actions.append(f"builds {what} with Spack{took}")
        else:
            actions.append(f"installs {what} with {item['method']}")
    cost = cost_text(charge) if charge is not None else None
    using = f" ({cost})" if cost else ""
    return (
        f"Software for {package} on {site}",
        f"JARVIS {_joined(actions)} on {site}{_where_short(report)}{using}{then}",
        f"Nothing is built or installed on {site}{stops}",
    )


def _joined(items: list[str]) -> str:
    if len(items) <= 1:
        return "".join(items)
    return ", ".join(items[:-1]) + " and " + items[-1]


def _build_choice(report: Mapping[str, Any]) -> object:
    """JARVIS's build placement (``placement.build.choice``), ``None`` when unsaid."""
    placement: object = report.get("placement")
    build = cast(dict[str, Any], placement).get("build") if isinstance(placement, dict) else None
    return cast(dict[str, Any], build).get("choice") if isinstance(build, dict) else None


def _where_short(report: Mapping[str, Any]) -> str:
    """Where JARVIS builds, as a phrase after the site, when its placement says."""
    choice = _build_choice(report)
    if choice == "login_limited":
        return ", on the login host under its own limits"
    if choice == "compute_job":
        return ", in an install job"
    return ""


def _where_built(report: Mapping[str, Any], *, site: str, job: str, last: str) -> str:
    """Say where JARVIS builds, from its build placement (``placement.build.choice``).

    Relay sets no placement: the site's answer to JARVIS's ``install_placement``
    question does, and JARVIS chooses the limits on the login host.
    """
    placement: object = report.get("placement")
    build = cast(dict[str, Any], placement).get("build") if isinstance(placement, dict) else None
    plan = cast(dict[str, Any], build) if isinstance(build, dict) else {}
    choice = plan.get("choice")
    if choice == "login_limited":
        return (
            f"JARVIS builds it on {site}'s login host under its own limits {last}, as a "
            "background task with no time limit that you can stop."
        )
    if choice is None and plan.get("questions"):
        return (
            f"Where JARVIS builds it, on the login host under its limits or as {job}, is "
            f"one of its questions; it installs it {last}."
        )
    return f"JARVIS installs it as {job} on the site {last}."
