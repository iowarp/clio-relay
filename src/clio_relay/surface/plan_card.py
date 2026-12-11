"""JARVIS's plan on a job's one approval, and the approval again when the plan changed.

Every approval of a ``run`` or ``serve`` is built the same way, whatever raises it
(the card a host that leaves the confirm to relay gets, or the site's spend rule):
before the ask, :func:`plan_first` has JARVIS check the job's software
(:meth:`~clio_relay.adapters.base.BaseAdapter.install_check`), so the install
choices, any install and the environment JARVIS loads are settled first
(:data:`SOFTWARE_FIRST`). Only then does the adapter plan the job JARVIS would
submit (:meth:`~clio_relay.adapters.base.BaseAdapter.plan_job`). The plan stays
on the record, so the ask shows JARVIS's directives, components, couplings,
advisories, what the sealed job asks the scheduler for (quoted from the sealed
text), and that the plan and its text are sealed (:func:`job_message`); their
sha256s stay in the ask's binding, not the person's text. ``describe(job)``
shows the plan and its text (:func:`sealed`). For a PSI/J job the sealed text is
the job description JARVIS hands PSI/J, which writes the batch script from it at
submit; once submitted, ``describe(job)`` also shows the script PSI/J wrote and
its sha256 (``batch_script``). The submit is bound to it
(:func:`~clio_relay.jarvis_plan.bound`), and the yes submits exactly that sha256.
A serve's job is the one its start
submits, connector and all (:class:`~clio_relay.adapters.hooks.PlansServices`),
and the start keeps what that plan chose. A spec JARVIS refuses there (its check,
or the package's own ``check_config``) comes back to the agent in the package's
words, with no ask. When JARVIS refuses the submit because
the plan changed since the yes, :func:`refused` plans again and asks the person
once more, saying what changed in plain words, even when only the input JARVIS
seals moved: no plan is submitted under a yes that named another sha256. When
the site, its link or JARVIS fails to plan a package job, the agent gets that
failure and nobody is asked (:data:`UNPLANNED`, :func:`~clio_relay.jarvis_plan.no_plan`).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, cast

from clio_relay import jarvis_batch, jarvis_plan, jarvis_submit
from clio_relay.adapters.base import BaseAdapter
from clio_relay.adapters.hooks import (
    SERVICE_CHOICES,
    Ask,
    Charge,
    GuardDecision,
    PlansServices,
    ask_source,
)
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec
from clio_relay.site.graph import SIZED_KEY, sized
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import installing, job_card, sealed_text
from clio_relay.surface.guarding import approval_message

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

ROUNDS = "plan_rounds"
MAX_ROUNDS = 2
CHANGES = "plan_changes"
"""What changed in JARVIS's plan since the yes, as the ask again listed it."""
CHANGED = "JARVIS's plan changed since your yes, so CLIO asks again with the new plan."
SOFTWARE_FIRST = "software_first"
"""The ``record.result`` key of the install refusal JARVIS's check gave before the card.

The job's own ask waits until the software and its environment are settled
(:mod:`~clio_relay.surface.installing`), so the plan it seals no longer moves
after the yes.
"""
UNBOUND = frozenset({"plan_sha256", "script"})
"""What a serve's plan leaves out when its serve hook cannot say which job its
start submits: the start adds a connector the plan did not see, so the yes binds
no plan."""
SERVICE_NOTE = (
    "CLIO adds the service's connector to this job when it starts it, so the "
    "batch script is made then."
)
NO_PLAN = "no_plan"
"""The data key of a refusal saying why JARVIS made no plan, so nobody was asked."""
UNPLANNED = frozenset(
    {
        RefusalReason.UNREACHABLE,
        RefusalReason.TIMEOUT,
        RefusalReason.PUNCH_FAILED,
        RefusalReason.HOST_KEY_UNVERIFIED,
        RefusalReason.ADAPTER_UNAVAILABLE,
        RefusalReason.LOGIN_LIMIT,
        RefusalReason.SUBMIT_FAILED,
    }
)
"""Refusals that say the site, its link or JARVIS failed to plan, not that the job is refused."""
SIGN_IN_FIRST = "CLIO signs in to the site first, and JARVIS plans the job only then"
NOT_PLANNED = "JARVIS has not planned this job"
PARTITION = "partition_facts"
"""The ``record.result`` key of the current facts of the partition the job runs in.

Nodes, idle nodes, cores and memory per node and the time limit, as the guard
read them from ``describe`` when the card was made (``observed_at``), so the
job is sized from current facts rather than an earlier describe.
"""


async def plan_first(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    *,
    adapter: BaseAdapter[Any],
    decision: GuardDecision,
) -> tuple[dict[str, Any] | None, str]:
    """Keep on ``record`` the plan of the package job its card asks about, when there is one.

    Only a package run or serve whose card is the first ask plans here: a
    package review comes before JARVIS may load the package. JARVIS checks the
    job's software first: when it needs an install, a choice or a check job,
    that refusal is raised (:func:`~clio_relay.surface.installing.install_kind`)
    and the card waits for it (:data:`SOFTWARE_FIRST`). When the site, its
    link or JARVIS fails to plan it, that is raised in the adapter's words and
    nobody is asked: a yes submits the plan the person saw, and there is none. A
    spec JARVIS refuses (its check, or the package's own ``check_config``) is
    raised, in the package's words, before the card is asked. An adapter with no
    plan stage makes none, and its card shows the job as relay records it. It
    returns the plan, or None and why there is none.
    """
    if not _plans(record, decision):
        return None, NOT_PLANNED
    plan, kept = await _plan(service, site, record, adapter, check=True)
    why = NOT_PLANNED
    current = await _partition(service, site, record)
    if current is not None:
        kept = {**kept, PARTITION: current}
    if plan is not None or current is not None:
        record.result = {
            **(record.result or {}),
            **({jarvis_plan.KEY: plan} if plan is not None else {}),
            **kept,
        }
    return plan, why


def sizing(
    service: RelayService,
    site: SiteEntry,
    job: JobSpec,
    plan: dict[str, Any] | None,
    why: str,
) -> dict[str, Any] | None:
    """How ``plan`` sizes the job's Slurm CPUs per rank, or a typed unknown saying why not.

    The site script's ``clio-relay.cores.v1`` record JARVIS's plan carries
    (:data:`~clio_relay.site.graph.SIZED_KEY`), so the approval shows the very
    sizing the submit makes. Only a package job asking cores per rank is sized,
    and only on Slurm: None for any other. Without a plan, or with a plan that
    carries no such record, the record is unknown, with no CPUs and the reason,
    unless the site's last ``describe`` says it runs no Slurm.
    """
    cores = job.resources.cpu_cores_per_process
    if cores is None or not job.steps():
        return None
    found: object = (plan or {}).get(SIZED_KEY)
    if isinstance(found, dict):
        return cast(dict[str, Any], found)
    if plan is not None:
        why = "JARVIS's plan carries no record of how the site script sizes it"
    described: object = getattr(service.guard, "described", None)
    info = cast(Callable[[SiteEntry], object], described)(site) if callable(described) else None
    if info is not None and getattr(info, "scheduler", None) != "slurm":
        return None
    return {
        "schema_version": jarvis_submit.SIZED_SCHEMA,
        "cores_per_rank": cores,
        "scheduler": None,
        "unit": None,
        "threads_per_core": None,
        "cpus_per_task": None,
        "unknown": f"not known yet: {why}",
    }


def sizing_line(record: dict[str, Any] | None) -> str | None:
    """The one line an ask shows of :func:`sizing`'s record, or None."""
    return sized({SIZED_KEY: record}) if record is not None else None


def keep_sizing(ask: Ask, record: OperationRecord, found: dict[str, Any] | None) -> None:
    """Keep :func:`sizing`'s record on the ask (``_meta``) and on the operation's result."""
    if found is None:
        return
    ask.meta = {**(ask.meta or {}), SIZED_KEY: found}
    record.result = {**(record.result or {}), SIZED_KEY: found}


def package_job(record: OperationRecord) -> bool:
    """Say whether the record is a package run or serve, a job JARVIS plans."""
    return record.kind in ("run", "serve") and bool(installing.job_of(record).steps())


def reviewed_first(record: OperationRecord, decision: GuardDecision) -> bool:
    """Say whether a package run or serve waits on reviews before JARVIS may check it."""
    return bool(decision.data.get("asks")) and package_job(record)


def _plans(record: OperationRecord, decision: GuardDecision) -> bool:
    """Say whether JARVIS may plan the record's job now: a package run or serve, reviewed."""
    return not decision.data.get("asks") and package_job(record)


async def _partition(
    service: RelayService, site: SiteEntry, record: OperationRecord
) -> dict[str, Any] | None:
    """The current facts of the partition the record's job runs in (:data:`PARTITION`)."""
    facts: object = getattr(service.guard, "partition_facts", None)
    if not callable(facts):
        return None
    try:
        job = installing.job_of(record)
        read = cast(Callable[..., Awaitable[object]], facts)
        found = await read(site, job.attributes.queue_name)
    except Exception:
        logger.info("no partition facts for %s", record.operation_id, exc_info=True)
        return None
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


async def _plan(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    adapter: BaseAdapter[Any],
    *,
    check: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """JARVIS's plan of the job the record submits, and what its start keeps.

    ``check`` has JARVIS check the job's software on the very spec it then
    plans, first, on an adapter that plans and installs package jobs: an
    install refusal is raised as it is, so the install is settled before the
    plan is sealed.
    """
    serve = record.kind == "serve"
    kept: dict[str, Any] = {}
    try:
        job = installing.job_of(record)
        job = _as_service(job) if serve else job
        spec = await service.guard.prepare(site, job, adapter=adapter, service=serve)
        hook = service.serve_hook
        bound = not serve
        if serve and isinstance(hook, PlansServices):
            whole = ServiceSpec.model_validate(record.spec).model_copy(update={"job": spec})
            planned = await hook.plan_job(site, adapter, whole, record)
            if planned is not None:
                spec, kept, bound = planned[0], {SERVICE_CHOICES: planned[1]}, True
        if check and _checks_first(adapter):
            await adapter.install_check(spec, operation_id=record.operation_id)
        plan = await adapter.plan_job(spec, operation_id=record.operation_id)
    except Refusal as refusal:
        if installing.install_kind(refusal) is not None:
            raise  # the software is settled first (SOFTWARE_FIRST)
        if refusal.reason not in UNPLANNED or refusal.data.get(NO_PLAN):
            raise  # the job itself is refused, or the refusal already says why there is no plan
        # The site, its link or JARVIS failed to plan: the agent hears it in the
        # adapter's words, and nobody is asked about a job relay cannot seal.
        raise Refusal(
            refusal.reason,
            f"{refusal.message}. {jarvis_plan.NO_PLAN_ASKS}",
            **{**refusal.data, NO_PLAN: True},
        ) from refusal
    except Exception as exc:
        logger.info("planning %s failed", record.operation_id, exc_info=True)
        raise jarvis_plan.no_plan(
            f"planning failed: {str(exc) or type(exc).__name__}", site=site.title
        ) from exc
    if plan is None:
        return None, {}  # an adapter with no plan stage: its card shows the job as recorded
    if bound:
        return plan, kept
    return {key: value for key, value in plan.items() if key not in UNBOUND}, {}


def unbound(plan: dict[str, Any]) -> bool:
    """Say whether a serve's plan binds nothing (:data:`UNBOUND`)."""
    return not plan.get("plan_sha256")


def _checks_first(adapter: BaseAdapter[Any]) -> bool:
    """Say whether the adapter plans package jobs and checks and installs their software."""
    return all(
        getattr(type(adapter), hook, None) is not getattr(BaseAdapter, hook)
        for hook in ("plan_job", "install_check", "install")
    )


def software_refusal(record: OperationRecord) -> Refusal | None:
    """The install refusal a card waits on (:data:`SOFTWARE_FIRST`), when there is one."""
    found: object = (record.result or {}).get(SOFTWARE_FIRST)
    if not isinstance(found, dict):
        return None
    stored = cast(dict[str, Any], found)
    data = stored.get("data")
    return Refusal(
        RefusalReason(str(stored["reason"])),
        str(stored["message"]),
        **(cast(dict[str, Any], data) if isinstance(data, dict) else {}),
    )


def _as_service(job: JobSpec) -> JobSpec:
    """The service's package job with its serving step marked, as its start marks it."""
    marked = any(step.service for step in job.steps())
    steps = [
        step.model_copy(update={"service": step.service or not marked}) for step in job.steps()
    ]
    return job.with_steps(steps)


def plan_of(record: OperationRecord) -> dict[str, Any] | None:
    """The plan the record's submit is bound to, if any."""
    found = (record.result or {}).get(jarvis_plan.KEY)
    return found if isinstance(found, dict) else None  # pyright: ignore[reportUnknownVariableType]


def sealed(record: OperationRecord) -> dict[str, Any]:
    """What ``describe(job)`` shows of the plan the approval seals, from the first ask on.

    The sealed plan itself (``sealed_plan``: JARVIS's directives, components and
    the text it submits), its ``plan_sha256``, that text's ``script_sha256`` and
    the text (``script``), and how it sizes the Slurm CPUs per rank, so the person
    or agent can check the very job the yes submits before saying it. Once the job
    is submitted, ``batch_script`` is the script the scheduler was given, read
    back from the site with its sha256 (:func:`~clio_relay.jarvis_batch.parse`).
    """
    plan = plan_of(record)
    found = (record.result or {}).get(SIZED_KEY) or (plan or {}).get(SIZED_KEY)
    script: object = (plan or {}).get("script")
    text = cast(dict[str, Any], script).get("text") if isinstance(script, dict) else None
    written = record.handle.data.get(jarvis_batch.KEY) if record.handle else None
    return {
        "plan_sha256": (plan or {}).get("plan_sha256"),
        "script_sha256": jarvis_plan.script_sha(plan) if plan else None,
        "script": text if isinstance(text, str) else None,
        "script_kind": sealed_text.script_kind(plan),
        "sealed_plan": plan,
        SIZED_KEY: found,
        jarvis_batch.KEY: written if isinstance(written, dict) else None,
    }


def job_message(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    job: JobSpec,
    charge: Charge,
    action: str,
    why: str,
    *,
    spend_rule: bool = True,
) -> tuple[str, dict[str, Any] | None]:
    """What every approval of a run or serve says of its job, and how it sizes it.

    One builder for the card, the spend ask and the ask again after a plan
    change: the nodes, ranks per node, cores per rank and whole nodes the job
    asks for; how the plan the yes is sealed to sizes its Slurm CPUs per rank
    (cores x the graph's threads per core), or the typed unknown and why
    (:func:`sizing`); the walltime, queue and cost; then JARVIS's plan and that
    it is sealed (:func:`plan_text`). ``spend_rule=False`` leaves out the line on why
    the spend rule asks. It returns the text and :func:`sizing`'s record.
    """
    plan = plan_of(record)
    found = sizing(service, site, job, plan, why)
    lines = approval_message(
        action,
        site,
        charge,
        job.steps(),
        pilot=job.pilot,
        exclusive=job.resources.exclusive_node_use,
        sizing=sizing_line(found),
    ).split("\n")
    text = "\n".join(lines if spend_rule else lines[:-2])
    if plan is not None:
        text += "\n\n" + plan_text(record.kind, plan)
    return text, found


def plan_text(kind: str, plan: dict[str, Any]) -> str:
    """JARVIS's plan as an approval shows it: what it asks the scheduler for, and that it is sealed.

    What the sealed job asks the scheduler for is quoted as it stands in the
    sealed text, so the person reads what Slurm (or PBS, LSF, Flux) is asked
    for, not relay's account of it (:func:`script_request`). The sha256s the yes
    is sealed to stay in the ask's binding, never in the person's text.
    """
    text = jarvis_plan.summary(plan, with_sizing=False)
    if not plan.get("plan_sha256"):
        return f"{text}\n{SERVICE_NOTE}" if kind == "serve" else text
    lines = [text]
    if asked := sealed_text.script_request(plan):
        lines.append(asked)
    lines.append(sealed_text.sealed_line(plan, scripted=bool(jarvis_plan.script_sha(plan))))
    return "\n".join(lines)


def bound(spec: JobSpec, record: OperationRecord) -> JobSpec:
    """``spec`` bound to the plan the person said yes to, when the card showed one."""
    return jarvis_plan.bound(spec, plan_of(record))


async def refused(
    service: RelayService, operation_id: str, site: SiteEntry, refusal: Refusal
) -> OperationRecord:
    """Plan again when JARVIS's plan changed since the yes; hand any other refusal on.

    JARVIS refuses a submit whose script or sealed input differ from the plan
    the yes named. Relay plans again and asks the person once more, once at
    most, with what changed (:func:`~clio_relay.jarvis_plan.changes`). When
    nothing the card shows changed, the ask says in plain words that only the
    input JARVIS seals did: the yes submits the plan its binding names and no
    other. When JARVIS plans the very plan it refused, it cannot
    keep its own plan, and the operation fails.
    """
    record = service.operation(operation_id)
    card = _card_of(service, record)
    old = plan_of(record)
    if not jarvis_plan.changed(refusal) or old is None or card is None:
        return await installing.ask_install(service, operation_id, site, refusal)
    adapter = service.adapter_named(site, record.adapter)
    try:
        plan, kept = await _plan(service, site, record, adapter)
    except Refusal as now:
        return service.finish(operation_id, OperationState.FAILED, now)
    if plan is None:
        return service.finish(operation_id, OperationState.FAILED, refusal)
    submitted = jarvis_plan.refused_digests(refusal)
    if not plan.get("plan_sha256"):
        return service.finish(operation_id, OperationState.FAILED, refusal)
    if plan.get("plan_sha256") == old.get("plan_sha256"):
        return service.finish(operation_id, OperationState.FAILED, _unkept(site, plan, submitted))
    what = jarvis_plan.changes(old, plan) or [sealed_input_moved(old, plan)]
    rounds = int((record.result or {}).get(ROUNDS) or 0)
    if rounds >= MAX_ROUNDS:
        return service.finish(operation_id, OperationState.FAILED, refusal)
    message = _swapped(ask_source(card), plan_text(record.kind, old), plan_text(record.kind, plan))
    job = installing.job_of(record)
    was = sizing_line(sizing(service, site, job, old, NOT_PLANNED))
    now = sizing_line(sizing(service, site, job, plan, NOT_PLANNED))
    if was and now:
        message = _swapped(message, was, now)
    listed = "\n".join(
        f"  - {line.strip()}" if line.startswith("  ") else f"- {line}" for line in what
    )
    binding = {**card.binding, "plan_sha256": plan.get("plan_sha256")}
    binding.pop("script_sha256", None)
    if script := jarvis_plan.script_sha(plan):
        binding["script_sha256"] = script
    ask = await service.ask_provider.approve(
        site=site,
        operation_id=operation_id,
        message=f"{CHANGED}\n\nWhat changed:\n{listed}\n\n{message}",
        binding=binding,
        title=f"Submit the changed plan on {site.title}",
        yes=(
            "CLIO submits the job with the changed plan: "
            f"{'; '.join(line.strip() for line in what)}."
        ),
        no="Nothing is submitted and nothing is spent.",
        plain=False,
    )
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final:
            return record
        record.result = {
            **(record.result or {}),
            jarvis_plan.KEY: plan,
            **kept,
            ROUNDS: rounds + 1,
            CHANGES: what,
        }
        found = sizing(service, site, job, plan, NOT_PLANNED)
        keep_sizing(ask, record, found)
        record.asks = [*record.asks, ask.ask_id]
        record.move(OperationState.AWAITING_INPUT, CHANGED)
        ask.meta = {**(ask.meta or {}), job_card.JOB_META: job_card.snapshot(service, record)}
        service.asks.put(ask.ask_id, ask)
        service.operations.put(operation_id, record)
    return record


def _swapped(text: str, old: str, new: str) -> str:
    """Put ``new`` where ``old`` stands in ``text``, as plain lines or as ``- `` evidence lines."""
    listed = "\n".join(f"- {line}" for line in old.splitlines())
    if listed in text:
        return text.replace(listed, "\n".join(f"- {line}" for line in new.splitlines()))
    return text.replace(old, new)


def sealed_input_moved(old: dict[str, Any], plan: dict[str, Any]) -> str:
    """The plain-words change when only the input JARVIS seals moved, not what the card shows.

    Both sha256s stay in the plans the ask's binding and record keep.
    """
    return (
        "Only the input JARVIS seals changed, which the card does not show, such as the "
        "environment a software check filled in; the directives, components and "
        "batch script are the same, but it is a different plan, so it needs its own yes"
    )


def _unkept(site: SiteEntry, plan: dict[str, Any], submitted: dict[str, Any]) -> Refusal:
    """The refusal when JARVIS refuses a submit off the plan it makes again unchanged."""
    return Refusal(
        RefusalReason.SUBMIT_FAILED,
        f"JARVIS on {site.title} refused the submit as off its plan, yet planning again "
        "gives that same plan: its plan and "
        "its submit render the job differently, so CLIO stops rather than ask again. "
        "This is JARVIS's to fix.",
        kinds=[jarvis_plan.PLAN_CHANGED],
        plan_sha256=plan.get("plan_sha256"),
        plan_input_sha256=plan.get("input_sha256"),
        plan_script_sha256=jarvis_plan.script_sha(plan),
        submit_rendered=submitted,
        retry=False,
    )


def _card_of(service: RelayService, record: OperationRecord) -> Ask | None:
    """The ask whose yes sealed the record's plan: its card, or its spend ask."""
    from clio_relay.surface.confirm import CARD_KIND

    for ask_id in reversed(record.asks):
        ask = service.asks.get(ask_id)
        if ask is None:
            continue
        if ask.binding.get("kind") == CARD_KIND or ask.binding.get("plan_sha256"):
            return ask
    return None
