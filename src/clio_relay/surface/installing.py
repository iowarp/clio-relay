"""Installing what a package job needs before it runs: its software, or JARVIS itself.

A package job's submit first runs JARVIS's light ``ppl install +check`` on the
login host, which runs no Spack: it answers from the record of the last check a
job made. When the site lacks the software, needs a decision, or has no matching
record yet, JARVIS exits 3 before anything reaches the scheduler and prints its
install report; the adapter raises that as
:func:`~clio_relay.jarvis_report.install_needed`. When the site has no JARVIS
at all, the adapter raises :func:`~clio_relay.jarvis_submit.missing_jarvis`.

Either refusal turns the operation back into asks instead of a failure:

- software: first one choice per issue JARVIS needs a person for, then, once
  JARVIS's check has no question left, one approval of the install (what is
  reused and what is built, and JARVIS's time for it). JARVIS asks its
  questions a few at a time, so each answered round goes back to JARVIS's check
  (``recheck``, below) until it asks nothing more; the approval is asked last,
  once, and a later round asks it again only when JARVIS names more to build
  than was approved. An issue no answer can fix fails the operation. Once the
  install is approved, relay submits
  ``jarvis ppl install +submit`` with the answers, follows the install job
  (its ``metadata.install`` progress and the end of ``install/install.log``)
  for as long as it takes, then submits the run again. While JARVIS still has
  questions, relay asks only the questions: JARVIS checks again
  with the answers in a job (``recheck``, ``ppl install +check +submit``), and
  the run goes ahead when that job finds the software all there, or relay asks
  to install what it finds missing. When JARVIS has no record to answer from
  (``install_unchecked``), relay plans that check job and asks for spend
  approval when the site's spend policy requires it, then submits the check job;
  if the light check still finds no record after a job ended, the operation
  fails with JARVIS's reason rather than loop. Where checks and builds run is
  the site's answer to JARVIS's ``install_placement`` question, relayed like the
  others: when the person placed the build on the login host
  (``login_limited``), JARVIS's own ``ppl install --answers`` runs there in the
  background under JARVIS's limits (:func:`~clio_relay.jarvis_exits.login_build`),
  relay follows it the same way with no time limit, and only a cancel stops it;
- JARVIS: one approval, then relay sets up the site's JARVIS root in its CLIO
  home (:data:`~clio_relay.jarvis_installs.SETUP_SCRIPT`) and submits the run
  again. When the new install holds a package the operation pinned at another
  digest, the operation ends instead, naming the change: its
  reviews and approvals bound the old package, so it is installed or run again.
  An ``install`` on a site not set up yet is that setup alone
  (:func:`~clio_relay.surface.install_op.set_up`): it ends once the root is
  set up. The approval is site-scoped: operations that find the site not set
  up at the same time share it, and the setup script's site lock makes the
  later setup wait for the first and reuse it.

JARVIS's site-scope questions (which MPI) are shared the same way: operations on
the site that get the same question hold one ask, and one answer moves them all
(:mod:`~clio_relay.surface.install_share`).

An ``install`` operation (:mod:`clio_relay.surface.install_op`) is the same flow
with no run: its submit is the light ``ppl install +check``, and it completes once
JARVIS's record says the software is all there.

The state lives in ``record.result["install"]``.

A check or build job JARVIS cannot size (:mod:`clio_relay.install_size`) is
neither asked nor submitted: the operation fails ``install_unsized``. One JARVIS
plans again after an answer is planned before it starts and asked again when it
holds more than was approved (:mod:`clio_relay.surface.install_gate`).

JARVIS replays the answers it records (which Spack, where checks and builds
run, a site copy and the like) on a later install while they are still among
its candidates, and asks again, with the earlier answer, when they no longer
are. Others (a "this time" placement, or one only a job can apply) hold only
for the call they are sent with. Relay keeps no answer state of its own for
either: what the person said is the operation's asks. Each round reads them
all (:func:`~clio_relay.surface.install_share.choice_answers`), the newest
answer to an issue winning, and sends JARVIS every one; JARVIS looks an answer
up only for an issue it raises. The install approval is one of those asks too:
its binding names the software it approves building (``build``), so a later
round of the operation is covered while JARVIS finds nothing more missing.
Relay asks only the issues JARVIS leaves open, and the install approval names
the decisions JARVIS applies
(:func:`~clio_relay.jarvis_report.applied_decisions`).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

from clio_relay import (
    install_failures,
    install_size,
    install_wording,
    jarvis_plan,
    jarvis_report,
    jarvis_submit,
)
from clio_relay.adapters.base import BaseAdapter, SiteInfo
from clio_relay.adapters.hooks import Ask, Charge
from clio_relay.asks.core import approval_covers as approval_covers
from clio_relay.jarvis_exits import build_refused, built_here, quoted, ran_here
from clio_relay.jarvis_site import Unset, pin_words, root_sentence
from clio_relay.jobs.endings import state_words
from clio_relay.jobs.handles import JobHandle, JobState, JobStatus
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec, canonical_digest
from clio_relay.site import pricing
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import install_logs, job_card, last_known, queue_switch, submitted_jobs
from clio_relay.surface.install_share import CHOICE_FIELD as CHOICE_FIELD
from clio_relay.surface.install_share import JARVIS_KIND as JARVIS_KIND
from clio_relay.surface.install_share import (
    choice_answers,
    choice_ask,
    offer_map,
    shared_jarvis_ask,
)
from clio_relay.surface.install_share import holders as holders
from clio_relay.surface.install_share import site_lock_id as site_lock_id
from clio_relay.surface.install_share import withdrawable as withdrawable
from clio_relay.surface.outputs import log_windows, window

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

INSTALL_KEY = "install"
SOFTWARE_KIND = "jarvis_install"
BUILD_KEY = "build"
"""In an install approval's binding: JARVIS's keys of the software it approves building."""
OFFERS_KEY = "offers"
ON_LOGIN_KEY = "on_login"
"""In the install state: JARVIS's report placed this round's checks and builds on the
login host (``login_limited``), so they are no scheduler job."""
MAX_ROUNDS = 8
"""How many install rounds (check jobs, questions, installs) one operation may go through
before relay stops asking."""

START_GRACE = timedelta(hours=6)
"""How long installing jarvis-cd or submitting the install job may hold ``submitting``."""

InstallKind = Literal["software", "jarvis"]
SETUP_KEY = "setup_only"
"""In ``record.result``: the install operation only sets up the site's JARVIS root."""


def install_kind(refusal: Refusal) -> InstallKind | None:
    """Return what ``refusal`` asks relay to install, or None when it is a plain refusal."""
    data = refusal.data
    if data.get("needs") == jarvis_submit.NEEDS_INSTALL and isinstance(
        data.get("install_report"), dict
    ):
        return "software"
    if data.get("missing") == "jarvis" and data.get("installable"):
        return "jarvis"
    return None


def state_of(record: OperationRecord) -> dict[str, Any]:
    """Return the operation's install state, empty when it has none."""
    found = (record.result or {}).get(INSTALL_KEY)
    return cast(dict[str, Any], found) if isinstance(found, dict) else {}


def install_handle(record: OperationRecord) -> JobHandle | None:
    """Return the handle of the install job the operation follows, if one is running."""
    state = state_of(record)
    if state.get("stage") != "installing" or not isinstance(state.get("handle"), dict):
        return None
    return JobHandle.model_validate(state["handle"])


def pending(record: OperationRecord) -> bool:
    """Return whether the operation's answered asks start an install, not the run."""
    return state_of(record).get("stage") == "asking"


def job_of(record: OperationRecord) -> JobSpec:
    """Return the job an operation submits: the run's spec, or the service's job.

    A partition the person moved the operation to applies here too.
    """
    if record.kind == "serve":
        return queue_switch.applied(record, ServiceSpec.model_validate(record.spec).job)
    return queue_switch.applied(record, JobSpec.model_validate(record.spec))


def _can_install(service: RelayService, site: SiteEntry, adapter: str, kind: InstallKind) -> bool:
    """Say whether the site's adapter defines the hook the install needs."""
    try:
        found = service.adapter_named(site, adapter)
    except Refusal:
        return False
    hooks = ("jarvis_home", "install_jarvis") if kind == "jarvis" else ("install",)
    return any(getattr(type(found), hook, None) is not getattr(BaseAdapter, hook) for hook in hooks)


def _what(job: JobSpec) -> str:
    return " then ".join(step.name for step in job.steps()) or "the package"


async def ask_install(
    service: RelayService, operation_id: str, site: SiteEntry, refusal: Refusal
) -> OperationRecord:
    """Turn an install refusal into asks, or fail the operation when no answer helps."""
    kind = install_kind(refusal)
    record = service.operation(operation_id)
    rounds = int(state_of(record).get("rounds") or 0)
    if (
        kind is None
        or rounds >= MAX_ROUNDS
        or not _can_install(service, site, record.adapter, kind)
    ):
        return service.finish(operation_id, OperationState.FAILED, refusal)
    provider = service.ask_provider
    binding: dict[str, Any] = {"site": site.id, "spec_digest": record.spec_digest}
    state: dict[str, Any] = {"kind": kind, "stage": "asking", "rounds": rounds + 1}
    asks: list[Ask] = []
    if kind == "software":
        report = cast(dict[str, Any], refusal.data["install_report"])
        blocking = jarvis_report.blocking_issues(report)
        if blocking:
            return service.finish(
                operation_id,
                OperationState.FAILED,
                jarvis_report.install_blocked(blocking, site=site.title),
            )
        missing_keys = jarvis_report.missing_keys(report)
        found = state_of(record).get("installed")
        installed = (
            [str(key) for key in cast(list[object], found)] if isinstance(found, list) else []
        )
        repeated = set(installed) & set(missing_keys)
        if repeated:
            # An install job succeeded, yet JARVIS's check reports the same software
            # missing: asking the same approval again would loop the person.
            return service.finish(
                operation_id,
                OperationState.FAILED,
                jarvis_report.still_missing(report, repeated, site=site.title),
            )
        state["missing_keys"] = missing_keys
        state[ON_LOGIN_KEY] = _build_on_login(report)
        if installed:
            state["installed"] = installed
        names = jarvis_submit.package_names(job_of(record).steps())
        state["summary"] = jarvis_report.install_summary(report, names)
        state[OFFERS_KEY] = _offers(state_of(record))
        to_ask = jarvis_report.choice_issues(report)
        missing = jarvis_report.software_missing(report)
        unchecked = jarvis_report.unchecked(report)
        if unchecked and not to_ask and not missing:
            if state_of(record).get("job_ended"):
                return service.finish(
                    operation_id,
                    OperationState.FAILED,
                    jarvis_report.check_unrecorded(unchecked, site=site.title),
                )
            state["recheck"] = True
            plan = await _plan_install(service, site, record, state, report, recheck=True)
            charge = await install_charge(service, site, plan, job_of(record))
            if plan is not None and not state[ON_LOGIN_KEY] and install_size.unsized(plan):
                return service.finish(
                    operation_id,
                    OperationState.FAILED,
                    unsized(site, record, plan, charge, check=True),
                )
            if plan is not None:
                state["plan"] = plan
            if charge is not None:
                state["charge"] = charge.model_dump(mode="json")
            if site.spend.needs_approval(charge.node_hours if charge is not None else None):
                return await ask_check(
                    service,
                    operation_id,
                    site,
                    state,
                    plan,
                    charge,
                    note=refusal.message,
                    walltime=cast(str | None, refusal.data.get("install_walltime")),
                )
            # No spend approval needed (login-host check or site never asks).
            _hold(service, operation_id, state, [], refusal.message)
            return await service.advance(operation_id)
        approved = _approved(service, record, missing_keys)
        if to_ask:
            # JARVIS asks its questions one at a time; the approval waits until it
            # has none, so it is asked once and carries JARVIS's spec and time.
            state["recheck"] = not (missing and approved)
        elif approved:
            # The person already approved building this; JARVIS's last answer
            # changed nothing they were asked about.
            _hold(service, operation_id, state, [], refusal.message)
            return await service.advance(operation_id)
        else:
            package = _what(job_of(record))
            runs = record.kind != "install"
            plan = await _plan_install(service, site, record, state, report)
            charge = await install_charge(service, site, plan, job_of(record))
            if plan is not None and install_size.unsized(plan):
                return service.finish(
                    operation_id,
                    OperationState.FAILED,
                    unsized(site, record, plan, charge, check=False),
                )
            if plan is not None:
                state["plan"] = plan
            if charge is not None:
                state["charge"] = charge.model_dump(mode="json")
            if plan is not None or charge is not None:
                extra_result = {**(record.result or {})}
                if plan is not None:
                    extra_result[jarvis_plan.KEY] = plan
                if charge is not None:
                    extra_result["charge"] = charge.model_dump(mode="json")
                record = record.model_copy(
                    update={
                        "state": OperationState.AWAITING_INPUT,
                        "result": extra_result,
                    }
                )
            card = job_card.snapshot(service, record) if plan is not None else None
            title, yes, no = install_wording.install_meanings(
                report, site=site.title, package=package, names=names, run=runs, charge=charge
            )
            install_binding: dict[str, Any] = {
                **binding,
                "kind": SOFTWARE_KIND,
                BUILD_KEY: sorted(missing_keys),
            }
            if charge is not None:
                install_binding["charge"] = charge.model_dump(mode="json")
            approval = await provider.approve(
                site=site,
                operation_id=operation_id,
                message=install_wording.install_message(
                    report,
                    site=site.title,
                    package=package,
                    names=names,
                    walltime=cast(str | None, refusal.data.get("install_walltime")),
                    run=runs,
                    settings=_settings_said(service, site, job_of(record)),
                    plan=plan,
                    charge=charge,
                ),
                binding=install_binding,
                title=title,
                yes=yes,
                no=no,
                plain=False,
            )
            if card is not None:
                approval.meta = {**(approval.meta or {}), job_card.JOB_META: card}
            service.asks.put(approval.ask_id, approval)
            asks.append(approval)
        with service.asks.locked(site_lock_id(site.id)):
            for issue in to_ask:
                ask = await choice_ask(service, site, operation_id, issue)
                state[OFFERS_KEY][ask.ask_id] = offer_map(issue)
                asks.append(ask)
    else:
        unset = Unset(
            want=str(refusal.data.get("want") or jarvis_submit.site_pin()),
            at=str(refusal.data.get("pin") or ""),
        )
        if unset.at:
            how = (
                f"Sets up jarvis-cd {jarvis_submit.JARVIS_PIN[:8]} with clio-jarvis "
                f"{jarvis_submit.CLIO_JARVIS_REF[:12]} in a directory of its own under the site "
                "directory, for this version's jobs. The JARVIS already there stays as it is "
                "for the jobs that use it; an install is removed only once nothing has used "
                "it for 14 days and no process or job names it"
            )
        else:
            how = (
                "Installs uv under the site directory, "
                f"installs jarvis-cd {jarvis_submit.JARVIS_PIN[:8]} with uv's own Python, "
                "sets up a JARVIS root beside it and clones clio-jarvis "
                f"{jarvis_submit.CLIO_JARVIS_REF[:12]} into it"
            )
        with service.asks.locked(site_lock_id(site.id)):
            ask = shared_jarvis_ask(service, site.id, operation_id) or await provider.approve(
                site=site,
                operation_id=operation_id,
                message=(
                    f"{root_sentence(site.title, unset)}. {how}. This needs the site to "
                    f"reach github.com. Set up JARVIS at {pin_words(unset.want)} on "
                    f"{site.title}?"
                ),
                binding={
                    "site": site.id,
                    "scope": "site",
                    "kind": JARVIS_KIND,
                    "jarvis": jarvis_submit.site_pin(),
                },
                title=f"Set up JARVIS on {site.title}",
                yes=f"{how}.",
                no=f"JARVIS on {site.title} stays as it is.",
                plain=False,
            )
            return _hold(service, operation_id, state, [ask], refusal.message)
    return _hold(service, operation_id, state, asks, refusal.message)


def _settings_said(service: RelayService, site: SiteEntry, job: JobSpec) -> list[tuple[str, str]]:
    """Return ``(JARVIS's question, the value)`` for each install setting the job gives."""
    if not job.install_settings:
        return []
    offers = install_failures.site_offers(service.operations.all(), site.id)
    said: list[tuple[str, str]] = []
    for item in job.install_settings:
        offer = offers.get(item.issue_id) or {}
        question = str(offer.get("question") or offer.get("setting") or item.issue_id)
        said.append((question, item.value))
    return said


def _approved(service: RelayService, record: OperationRecord, missing_keys: list[str]) -> bool:
    """Say whether the person already approved building everything ``missing_keys`` names.

    That is an accepted install approval among the operation's asks, for this
    job, whose binding names at least what JARVIS now finds missing.
    """
    wanted = set(missing_keys)
    for ask in service.operation_asks(record):
        build = ask.binding.get(BUILD_KEY)
        if (
            ask.kind == "approve"
            and ask.state == "accepted"
            and ask.binding.get("kind") == SOFTWARE_KIND
            and ask.binding_digest == canonical_digest(ask.binding)
            and approval_covers(ask.binding, record)
            and isinstance(build, list)
            and wanted <= {str(key) for key in cast(list[object], build)}
        ):
            return True
    return False


def _offers(state: dict[str, Any]) -> dict[str, Any]:
    """Return what each choice ask of the operation answers in JARVIS's terms, by ask id.

    It grows with every round: an ask's options mean the same for the whole
    operation, so :func:`~clio_relay.surface.install_share.choice_answers` reads
    every answer the person gave from it.
    """
    found = state.get(OFFERS_KEY)
    return dict(cast(dict[str, Any], found)) if isinstance(found, dict) else {}


def _hold(
    service: RelayService,
    operation_id: str,
    state: dict[str, Any],
    asks: list[Ask],
    message: str,
) -> OperationRecord:
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final:
            return record
        extra: dict[str, Any] = {INSTALL_KEY: state, "message": message}
        if isinstance(state.get("plan"), dict):
            extra[jarvis_plan.KEY] = state["plan"]
        # The approval is bound to this charge; the record must show the same one.
        if isinstance(state.get("charge"), dict):
            extra["charge"] = state["charge"]
        record.result = {**(record.result or {}), **extra}
        record.asks = [*record.asks, *(ask.ask_id for ask in asks if ask.ask_id not in record.asks)]
        record.move(OperationState.AWAITING_INPUT, message)
        service.operations.put(operation_id, record)
    return record


hold = _hold
"""Hold the operation on ``asks`` with ``state`` as its install state."""


def unsized(
    site: SiteEntry,
    record: OperationRecord,
    plan: dict[str, Any],
    charge: Charge | None,
    *,
    check: bool,
) -> Refusal:
    """Return the fact that JARVIS gave the operation's planned build or check job no size."""
    return install_size.unsized_refusal(
        plan,
        charge,
        site_id=site.id,
        site=site.title,
        package=_what(job_of(record)),
        check=check,
        run=record.kind != "install",
    )


async def ask_check(
    service: RelayService,
    operation_id: str,
    site: SiteEntry,
    state: dict[str, Any],
    plan: dict[str, Any] | None,
    charge: Charge | None,
    *,
    note: str,
    walltime: str | None = None,
) -> OperationRecord:
    """Ask the person to approve JARVIS's dependency check job, shown with its real shape."""
    record = service.operation(operation_id)
    package = _what(job_of(record))
    runs = record.kind != "install"
    if plan is not None or charge is not None:
        shown: dict[str, Any] = {**(record.result or {})}
        if plan is not None:
            shown[jarvis_plan.KEY] = plan
        if charge is not None:
            shown["charge"] = charge.model_dump(mode="json")
        record = record.model_copy(update={"state": OperationState.AWAITING_INPUT, "result": shown})
    card = job_card.snapshot(service, record) if plan is not None else None
    title, yes, no = install_wording.check_meanings(
        site=site.title, package=package, run=runs, charge=charge
    )
    binding: dict[str, Any] = {
        "site": site.id,
        "spec_digest": record.spec_digest,
        "kind": SOFTWARE_KIND,
        "recheck": True,
    }
    if charge is not None:
        binding["charge"] = charge.model_dump(mode="json")
    approval = await service.ask_provider.approve(
        site=site,
        operation_id=operation_id,
        message=install_wording.check_message(
            site=site.title, package=package, walltime=walltime, run=runs, plan=plan, charge=charge
        ),
        binding=binding,
        title=title,
        yes=yes,
        no=no,
        plain=False,
    )
    if card is not None:
        approval.meta = {**(approval.meta or {}), job_card.JOB_META: card}
    service.asks.put(approval.ask_id, approval)
    return _hold(service, operation_id, state, [approval], note)


def approved_hours(
    service: RelayService, record: OperationRecord, state: dict[str, Any], *, check: bool
) -> float | None:
    """Return the most node-hours the person approved for this round's check or build job.

    Only accepted approvals of the operation's job count: a check approval for a
    check job, and for a build one whose binding names everything JARVIS now
    finds missing. None when no such approval carries a charge.
    """
    missing = state.get("missing_keys")
    listed = cast(list[object], missing) if isinstance(missing, list) else []
    wanted = {str(key) for key in listed}
    most: float | None = None
    for ask in service.operation_asks(record):
        if (
            ask.kind != "approve"
            or ask.state != "accepted"
            or ask.binding.get("kind") != SOFTWARE_KIND
            or ask.binding_digest != canonical_digest(ask.binding)
            or not approval_covers(ask.binding, record)
        ):
            continue
        if check != bool(ask.binding.get("recheck")):
            continue
        build = ask.binding.get(BUILD_KEY)
        if not check and not (
            isinstance(build, list) and wanted <= {str(key) for key in cast(list[object], build)}
        ):
            continue
        charge = ask.binding.get("charge")
        hours = cast(dict[str, Any], charge).get("node_hours") if isinstance(charge, dict) else None
        if isinstance(hours, int | float) and not isinstance(hours, bool):
            most = float(hours) if most is None else max(most, float(hours))
    return most


def start_answers(
    service: RelayService, record: OperationRecord, state: dict[str, Any], *, recheck: bool
) -> dict[str, Any]:
    """Return the answers the operation's next install or check job is planned and sent with."""
    answers: dict[str, Any] = {
        **install_failures.setting_answers(job_of(record)),
        **choice_answers(service, record, _offers(state)),
    }
    if record.kind == "install":
        answers[jarvis_submit.KEEP_TIME] = True
    if recheck:
        answers[jarvis_submit.RECHECK] = True
    return answers


def binds(answers: dict[str, Any]) -> bool:
    """Say whether a job sent with ``answers`` is submitted exactly as its approved plan.

    Answers to JARVIS's own questions can change what JARVIS plans at submit,
    so only answers relay alone sets keep the plan the person saw.
    """
    return all(key in jarvis_submit.RELAY_ANSWERS for key in answers)


async def plan_job(
    service: RelayService, site: SiteEntry, record: OperationRecord, answers: dict[str, Any]
) -> dict[str, Any] | None:
    """Plan the install or check job JARVIS would submit with ``answers``, submitting nothing."""
    try:
        adapter = service.adapter_named(site, record.adapter)
        job = await service.guard.prepare(
            site, job_of(record), adapter=adapter, service=record.kind == "serve"
        )
        return await adapter.plan_install(job, operation_id=record.operation_id, answers=answers)
    except Refusal:
        logger.debug("planning the install of %s refused", record.operation_id, exc_info=True)
        return None


def _build_on_login(report: dict[str, Any]) -> bool:
    """Return whether JARVIS routes a build to the login host (same rule as ``route()``)."""
    placement = report.get("placement")
    if not isinstance(placement, dict):
        return False
    placement_map = cast(dict[str, Any], placement)
    build = placement_map.get("build")
    if not isinstance(build, dict) or cast(dict[str, Any], build).get("choice") != "login_limited":
        return False
    evidence = placement_map.get("evidence")
    limits = cast(dict[str, Any], evidence).get("limits") if isinstance(evidence, dict) else None
    return not (isinstance(limits, dict) and cast(dict[str, Any], limits).get("defer"))


async def install_charge(
    service: RelayService,
    site: SiteEntry,
    plan: dict[str, Any] | None,
    fallback_spec: JobSpec,
) -> Charge | None:
    """Price a planned install or check job through :mod:`~clio_relay.site.pricing`."""
    if not isinstance(plan, dict):
        return None
    info: SiteInfo | None = None
    site_info_fn: object = getattr(service.guard, "site_info", None)
    if callable(site_info_fn):
        try:
            read = cast(Callable[[SiteEntry], Awaitable[SiteInfo | None]], site_info_fn)
            info = await read(site)
        except Exception:  # noqa: BLE001 - pricing works without SiteInfo
            logger.debug("reading site_info for %s install pricing failed", site.id, exc_info=True)
    if info is None:
        described_fn: object = getattr(service.guard, "described", None)
        if callable(described_fn):
            raw_info = cast(Callable[[SiteEntry], object], described_fn)(site)
            if isinstance(raw_info, SiteInfo):
                info = raw_info
    return pricing.charge_plan(site.id, plan, info=info, fallback_spec=fallback_spec)


def _handle_plan(handle: JobHandle) -> dict[str, Any] | None:
    """Return the JARVIS plan attached to ``handle``, unwrapping a worker handle if needed."""
    found = handle.data.get(jarvis_plan.KEY)
    if not isinstance(found, dict):
        remote = handle.data.get("remote")
        if isinstance(remote, dict):
            remote_data = cast(dict[str, Any], remote).get("data")
            if isinstance(remote_data, dict):
                found = cast(dict[str, Any], remote_data).get(jarvis_plan.KEY)
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


async def _plan_install(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    state: dict[str, Any],
    report: dict[str, Any],
    *,
    recheck: bool = False,
) -> dict[str, Any] | None:
    """Plan the install or check job before asking approval, so the card shows its real shape."""
    if not recheck and _build_on_login(report):
        return None
    answers = start_answers(service, record, state, recheck=recheck)
    return await plan_job(service, site, record, answers)


def _update(service: RelayService, operation_id: str, **changes: Any) -> OperationRecord:
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if not record.state.final:
            state = {**state_of(record), **changes}
            record.result = {**(record.result or {}), INSTALL_KEY: state}
            service.operations.put(operation_id, record)
        return record


async def start_install(
    service: RelayService, operation_id: str, site: SiteEntry, adapter: BaseAdapter[Any]
) -> OperationRecord:
    """Start what the answered asks approved. The caller holds the ``submitting`` fence."""
    record = service.operation(operation_id)
    state = state_of(record)
    try:
        if state.get("kind") == "jarvis":
            jarvis = await adapter.install_jarvis()
            _update(service, operation_id, stage="done", jarvis=jarvis)
            await service.packages.refresh(site.id, adapter)
            if (record.result or {}).get(SETUP_KEY):
                return _set_up(service, operation_id, site, jarvis)
            moved = _moved(service, site, job_of(record))
            if moved:
                return _pins_moved(service, operation_id, site, moved)
            return await _resubmit(
                service, operation_id, f"the site's JARVIS is set up at {jarvis}"
            )
        job = await service.guard.prepare(
            site, job_of(record), adapter=adapter, service=record.kind == "serve"
        )
        answers = start_answers(service, record, state, recheck=bool(state.get("recheck")))
        approved_plan = state.get("plan")
        if isinstance(approved_plan, dict) and binds(answers):
            job = jarvis_plan.bound(job, cast(dict[str, Any], approved_plan))
        handle = await adapter.install(job, operation_id=operation_id, answers=answers)
        if ran_here(handle):
            # The site runs JARVIS's check on the submitting host (install_placement).
            _update(service, operation_id, stage="done", job_ended=True)
            return await _resubmit(service, operation_id, "JARVIS checked the software here")
    except Refusal as refusal:
        if install_kind(refusal) is not None:
            return await ask_install(service, operation_id, site, refusal)
        return service.finish(operation_id, OperationState.FAILED, refusal)
    except Exception as exc:
        logger.exception("starting the install of %s failed", operation_id)
        return service.finish(
            operation_id,
            OperationState.FAILED,
            Refusal(RefusalReason.INSTALL_FAILED, f"starting the install failed: {exc}"),
        )
    submitted_plan = _handle_plan(handle) or (
        cast(dict[str, Any], approved_plan) if isinstance(approved_plan, dict) else None
    )
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        state = {
            **state_of(record),
            "stage": "installing",
            "handle": handle.model_dump(mode="json"),
            "log_offset": 0,
        }
        if submitted_plan is not None:
            state["plan"] = submitted_plan
        message = (
            "JARVIS checks the package's software in a job on the site"
            if state.get("recheck")
            else "installing the package's software as a job on the site"
        )
        if built_here(handle) is not None:
            message = (
                "JARVIS builds the package's software on the site's login host under its "
                "own limits, in the background with no time limit; cancel stops it"
            )
        extra: dict[str, Any] = {INSTALL_KEY: state, "message": message}
        if submitted_plan is not None:
            extra[jarvis_plan.KEY] = submitted_plan
        if isinstance(state.get("charge"), dict):
            extra["charge"] = state["charge"]
        record.result = {**(record.result or {}), **extra}
        checking = bool(state.get("recheck"))
        submitted_jobs.submitted(record, handle, "check" if checking else "install")
        submitted_jobs.label(record, handle, job_card.job_label(service, record, check=checking))
        cancelled = record.state.final
        record.move(OperationState.QUEUED, message)
        service.operations.put(operation_id, record)
    if cancelled:
        await adapter.cancel(handle)
    return record


def _set_up(
    service: RelayService, operation_id: str, site: SiteEntry, jarvis: str
) -> OperationRecord:
    """End an install that only set up the site's root: the job is installed or run again."""
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        record.result = {
            **(record.result or {}),
            "message": f"JARVIS is set up on {site.title} ({jarvis}); install or run the job again",
        }
        service.operations.put(operation_id, record)
    return service.finish(operation_id, OperationState.COMPLETED, None)


def _moved(service: RelayService, site: SiteEntry, job: JobSpec) -> list[str]:
    """Name each step the updated root holds at another digest than it pinned, old to new.

    A pinned step the catalog does not list passes, as in :meth:`Packages.resolve`:
    the site script checks its digest.
    """
    moved: list[str] = []
    for step in job.steps():
        now = service.packages.entry(site.id, step.model_copy(update={"sha256": None}))
        if step.sha256 is None or now is None or now.digest == step.sha256:
            continue
        moved.append(f"{step.name} (digest {step.sha256[:12]}, now digest {now.digest[:12]})")
    return moved


def _pins_moved(
    service: RelayService, operation_id: str, site: SiteEntry, moved: list[str]
) -> OperationRecord:
    """End an operation whose packages the root update changed: it is asked for again.

    Its reviews, plan and approvals are bound to the packages it pinned, so it
    does not go on with packages nobody approved.
    """
    message = (
        f"JARVIS was set up on {site.title} in a directory of its own, and the packages it "
        "holds differ "
        f"from what this job pinned: {'; '.join(moved)}. Install or run the job again, so "
        "it is checked and asked for with the packages the site holds now"
    )
    if service.operation(operation_id).kind == "install":
        with service.operations.locked(operation_id):
            record = service.operation(operation_id)
            record.result = {**(record.result or {}), "message": message}
            service.operations.put(operation_id, record)
        return service.finish(operation_id, OperationState.COMPLETED, None)
    refusal = Refusal(RefusalReason.INVALID_SPEC, message, site=site.id, next_step="run_again")
    return service.finish(operation_id, OperationState.FAILED, refusal)


async def _resubmit(service: RelayService, operation_id: str, note: str) -> OperationRecord:
    """Go on once the install is done: the job's card when it waited on it, else the submit."""
    from clio_relay.surface import confirm as confirm_card
    from clio_relay.surface import queue_switch

    current = service.operation(operation_id)
    job_charge: Charge | None = None
    if not current.state.final and current.kind != "install":
        site = service.site(current.site)
        job_charge = await service.price_job(site, queue_switch.applied(current, job_of(current)))

    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final:
            return record
        if record.kind != "install":
            updated = dict(record.result or {})
            if job_charge is not None:
                updated["charge"] = job_charge.model_dump(mode="json")
            plan_val = updated.get(jarvis_plan.KEY)
            if isinstance(plan_val, dict) and cast(dict[str, Any], plan_val).get("action") in (
                "install",
                "install_check",
            ):
                updated.pop(jarvis_plan.KEY, None)
            record.result = updated
        record.move(OperationState.AWAITING_INPUT, note)
        service.operations.put(operation_id, record)
    return await confirm_card.proceed(service, operation_id)


async def refresh_install(
    service: RelayService, operation_id: str, adapter: BaseAdapter[Any], handle: JobHandle
) -> OperationRecord:
    """Follow the install job; once it completes, submit the run itself."""
    try:
        status = await adapter.status(handle)
    except Exception as exc:
        logger.warning("observing the install of %s", operation_id, exc_info=True)
        return service.observation_failed(operation_id, exc, "install", adapter=adapter)
    state = state_of(service.operation(operation_id))
    tail, offset = await install_logs.log_tail(adapter, handle, int(state.get("log_offset") or 0))
    if status.state.final:
        # One caller moves a job's end on: concurrent observers, here or in
        # another process, would each resubmit and ask the person twice.
        lease = service.operations.claim_submit(operation_id)
        if lease is None:
            return service.operation(operation_id)
        with lease:
            if install_handle(service.operation(operation_id)) != handle:
                return service.operation(operation_id)
            return await _job_done(
                service, operation_id, status, (adapter, handle), (tail, offset, state)
            )
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final:
            return record
        result = dict(record.result or {})
        changes: dict[str, Any] = {"log_offset": offset}
        if tail is not None:
            changes["log_tail"] = tail
        result[INSTALL_KEY] = {**state_of(record), **changes}
        message = status.progress.message if status.progress else status.message
        if status.queue:
            message = jarvis_submit.queue_message(status.queue)
            result["queue"] = status.queue
        else:
            result.pop("queue", None)
        result["message"] = f"installing: {message}" if message else "installing"
        if status.progress is not None:
            result["progress"] = status.progress.model_dump(mode="json")
        status.put_states(result)
        result["observed_at"] = status.observed_at.isoformat()
        for key in last_known.KEYS:
            result.pop(key, None)
        last_known.keep_site_link(result, adapter)
        record.result = result
        submitted_jobs.seen(record, handle, status)
        if status.state == JobState.RUNNING:
            running = "the install job is running"
            if built_here(handle) is not None:
                running = "JARVIS is building on the login host"
            record.move(OperationState.RUNNING, running)
        service.operations.put(operation_id, record)
    if status.queue:
        return await queue_switch.consider(service, operation_id, adapter, handle, "install")
    return record


async def install_windows(
    adapter: BaseAdapter[Any], handle: JobHandle, status: JobStatus
) -> dict[str, dict[str, Any]]:
    """Return the end of an ended install job's log, stdout and stderr, each with its path.

    The keys say they are the install's, so the run's own logs sit beside them.
    """
    windows = {
        f"install {name}": found for name, found in (await log_windows(adapter, status)).items()
    }
    path = install_logs.log_path(handle)
    found = await window(adapter, path) if path else None
    if found is not None:
        windows = {"install log": found, **windows}
    return windows


def _keep_logs(service: RelayService, operation_id: str, logs: dict[str, dict[str, Any]]) -> None:
    if not logs:
        return
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if record.state.final:
            return
        result = dict(record.result or {})
        result["logs"] = {**(result.get("logs") or {}), **logs}
        record.result = result
        service.operations.put(operation_id, record)


async def _job_done(
    service: RelayService,
    operation_id: str,
    status: JobStatus,
    job: tuple[BaseAdapter[Any], JobHandle],
    seen: tuple[str | None, int, dict[str, Any]],
) -> OperationRecord:
    """Move an ended install job on. The caller holds the submit lease."""
    tail, offset, state = seen
    submitted_jobs.keep_end(service, operation_id, job[1], status)
    _keep_logs(service, operation_id, await install_windows(*job, status))
    if status.state != JobState.COMPLETED:
        return await _ended(service, operation_id, status, job, tail or state.get("log_tail"))
    checked = bool(state.get("recheck"))
    installed: dict[str, Any] = {} if checked else {"installed": state.get("missing_keys") or []}
    _update(
        service,
        operation_id,
        stage="done",
        job_ended=True,
        log_offset=offset,
        log_tail=tail,
        **installed,
    )
    then = (
        "JARVIS checks it"
        if service.operation(operation_id).kind == "install"
        else "submitting the run"
    )
    done = "the check job finished" if checked else "the install finished"
    return await _resubmit(service, operation_id, f"{done}; {then}")


async def _ended(
    service: RelayService,
    operation_id: str,
    status: JobStatus,
    job: tuple[BaseAdapter[Any], JobHandle],
    tail: object,
) -> OperationRecord:
    adapter, handle = job
    if status.state == JobState.CANCELLED:
        return service.finish(operation_id, OperationState.CANCELLED, None)
    login = built_here(handle)
    if login is not None and status.exit_code == jarvis_submit.EXIT_BUILD_REFUSED:
        # JARVIS would not build on the login host after all (it was too busy for
        # its limits): final, and the person chooses again on a later install.
        text = await install_logs.login_report(adapter, login)
        site = service.site(service.operation(operation_id).site).title
        refusal = build_refused(text or str(tail or ""), site=site)
        return service.finish(operation_id, OperationState.FAILED, refusal)
    record = service.operation(operation_id)
    site = service.site(record.site).title
    issues = await install_logs.job_issues(adapter, handle)
    where: dict[str, Any] = {
        "install_log": install_logs.log_path(handle),
        "install_job": handle.native_id,
    }
    output = tail if isinstance(tail, str) else ""
    if status.exit_code == install_failures.EXIT_INSTALL_FAILED:
        # Something JARVIS ran failed: its records and words go to the agent whole.
        message, data = install_failures.outcome(issues, output=output)
        return _job_failed(service, operation_id, status, message, **data, **where)
    if status.exit_code == jarvis_submit.EXIT_DECISION:
        blocking = jarvis_report.blocking_issues({"issues": issues})
        if blocking:
            return service.finish(
                operation_id,
                OperationState.FAILED,
                jarvis_report.install_blocked(blocking, site=site),
            )
        # The job found a question (which MPI, a compiler the build host lacks) and
        # recorded it: the light check on the login host reads that record and asks it.
        _update(service, operation_id, stage="done", job_ended=True)
        return await _resubmit(
            service, operation_id, "the install job needs a decision; JARVIS checks again"
        )
    # Any other end: what the job printed, as it printed it.
    message = (
        quoted(output)
        or status.message
        or (
            f"the install job {words}"
            if (words := state_words(status.jarvis_state or status.native_state))
            else f"the install job ended {status.native_state or status.state.value}"
        )
    )
    return _job_failed(service, operation_id, status, message, issues=issues, **where)


def _job_failed(
    service: RelayService, operation_id: str, status: JobStatus, message: str, **data: Any
) -> OperationRecord:
    """End an operation whose install job failed as a failed run job ends.

    It is FAILED with the job's exit code, and its result has JARVIS's words as
    the ``message``, with JARVIS's records and the install log (``data``).
    """
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        if not record.state.final:
            record.exit_code = status.exit_code
            record.result = {**(record.result or {}), "message": message, **data}
            service.operations.put(operation_id, record)
    return service.finish(operation_id, OperationState.FAILED, None)
