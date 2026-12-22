"""One ask per call: the typed card a tool that confirms itself raises.

A host that declares relay's ``run``, ``serve`` and ``exec`` as confirming their
own side effects (:data:`~clio_relay.surface.job_card.CONFIRM_META` in the tool's
``_meta``) skips its own permission ask for such a call and flags the request.
Relay then puts exactly one typed ask to the person before anything happens,
whatever the site's spend rule or guard says:

- a submit's card folds the charge and the choice about the site's running
  services into one approve ask, with the job's planned snapshot in ``_meta``
  (:func:`operation_asks`). A package run's card shows JARVIS's own plan of the
  job, and the yes binds the submit to it (:mod:`~clio_relay.surface.plan_card`).
  A package not yet reviewed is reviewed first, on its own ask, as JARVIS may
  load it only then: JARVIS checks the spec after that yes, and a spec it refuses
  goes back to the agent before the card (:func:`after_reviews`). A sign-in stays
  its own URL ask, and JARVIS's install questions come later, from JARVIS;
- an ``exec`` asks for that exact argv, once (:func:`exec_confirm`);
- a cancel or stop asks for that operation, once (:func:`cancel_confirm`),
  except a pilot's cancel: the job's card (a run's or a served job's) says it
  ends when its rate settles, so that yes covers the end
  (:func:`covered_by_run`). On a guarded site a
  cancel that ends a running job asks the same way even when the host did not
  flag it (:func:`guarded_end`), with the time, nodes and node-hours it ends.

Each is a choice (``approve`` is a ``oneOf``), never a plain confirm, so a host
that answers plain confirms itself still shows it. A client that cannot show a
form gets a typed ``needs_approval`` refusal and nothing runs. An unflagged call
asks only what the site's rules ask, its reviews and sign-in on their own asks;
when the spend rule asks, its approval is the same one the card is (:func:`_approval`):
JARVIS's sealed plan, its sizing, its batch script's directives and sha256, bound
to the submit.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, cast

from fastmcp import Context
from fastmcp.tools import InputRequiredToolResult, ToolResult

from clio_relay import jarvis_plan
from clio_relay.adapters.base import BaseAdapter
from clio_relay.adapters.hooks import (
    Ask,
    Charge,
    GuardDecision,
    ask_detail,
    split_question,
)
from clio_relay.guard.reviews import REVIEW_KIND
from clio_relay.jobs.handles import utc_now
from clio_relay.jobs.records import OperationKind, OperationRecord, OperationState
from clio_relay.jobs.refusals import Refusal, RefusalReason, declined
from clio_relay.jobs.spec import JobSpec, canonical_digest
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import held_services, installing, job_card, plan_card, same_run
from clio_relay.surface.elicit import (
    answer_response,
    elicit_inline,
    elicitation_modes,
    input_required,
    modern,
    reads_ask_meta,
    refusal_result,
)
from clio_relay.surface.files_approval import NeedsPerson
from clio_relay.surface.guarding import (
    review_asks,
)

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

CARD_KIND = "job_card"
EXEC_CONFIRM_KIND = "exec_confirm"
CANCEL_KIND = "cancel_confirm"
REVIEW_FIRST = "review_first"
"""The ``record.result`` key of a package job whose own asks wait on its reviews or sign-in.

It holds the job's action and whether the host left the confirm to relay, for
:func:`after_reviews`.
"""


async def operation_asks(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    job: JobSpec,
    *,
    adapter: BaseAdapter[Any],
    decision: GuardDecision,
    charge: Charge,
    action: str,
    confirm: bool,
) -> list[Ask]:
    """Return the asks a new operation waits on; ``confirm`` folds them into one card."""
    kind: OperationKind = record.kind
    spends = kind != "install"  # JARVIS sizes the install job, and its own ask names it
    asks: list[Ask] = []
    if (need := await adapter.sign_in_needed()) is not None:
        asks.append(
            await service.ask_provider.url(site=site, operation_id=record.operation_id, need=need)
        )
    if plan_card.reviewed_first(record, decision) or (asks and plan_card.package_job(record)):
        # JARVIS may load the package only once it is reviewed, and plans it only
        # once relay reaches the site, so it checks the spec, and the job's own ask
        # is put with the sealed plan, after the review and sign-in (after_reviews).
        record.result = {**(record.result or {}), REVIEW_FIRST: [action, confirm]}
        asks.extend(await review_asks(service, site, record, decision))
        return asks
    why = plan_card.SIGN_IN_FIRST if asks else plan_card.NOT_PLANNED
    held = await held_services.question(service, site, record)
    offers = held is not None and bool(held.own)
    approving = confirm or (spends and site.spend.needs_approval(charge.node_hours))
    if not asks and (approving or offers):
        # Any ask before the submit seals the plan JARVIS makes of the job, and a
        # spec JARVIS refuses comes back to the agent first, with no ask. JARVIS
        # checks the software first: an install, a choice or a check job comes
        # before the card, so the plan the yes seals does not move after it.
        try:
            _, why = await plan_card.plan_first(
                service, site, record, adapter=adapter, decision=decision
            )
        except Refusal as refusal:
            if installing.install_kind(refusal) is None:
                raise
            record.result = {
                **(record.result or {}),
                REVIEW_FIRST: [action, confirm],
                plan_card.SOFTWARE_FIRST: refusal.to_dict(),
            }
            return asks
    if approving:
        # One approval, whatever raises it: the host's confirm or the spend rule.
        if not confirm:
            asks.extend(await review_asks(service, site, record, decision))
        approval = await _approval(
            service, site, record, job, decision, charge, action, why, (spends, confirm), held
        )
        return [*asks, approval]
    asks.extend(await review_asks(service, site, record, decision))
    own = [a for a in asks if a.kind == "approve"]
    if held is not None and held.own:
        # The job's last yes-or-no ask carries the choice; one ask, not two.
        if own:
            held_services.fold(service, own[-1], record, held)
        else:
            asks.append(await held_services.ask(service, site, record, held))
    if own and (other := await same_run.twin(service, record)) is not None:
        same_run.fold(service, own[-1], record, other)
    return asks


async def proceed(service: RelayService, operation_id: str) -> OperationRecord:
    """Submit an operation whose asks are all answered, or put the asks its reviews held back.

    Several callers may advance one operation at once: every holder of a shared
    review, the answer's own call, a poll, another relay process. Only the one
    holding the operation's submit lease moves it, on the stored record read
    again under that lease, so the held-back asks are put once and the job is
    planned once. The others leave the operation to it. A caller that read the
    record before the job's own asks were put finds them waiting and stops.
    """
    lease = service.operations.claim_submit(operation_id)
    if lease is None:  # another call is moving it on
        return service.operation(operation_id)
    with lease:
        record = service.operation(operation_id)
        if record.state != OperationState.AWAITING_INPUT or _waiting(service, record):
            return record
        held_back: object = (record.result or {}).get(REVIEW_FIRST)
        if not isinstance(held_back, list):
            return await service.submit(operation_id)
        action, confirm = cast(list[object], held_back)
        return await after_reviews(service, record, str(action), bool(confirm))


def _waiting(service: RelayService, record: OperationRecord) -> bool:
    """Say whether one of the operation's own asks is still open, as ``advance`` reads them."""
    from clio_relay.surface import queue_switch

    relayed = queue_switch.ask_ids(record)
    return any(
        ask.state == "pending" and ask.ask_id not in relayed
        for ask in service.operation_asks(record)
    )


async def after_reviews(
    service: RelayService,
    record: OperationRecord,
    action: str,
    confirm: bool,
    *,
    again: bool = False,
) -> OperationRecord:
    """Have JARVIS check a package job once its reviews and sign-in are answered, then ask.

    The guard records the reviews as it looks again, so JARVIS may load the
    package, and relay now reaches the site, so JARVIS can plan it. A spec
    JARVIS refuses (its check, or the package's own
    ``check_config``) ends the operation in the package's words, and nobody is
    asked to approve the job. Otherwise the job's own asks are put, as a new
    operation's would be, or the job is submitted when there are none.
    """
    operation_id = record.operation_id
    record.result = {k: v for k, v in (record.result or {}).items() if k != REVIEW_FIRST}
    site = service.site(record.site)
    try:
        from clio_relay.surface import queue_switch

        adapter = service.adapter_named(site, record.adapter)
        job = queue_switch.applied(record, installing.job_of(record))
        decision = await service.guard.check_run(site, job)
        decision.raise_if_refused()
        if record.kind != "install":
            charge = await service.price_job(site, job)
            record.result = {**(record.result or {}), "charge": charge.model_dump(mode="json")}
        else:
            charge = Charge.model_validate((record.result or {}).get("charge") or {})
        asks = await operation_asks(
            service,
            site,
            record,
            job,
            adapter=adapter,
            decision=decision,
            charge=charge,
            action=action,
            confirm=confirm,
        )
    except Refusal as refusal:
        return service.finish(operation_id, OperationState.FAILED, refusal)
    with service.operations.locked(operation_id):
        current = service.operation(operation_id)
        if current.state != OperationState.AWAITING_INPUT:
            return current
        current.result = record.result
        current.asks = [*current.asks, *(a.ask_id for a in asks if a.ask_id not in current.asks)]
        service.operations.put(operation_id, current)
    if any(ask.state == "pending" for ask in asks):
        return current
    if (software := await software_first(service, operation_id)) is not None:
        return software
    if isinstance((current.result or {}).get(REVIEW_FIRST), list):
        # The review was answered yes on an ask another operation holds, and the
        # guard records that yes the next time it looks: look once more.
        if again:
            return service.finish(
                operation_id,
                OperationState.FAILED,
                Refusal(
                    RefusalReason.POLICY_REFUSED,
                    "the package review was answered yes, but the guard did not record "
                    "it; run the job again",
                    operation_id=operation_id,
                ),
            )
        return await after_reviews(service, current, action, confirm, again=True)
    return await service.submit(operation_id)


async def software_first(service: RelayService, operation_id: str) -> OperationRecord | None:
    """Put JARVIS's install asks a job's card waits on, or None when it waits on none.

    JARVIS's check found the job's software missing, a choice open or no
    record yet (:data:`~clio_relay.surface.plan_card.SOFTWARE_FIRST`). The
    install path (:mod:`~clio_relay.surface.installing`) asks and installs, and
    then comes back here through :func:`proceed`, which plans and asks the card
    with the software settled.
    """
    record = service.operation(operation_id)
    refusal = plan_card.software_refusal(record)
    if refusal is None:
        return None
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        record.result = {
            k: v for k, v in (record.result or {}).items() if k != plan_card.SOFTWARE_FIRST
        }
        service.operations.put(operation_id, record)
    return await installing.ask_install(service, operation_id, service.site(record.site), refusal)


async def _approval(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    job: JobSpec,
    decision: GuardDecision,
    charge: Charge,
    action: str,
    why: str,
    raised: tuple[bool, bool],
    held: held_services.Held | None,
) -> Ask:
    """The job's one approval: the sealed plan, its sizing, its script, its charge.

    ``raised`` is whether the job spends and whether the host left its confirm to
    relay. The host's confirm folds the package reviews into it; the choice about
    the caller's own running services (``held``) and a twin run are folded in either
    way, and another caller's running services are only named.
    The binding names the plan and its batch script, so the yes submits that job.
    """
    spends, confirm = raised
    plan = plan_card.plan_of(record)
    message, sizing = plan_card.job_message(
        service,
        site,
        record,
        job,
        charge,
        action,
        why,
        spend_rule=spends and site.spend.needs_approval(charge.node_hours),
    )
    binding: dict[str, Any] = {
        "kind": CARD_KIND,
        "site": site.id,
        "spec_digest": record.spec_digest,
    }
    if spends:
        binding["charge"] = charge.model_dump(mode="json")
    if plan is not None and plan.get("plan_sha256"):
        binding["plan_sha256"] = plan["plan_sha256"]
        if script := jarvis_plan.script_sha(plan):
            binding["script_sha256"] = script
    reviews: list[dict[str, Any]] = decision.data.get("asks", []) if confirm else []
    if reviews:
        packages: list[dict[str, Any]] = []
        for review in reviews:
            found = review["binding"]
            listed = found.get("packages")
            if isinstance(listed, list):
                packages.extend(listed)  # pyright: ignore[reportUnknownArgumentType]
            else:
                packages.append({k: v for k, v in found.items() if k != "kind"})
            message += "\n\n" + review["message"]
        binding.update(kind=REVIEW_KIND, packages=packages)
    if held is not None:
        message += "\n\n" + held.message
    title, yes, no = _meanings(action, site, charge)
    ask = await service.ask_provider.approve(
        site=site,
        operation_id=record.operation_id,
        message=message,
        binding=binding,
        title=title,
        yes=yes,
        no=no,
        plain=False,
    )
    if held is not None and held.own:
        held_services.fold(service, ask, record, held)
    if (other := await same_run.twin(service, record)) is not None:
        same_run.fold(service, ask, record, other)
    plan_card.keep_sizing(ask, record, sizing)
    ask.meta = {**(ask.meta or {}), job_card.JOB_META: job_card.snapshot(service, record)}
    service.asks.put(ask.ask_id, ask)
    return ask


def _meanings(action: str, site: SiteEntry, charge: Charge) -> tuple[str, str, str]:
    """A submit approval's title, and what approving and declining it do.

    The question already names the cost (:func:`~clio_relay.surface.guarding.approval_message`),
    so the yes says only where the job goes.
    """
    queue = f"the {charge.queue} queue" if charge.queue else "the scheduler's default queue"
    yes = f"Goes to {queue}."
    return f"{action} on {site.title}", yes, "Nothing is submitted and nothing is spent."


async def one_shot(
    service: RelayService,
    site: SiteEntry,
    *,
    binding: dict[str, Any],
    message: str,
    title: str,
    yes: str,
    plain: bool,
    not_done: str,
    operation_id: str | None = None,
    meta: dict[str, Any] | None = None,
) -> Ask:
    """Return the accepted ask for ``binding``, asking the person first when there is none.

    Raises :class:`NeedsPerson` while the ask is pending, and raises the typed
    ``declined`` outcome, saying ``not_done``, when the person said no.
    :func:`used` spends the yes. ``title`` and ``yes`` name the decision and
    what approving changes; ``not_done`` is also what declining leaves.
    """
    digest = canonical_digest(binding)
    found = [a for a in service.asks.all() if a.binding_digest == digest and a.completed_at is None]
    if found:
        ask = found[0]
    else:
        ask = await service.ask_provider.approve(
            site=site,
            operation_id=None,
            message=message,
            binding=binding,
            title=title,
            yes=yes,
            no=not_done,
            plain=plain,
        )
        if meta:
            ask.meta = {**(ask.meta or {}), **meta}
            service.asks.put(ask.ask_id, ask)
    if ask.state == "pending":
        raise NeedsPerson(ask)
    if ask.state != "accepted":
        used(service, ask)
        question = split_question(ask.message)[0]
        raise declined(
            question,
            not_done,
            ask_id=ask.ask_id,
            operation_id=operation_id,
            answer=ask.answer,
            site=site.id,
        )
    return ask


def used(service: RelayService, ask: Ask) -> None:
    """Mark an approval as spent, so the next call asks again."""
    with service.asks.locked(ask.ask_id):
        current = service.asks.get(ask.ask_id) or ask
        current.completed_at = utc_now()
        service.asks.put(ask.ask_id, current)


def stale(ask: Ask, record: OperationRecord) -> Refusal | None:
    """The refusal for an answered approval that no longer covers the job."""
    from clio_relay.surface import installing

    if ask.kind != "approve":
        return None
    if ask.binding_digest == canonical_digest(ask.binding) and installing.approval_covers(
        ask.binding, record
    ):
        return None
    return Refusal(
        RefusalReason.APPROVAL_MISMATCH, "the approval was for a different job; ask again"
    )


async def exec_confirm(service: RelayService, site: SiteEntry, command: list[str]) -> Ask:
    """The one typed ask for an ``exec`` whose host left the confirm to relay."""
    from clio_relay.surface.exec_plan import argv_digest, shown_command

    binding = {"kind": EXEC_CONFIRM_KIND, "site": site.id, "argv_sha256": argv_digest(command)}
    shown = shown_command(command)
    message = f"Run a command on {site.title}'s login node?\n\n- Command: {shown}"
    return await one_shot(
        service,
        site,
        binding=binding,
        message=message,
        title=f"Run a command on {site.title}",
        yes=f"Runs once on {site.title}'s login node: {shown}",
        plain=False,
        not_done="The command did not run.",
    )


def covered_by_run(record: OperationRecord) -> bool:
    """Whether the person's yes to the job already covers its cancel: a pilot's end,
    for a run and a served job alike (:func:`job_card.pilot`)."""
    return job_card.pilot(record)


def guarded_end(service: RelayService, record: OperationRecord) -> bool:
    """Whether a cancel ends a running scheduler job on a guarded site.

    That end cannot be undone (the node-hours and unwritten results are gone),
    so it asks the person whenever the site's spend rule asked for the submit.
    """
    if record.state != OperationState.RUNNING or covered_by_run(record):
        return False
    if record.handle is None or not record.handle.native_ids():
        return False
    site = service.site(record.site)
    return site.policy == "guarded" and site.spend.needs_approval(job_card.charged(record))


def _took(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f"{minutes // 60} h {minutes % 60} min" if minutes >= 60 else f"{max(1, minutes)} min"


def _spent(record: OperationRecord) -> str:
    """What a running job has held so far: its time, nodes/cores and billed hours."""
    elapsed, nodes = job_card.held_for(record)
    if elapsed is None:
        return ""
    raw_charge = (record.result or {}).get("charge")
    charge = Charge.model_validate(raw_charge) if isinstance(raw_charge, dict) else None
    if (
        charge is not None
        and charge.billing == "per_core"
        and charge.cores_claimed
        and charge.cores_per_node
    ):
        on = f" on {charge.cores_claimed} core{'' if charge.cores_claimed == 1 else 's'}"
        hours = (charge.cores_claimed / charge.cores_per_node) * elapsed / 3600
        used = (
            f", {hours:.1f} node-hours so far" if hours >= 1 else f", {hours:.2f} node-hours so far"
        )
    else:
        on = f" on {nodes} node{'' if nodes == 1 else 's'}" if nodes else ""
        hours = (nodes or 0) * elapsed / 3600
        used = (
            f", {hours:.1f} node-hours so far" if hours >= 1 else f", {hours:.2f} node-hours so far"
        )
        used = used if nodes else ""
    return (
        f" It has run for {_took(elapsed)}{on}{used}; ending it now gives none of that back, "
        "and results it has not written yet are lost."
    )


async def cancel_confirm(
    service: RelayService, record: OperationRecord, verb: str, *, flagged: bool = True
) -> Ask:
    """The one typed ask for a cancel or stop: the host left the confirm to relay, or the
    site is guarded and the call ends a running job (:func:`guarded_end`)."""
    site = service.site(record.site)
    native = (
        f", scheduler job {record.handle.native_id}"
        if record.handle and record.handle.native_id
        else ""
    )
    binding = {"kind": CANCEL_KIND, "operation_id": record.operation_id, "verb": verb}
    spent = _spent(record)
    why = (
        ""
        if flagged
        else f"\n\n{site.title} is guarded, so ending a running job asks for your approval first."
    )
    if record.kind == "serve" and record.state == OperationState.RUNNING:
        # The one offer to end a service: it says what ends and what the person gets back.
        message = (
            f"{verb.capitalize()} the service {held_services.described(record)} on "
            f"{site.title}{native}? Its programs end and its nodes are released.{spent}"
            f"{why}"
        )
    else:
        message = (
            f"{verb.capitalize()} {record.operation_id} on {site.title}{native}? "
            f"It is {record.state.value}.{spent}{why}"
        )
    snapshot = job_card.snapshot(service, record)
    ending = record.kind == "serve" and record.state == OperationState.RUNNING
    what = f"the service {held_services.described(record)}" if ending else record.operation_id
    return await one_shot(
        service,
        site,
        binding=binding,
        message=message,
        title=f"{verb.capitalize()} {what} on {site.title}",
        yes=(
            f"{verb.capitalize()}s {what}{native}: its programs end and its nodes are released."
            if ending
            else f"{verb.capitalize()}s {what}{native}."
        ),
        plain=False,
        not_done=(
            "The service was not stopped, so it keeps running."
            if ending
            else f"It was not {_DONE.get(verb, verb + 'ed')}, so it goes on."
        ),
        operation_id=record.operation_id,
        meta={job_card.JOB_META: snapshot} if snapshot else None,
    )


_DONE = {"cancel": "cancelled", "stop": "stopped"}

_LEADS = {
    "exec_plan": "the site is guarded, so running a command that is not read-only needs "
    "the person's approval",
}


def needs_person(service: RelayService, ask: Ask, again: str) -> ToolResult:
    """The typed refusal for a one-shot ask a client cannot show; ``again`` says how to go on."""
    lead = _LEADS.get(str(ask.binding.get("kind")), "This needs the person's approval first")
    refusal = Refusal(
        RefusalReason.NEEDS_APPROVAL,
        f"{lead}. Open the page, or run `clio-relay asks answer`, then {again}",
        ask_id=ask.ask_id,
        asks=[
            {
                "ask_id": ask.ask_id,
                "kind": ask.kind,
                "message": ask.message,
                "detail": ask_detail(ask),
                "page": service.ask_provider.page_address(ask),
            }
        ],
    )
    return refusal_result(refusal)


async def with_person[T](
    ctx: Context,
    service: RelayService,
    call: Callable[[], Awaitable[T]],
    *,
    again: str,
) -> T | ToolResult | InputRequiredToolResult:
    """Run ``call``; when it needs the person, ask in the call the way the client can.

    A modern client gets an input request whose ``request_state`` is the ask id, a
    legacy one an elicitation, and one with no form the typed refusal.
    """
    try:
        return await call()
    except NeedsPerson as waiting:
        ask = waiting.ask
        if "form" not in elicitation_modes(ctx):
            return needs_person(service, ask, again)
        pages = service.ask_provider
        if modern(ctx):
            asked = input_required([ask], ask.ask_id, pages, reads_meta=reads_ask_meta(ctx))
            return InputRequiredToolResult(asked)
        said = await elicit_inline(ctx, ask, pages)
        answer_response(service, ask.ask_id, said, by="elicitation")
        try:
            return await call()
        except NeedsPerson as still:
            return needs_person(service, still.ask, again)


def answer_round(
    service: RelayService, ask_id: str, responses: dict[str, Any], kinds: set[str]
) -> None:
    """Record the answer a retried call carries, for one of its own asks only."""
    ask = service.asks.get(ask_id)
    if ask is None or ask_id not in responses or ask.binding.get("kind") not in kinds:
        return
    answer_response(service, ask_id, responses[ask_id], by="input_required")
