"""Plan every install round's check or build job before it starts, and stop it unless shown.

An answered install round starts a JARVIS job. When that job is exactly the
plan the person approved (:func:`~clio_relay.surface.installing.binds`), it is
submitted bound to that plan. Otherwise, after answers to JARVIS's questions or
on a later round, JARVIS sizes the job again at submit. So relay plans it first
with the same answers and goes on only when the person has seen it: a job of
no size (:mod:`clio_relay.install_size`) is not submitted, and one that holds
more node-hours than the person approved, or that no approval covers when the
site's spend policy asks, is asked for with its real shape first.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from clio_relay import install_size, install_wording, jarvis_plan
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.surface import installing, job_card

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

_SLACK = 1e-6


async def before_start(service: RelayService, operation_id: str) -> OperationRecord | None:
    """Return the operation held or settled instead of starting its job, or None to start it."""
    record = service.operation(operation_id)
    state = installing.state_of(record)
    if state.get("kind") != "software" or state.get(installing.ON_LOGIN_KEY):
        return None
    check = bool(state.get("recheck"))
    answers = installing.start_answers(service, record, state, recheck=check)
    if isinstance(state.get("plan"), dict) and installing.binds(answers):
        return None
    site = service.site(record.site)
    plan = await installing.plan_job(service, site, record, answers)
    if plan is None:
        return None
    charge = await installing.install_charge(service, site, plan, installing.job_of(record))
    if install_size.unsized(plan):
        refusal = installing.unsized(site, record, plan, charge, check=check)
        return service.finish(operation_id, OperationState.FAILED, refusal)
    held = charge.node_hours if charge is not None else None
    approved = installing.approved_hours(service, record, state, check=check)
    if approved is not None and (held is None or held <= approved + _SLACK):
        return None
    if check and not site.spend.needs_approval(held):
        return None
    shown: dict[str, Any] = {**state, "plan": plan}
    if charge is not None:
        shown["charge"] = charge.model_dump(mode="json")
    note = "JARVIS planned the job again with the answers given"
    if check:
        return await installing.ask_check(
            service, operation_id, site, shown, plan, charge, note=note
        )
    steps = installing.job_of(record).steps()
    package = " then ".join(step.name for step in steps) or "the package"
    message, title, yes, no = install_wording.resized_build(
        site=site.title,
        package=package,
        run=record.kind != "install",
        plan=plan,
        charge=charge,
        approved=approved,
    )
    missing = state.get("missing_keys")
    listed = cast(list[object], missing) if isinstance(missing, list) else []
    binding: dict[str, Any] = {
        "site": site.id,
        "spec_digest": record.spec_digest,
        "kind": installing.SOFTWARE_KIND,
        installing.BUILD_KEY: sorted(str(key) for key in listed),
    }
    if charge is not None:
        binding["charge"] = charge.model_dump(mode="json")
    result: dict[str, Any] = {**(record.result or {}), jarvis_plan.KEY: plan}
    if charge is not None:
        result["charge"] = charge.model_dump(mode="json")
    card = job_card.snapshot(
        service,
        record.model_copy(update={"state": OperationState.AWAITING_INPUT, "result": result}),
    )
    approval = await service.ask_provider.approve(
        site=site,
        operation_id=operation_id,
        message=message,
        binding=binding,
        title=title,
        yes=yes,
        no=no,
        plain=False,
    )
    if card is not None:
        approval.meta = {**(approval.meta or {}), job_card.JOB_META: card}
    service.asks.put(approval.ask_id, approval)
    return installing.hold(service, operation_id, shown, [approval], note)
