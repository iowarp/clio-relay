"""Relay's ask to end the caller's running services when a new job of the site is submitted.

A service keeps its allocation while it runs, and one whose program has
finished may still be up so the person can review its results (a viewer's
linger). A new run or service on the same site then holds nodes beside it: a
pilot's three and a production run's three, say. So when a run or service is
opened while another service of the site's runs, relay asks once, with the
job's other asks: end those services when this job is submitted, or keep them
running. Relay never ends one on its own, and keeping is the answer to a
declined or cancelled ask. The choice rides in the job's own ask (its card, or
the approval relay asks for it), so the person answers once; only a job that
asks nothing else asks it on its own. The person still has each service's
review until they choose to end it.

Only the services the job's own caller opened are offered
(:mod:`~clio_relay.surface.callers`). Another caller's, another conversation's
on the same site and account say, are named in the job's card as theirs and
never ended from it; when there are only those, nothing is asked.

The job's record keeps the choice under ``running_services_choice``: the
services it was about (``services_asked_about``), what the person chose
(``chosen``: ``end``, ``keep``, or null when nobody chose), and what relay did
(``outcome``, with the services it ``ended`` and those it ``left_running``, and
``said``, one sentence of it). The outcome is ``pending`` until the job is
submitted or ends, then ``ended`` or ``kept`` at submission, or ``declined``,
``cancelled`` or ``not_submitted`` when the job ends before it, which ends nothing.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from clio_relay.adapters.hooks import (
    Ask,
    ChoiceOption,
    choice_field,
    choice_meta,
    with_choice_meta,
)
from clio_relay.jobs import declines
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.jobs.spec import ServiceSpec
from clio_relay.sites.models import SiteEntry
from clio_relay.surface import callers, job_watch

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

logger = logging.getLogger(__name__)

KEY = "running_services_choice"
LEGACY_KEY = "held_services"
"""Where relay 2.0.0a85 and older kept the choice, with its services under ``operations``."""
FIELD = "running_services"
END = "end them when this job is submitted"
KEEP = "keep them running"
ABOUT = "services_asked_about"
AT_SUBMIT = ("ended", "kept")
"""The outcomes relay settles as the job is submitted."""


def state_of(record: OperationRecord) -> dict[str, Any]:
    """Return the operation's running-services choice, empty when it has none."""
    result = record.result or {}
    found = result.get(KEY)
    if isinstance(found, dict):
        return cast(dict[str, Any], found)
    legacy = result.get(LEGACY_KEY)
    if not isinstance(legacy, dict):
        return {}
    old = cast(dict[str, Any], legacy)
    state = {k: v for k, v in old.items() if k != "operations"}
    return {**state, ABOUT: list(cast(list[str], old.get("operations") or []))}


def _with(record: OperationRecord, state: dict[str, Any]) -> dict[str, Any]:
    result = {k: v for k, v in (record.result or {}).items() if k != LEGACY_KEY}
    return {**result, KEY: state}


def _chosen(service: RelayService, state: dict[str, Any]) -> str | None:
    """Return ``end`` or ``keep`` as the person chose, or None when nobody chose."""
    found = service.asks.get(str(state.get("ask_id")))
    if found is None or found.state != "accepted":
        return None
    content = cast(dict[str, Any], (found.answer or {}).get("content") or {})
    return {END: "end", KEEP: "keep"}.get(str(content.get(FIELD)))


def _them(ids: list[str]) -> str:
    return f"the service{'' if len(ids) == 1 else 's'} {', '.join(ids)}"


def _running(ids: list[str]) -> str:
    return f"{_them(ids)} {'is' if len(ids) == 1 else 'are'} left running"


def _said(outcome: str, ended: list[str], left: list[str], chosen: str | None) -> str:
    """One sentence, in relay's words, of what relay did with the services."""
    if outcome == "pending":
        one = len(left) == 1
        return (
            f"The person was asked whether to end {_them(left)} when this job is submitted; "
            f"nothing has been ended yet, so {'it is' if one else 'they are'} left running."
        )
    if outcome in ("declined", "cancelled", "not_submitted"):
        why = {
            "declined": "The person declined this job",
            "cancelled": "This job was cancelled before it was submitted",
            "not_submitted": "This job ended before it was submitted",
        }[outcome]
        return f"{why}, so nothing was ended and {_running(left)}."
    if chosen == "end":
        done = f"Ended {_them(ended)} as this job was submitted, as the person chose"
        if not ended:
            done = "The person chose to end them as this job was submitted"
        return done + (f", but could not end {_them(left)}, so {_running(left)}." if left else ".")
    basis = "as the person chose" if chosen == "keep" else "the default, as nobody chose otherwise"
    return f"Left {_them(left)} running, {basis}."


def _settled(
    state: dict[str, Any], outcome: str, chosen: str | None, ended: list[str]
) -> dict[str, Any]:
    about = list(cast(list[str], state.get(ABOUT) or []))
    left = [item for item in about if item not in ended]
    return {
        **state,
        "chosen": chosen,
        "outcome": outcome,
        "ended": ended,
        "left_running": left,
        "said": _said(outcome, ended, left, chosen),
    }


def shown(service: RelayService, record: OperationRecord) -> dict[str, Any] | None:
    """Return the record's result with its choice saying what relay asked and did.

    A choice the job has not settled yet reads ``pending``, or, once the job
    ended without being submitted, how it ended; neither ends anything.
    """
    state = state_of(record)
    if not state:
        return record.result
    if "outcome" not in state:
        chosen = _chosen(service, state)
        ended = state.get("ended")
        if isinstance(ended, list):  # settled at submission by relay 2.0.0a85 or older
            done = list(cast(list[str], ended))
            state = _settled(state, "ended" if done else "kept", "end" if done else chosen, done)
        else:
            state = _settled(state, _unsubmitted(record), chosen, [])
    return _with(record, state)


def _unsubmitted(record: OperationRecord) -> str:
    if not record.state.final:
        return "pending"
    if declines.outcome(record) is not None:
        return "declined"
    return "cancelled" if record.state == OperationState.CANCELLED else "not_submitted"


def settle_unsubmitted(service: RelayService, record: OperationRecord) -> None:
    """Record, on a job that ended before submission, that relay ended none of its services."""
    state = state_of(record)
    if state and "outcome" not in state and record.state.final:
        record.result = _with(
            record, _settled(state, _unsubmitted(record), _chosen(service, state), [])
        )


def ask_ids(record: OperationRecord) -> set[str]:
    """Return the held-services ask; declining it keeps the services and never cancels.

    A choice folded into the job's card (``in_card``) is the card's own ask, and
    declining the card does cancel the job, so it is not listed.
    """
    state = state_of(record)
    found = state.get("ask_id")
    return {found} if isinstance(found, str) and not state.get("in_card") else set()


def _nodes(record: OperationRecord) -> int | None:
    try:
        return ServiceSpec.model_validate(record.spec).job.resources.nodes()
    except Exception:  # noqa: BLE001 - a record of an older relay may not read
        return None


async def running_services(service: RelayService, site_id: str) -> list[OperationRecord]:
    """Return the site's services that are up now, oldest first, as just observed."""
    await job_watch.current(service, site_id)
    found = [
        record
        for record in service.operations.all()
        if record.site == site_id
        and record.kind == "serve"
        and record.state == OperationState.RUNNING
    ]
    return sorted(found, key=lambda record: record.created_at)


def same_caller(record: OperationRecord, other: OperationRecord) -> bool:
    """Say whether ``other`` was opened by the caller that opened ``record``."""
    mine = callers.of(record)
    return mine is not None and callers.of(other) == mine


def described(record: OperationRecord) -> str:
    """Name a service for the person: its packages, the nodes it holds and since when."""
    job = cast(dict[str, Any], record.spec.get("job") or {})
    steps = [
        str(cast(dict[str, Any], step).get("name"))
        for step in [job.get("package"), *cast(list[Any], job.get("packages") or [])]
        if isinstance(step, dict) and cast(dict[str, Any], step).get("name")
    ]
    what = ", ".join(steps) or str(job.get("executable") or "a service")
    nodes = _nodes(record)
    details: list[str] = []
    if nodes:
        details.append(f"holding {nodes} node{'s' if nodes != 1 else ''}")
    result = record.result or {}
    if str(result.get("observation_failed_at") or "") > str(result.get("observed_at") or ""):
        details.append("though it could not be checked just now")
    details.append(_since(record))
    return f"{what} ({', '.join(details)})"


def _since(record: OperationRecord) -> str:
    """Since when the service holds its nodes: the scheduler's start, never its submit.

    The operation's own creation is when it was asked for, before any card,
    queue or install; a service not started yet says it was submitted then.
    """
    from clio_relay.surface.job_card import started

    found = started(record)
    if found is None:
        return f"submitted {record.created_at:%H:%M} UTC, not started yet"
    return f"up since {found:%H:%M} UTC"


class Held(NamedTuple):
    """What a new job's ask says of the site's running services.

    ``own`` are the services its caller opened, which the ask offers to end;
    when there are none, ``message`` only names another caller's, and nothing is asked.
    """

    message: str
    own: list[str]


def _listed(records: list[OperationRecord]) -> str:
    return "; ".join(described(record) for record in records)


async def question(service: RelayService, site: SiteEntry, record: OperationRecord) -> Held | None:
    """Return what to ask of a new run or service while others of the site run.

    Only the services the job's own caller opened are offered to end. Another
    caller's (another conversation on the same site and account, say) are named
    as theirs, never offered: ending them would stop that caller's work and view.
    """
    if record.kind == "install":
        return None
    running = await running_services(service, site.id)
    running = [r for r in running if r.operation_id != record.operation_id]
    if not running:
        return None
    own = [r for r in running if same_caller(record, r)]
    others = [r for r in running if not same_caller(record, r)]
    theirs = ""
    if others:
        many = len(others) > 1
        theirs = (
            f"{'Services' if many else 'A service'} another caller started "
            f"(another conversation, say) {'run' if many else 'runs'} on {site.title} too: "
            f"{_listed(others)}. {'They are' if many else 'It is'} that caller's to end, "
            f"so {'they are' if many else 'it is'} left running."
        )
    if not own:
        return Held(theirs, [])
    one = len(own) == 1
    message = (
        f"{'A service' if one else 'Services'} started from here still "
        f"{'runs' if one else 'run'} on {site.title}: {_listed(own)}. "
        f"{'It keeps its' if one else 'They keep their'} nodes while up, beside this job's. "
        f"End the running {'service' if one else 'services'} when this job is submitted, "
        f"or keep {'it' if one else 'them'} running, for example to review the results?"
    )
    return Held(f"{message} {theirs}".rstrip(), [r.operation_id for r in own])


TITLE = "The site's running services"

OPTIONS = [
    ChoiceOption(
        value=END,
        label="End them when this job is submitted",
        description="Frees their nodes; their live view and review stop, their files stay.",
    ),
    ChoiceOption(
        value=KEEP,
        label="Keep them running",
        description=(
            "They keep holding their nodes beside this job's, so you can still review them."
        ),
        recommended=True,
    ),
]


def field(message: str) -> dict[str, Any]:
    """Return the form field that holds the choice, titled for the person."""
    # A job card shows in place of the message, so the field says which services.
    return choice_field(OPTIONS, title=TITLE, description=message)


def fold(
    service: RelayService,
    into: Ask,
    record: OperationRecord,
    held: Held,
) -> None:
    """Put the choice in the job's own ask, so the person answers both at once.

    Declining that ask declines the job, so nothing is submitted and nothing ends.
    """
    message, operations = held
    schema = dict(into.requested_schema or {})
    properties = dict(schema.get("properties") or {})
    properties[FIELD] = field(message)
    schema["properties"] = properties
    into.requested_schema = schema
    into.meta = with_choice_meta(into.meta, choice_meta(into.ask_id, FIELD, OPTIONS, title=TITLE))
    service.asks.put(into.ask_id, into)
    record.result = _with(record, {"ask_id": into.ask_id, ABOUT: operations, "in_card": True})


async def ask(
    service: RelayService,
    site: SiteEntry,
    record: OperationRecord,
    held: Held,
) -> Ask:
    """Ask the choice on its own, for a job that asks nothing else of the person."""
    message, operations = held
    asked = await service.ask_provider.choose(
        site=site,
        operation_id=record.operation_id,
        message=message,
        field_name=FIELD,
        options=OPTIONS,
        title=TITLE,
    )
    record.result = _with(record, {"ask_id": asked.ask_id, ABOUT: operations, "in_card": False})
    return asked


async def end_chosen(service: RelayService, operation_id: str) -> None:
    """End the services the person chose to end, as this operation is submitted.

    Only the operation's own caller's are ended, even from a choice an older
    relay asked about every running service of the site.
    """
    record = service.operation(operation_id)
    state = state_of(record)
    if not state or state.get("outcome") is not None or state.get("ended") is not None:
        return
    chosen = _chosen(service, state)
    ended: list[str] = []
    for other in cast(list[str], state.get(ABOUT) or []) if chosen == "end" else []:
        found = service.operations.get(other)
        if found is None or not same_caller(record, found):
            logger.info("not ending %s: another caller started it", other)
            continue
        try:
            if not (await service.cancel(other)).state.final:
                logger.info("ending %s as the person chose: still stopping", other)
            ended.append(other)
        except Exception:  # noqa: BLE001 - one service that does not stop leaves the rest
            logger.warning("ending %s as the person chose", other, exc_info=True)
    with service.operations.locked(operation_id):
        record = service.operation(operation_id)
        outcome = "ended" if chosen == "end" else "kept"
        record.result = _with(record, _settled(state_of(record), outcome, chosen, ended))
        service.operations.put(operation_id, record)
