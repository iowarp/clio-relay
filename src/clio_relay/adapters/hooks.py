"""The hooks other workstreams implement: asks, the guard and serve.

Relay ships a stub of each. An installed distribution replaces one by
registering a factory under the entry point group ``clio_relay.hooks`` with
the name ``asks``, ``guard`` or ``serve``. A factory takes a
:class:`HookContext` and returns the implementation.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from importlib.metadata import EntryPoint, entry_points
from logging import getLogger
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast, runtime_checkable

from pydantic import BaseModel, Field, model_validator

from clio_relay.adapters.base import BaseAdapter, SignInNeed
from clio_relay.adapters.charge import Charge
from clio_relay.jobs.handles import Endpoint, JobStatus, utc_now
from clio_relay.jobs.records import OperationRecord, RecordStore
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.jobs.spec import JobSpec, ServiceSpec, canonical_digest
from clio_relay.sites.models import SiteEntry

if TYPE_CHECKING:
    from fastmcp import FastMCP

    from clio_relay.surface.changes import ServerChanges

HOOK_GROUP = "clio_relay.hooks"

_log = getLogger(__name__)

AskKind = Literal["choose", "approve", "url"]
AskState = Literal["pending", "accepted", "declined", "cancelled"]
Transport = Literal["stdio", "http", "memory"]

APPROVE_YES = "approve"
APPROVE_NO = "decline"


def approve_schema(*, plain: bool = True) -> dict[str, Any]:
    """Return an approval's form: one boolean when ``plain``, else a titled choice.

    A plain approval only confirms what the call's own arguments already say, so a
    host that answers a plain confirm itself for a call the person allowed loses
    nothing. An approval that names facts the arguments do not (a cost, a gap in
    the site's software, what a clean removes) is a choice, which such a host
    still puts to the person.
    """
    if plain:
        answer: dict[str, Any] = {"type": "boolean", "title": "Approve", "default": False}
    else:
        answer = {
            "type": "string",
            "title": "Answer",
            "oneOf": [
                {"const": APPROVE_YES, "title": "Approve"},
                {"const": APPROVE_NO, "title": "Decline"},
            ],
        }
    return {"type": "object", "properties": {"approve": answer}, "required": ["approve"]}


def said_yes(content: dict[str, Any] | None) -> bool:
    """Say whether an approval's answer content is a yes, in either form."""
    value = (content or {}).get("approve")
    return value is True or value == APPROVE_YES


CHOICE_META = "io.iowarp.clio-relay/choice"
"""The ``_meta`` key of a choose ask's typed options, keyed by ask id, then by field."""

APPROVAL_META = "io.iowarp/approval"
"""The ``_meta`` key an elicitation answer carries the person's ``comment`` under."""

ASK_META = "io.iowarp.clio-relay/ask"
"""The ``_meta`` key of what surrounds every ask's short question, keyed by ask id.

Each entry is ``{detail, evidence}``: the rest of the producer's prose, and its
line items (what the job asks for, the command, a log path) one per evidence
line (:func:`laid_out`), for a host to show behind a disclosure. The ask's
``message`` is the question sentence only.
"""

READS_ASK_META = (ASK_META, CHOICE_META)
"""The client extensions that say a client reads :data:`ASK_META` and :data:`CHOICE_META`.

A client that declares either one gets each ask's question alone; any other
client gets the question followed by its detail (see :func:`short_ask`).
"""

_QUESTION_END = re.compile(r"\?(?=\s|$)")
_SENTENCE_GAP = re.compile(r"(?<=[.!?])\s+|\n+")


def split_question(text: str) -> tuple[str, str]:
    """Return a text's question sentence and the rest of it, in order.

    The question is the sentence that holds the first ``?`` ending a sentence.
    A text that asks nothing gives its first sentence, which is all a short one has.
    """
    text = text.strip()
    found = _QUESTION_END.search(text)
    head = text[: found.end()] if found else text
    gaps = [gap for gap in _SENTENCE_GAP.finditer(head)]
    if found:
        start = gaps[-1].end() if gaps else 0
        question, before, after = head[start:], text[:start], text[found.end() :]
    else:
        end = gaps[0].start() if gaps else len(text)
        question, before, after = text[:end], "", text[end:]
    rest = "\n\n".join(part.strip() for part in (before, after) if part.strip())
    return question.strip(), rest


def _ask_entry(ask: Ask) -> dict[str, Any]:
    meta = dict(ask.meta or {})
    by_ask = dict(cast(dict[str, Any], meta.get(ASK_META) or {}))
    entry = dict(cast(dict[str, Any], by_ask.get(ask.ask_id) or {}))
    entry.setdefault("detail", None)
    entry.setdefault("evidence", [])
    by_ask[ask.ask_id] = entry
    meta[ASK_META] = by_ask
    ask.meta = meta
    return entry


def _fill_choices(ask: Ask) -> None:
    """Give each of the ask's typed choices its detail and evidence, unless it has its own."""
    entry = cast(dict[str, Any], (ask.meta or {}).get(ASK_META, {})).get(ask.ask_id)
    by_ask = cast(dict[str, Any], (ask.meta or {}).get(CHOICE_META) or {})
    fields = cast(dict[str, Any], by_ask.get(ask.ask_id) or {})
    if not isinstance(entry, dict):
        return
    found = cast(dict[str, Any], entry)
    for raw in fields.values():
        choice = cast(dict[str, Any], raw)
        if not choice.get("detail") and not choice.get("evidence"):
            choice["detail"] = found.get("detail")
            choice["evidence"] = list(cast(list[str], found.get("evidence") or []))


def laid_out(detail: str | None, evidence: Sequence[str] = ()) -> tuple[str | None, list[str]]:
    """Return ``detail``'s prose and its line items, the line items as evidence.

    A host draws the detail as running text and each evidence item on its own
    line. A paragraph that is one sentence-like line stays in the detail; a list
    (``- `` lines) or any paragraph of several lines (a job's nodes and walltime,
    a command, a plan's lines) gives one evidence item per line, before
    ``evidence``, without its ``- `` marker. A detail already laid out is kept.
    """
    prose: list[str] = []
    items: list[str] = []
    for paragraph in re.split(r"\n\s*\n", detail or ""):
        lines = [line.strip() for line in paragraph.splitlines() if line.strip()]
        if len(lines) == 1 and not lines[0].startswith("- "):
            prose.append(lines[0])
            continue
        items.extend(line.removeprefix("- ").strip() for line in lines)
    return "\n\n".join(prose) or None, [item for item in (*items, *evidence) if item]


def with_ask_context(ask: Ask, *, detail: str | None = None, evidence: Sequence[str] = ()) -> None:
    """Set what surrounds ``ask``'s short question, under :data:`ASK_META` (:func:`laid_out`)."""
    entry = _ask_entry(ask)
    entry["detail"], entry["evidence"] = laid_out(detail, evidence)
    _fill_choices(ask)


def short_ask(ask: Ask, *, reads_meta: bool = True) -> Ask:
    """Make ``ask``'s message its question sentence; the rest of the text becomes its detail.

    Every ask relay's providers build goes through here, so a host can show the
    question alone and the rest behind a disclosure. Text already kept as the
    ask's detail stays after the new rest. The split is idempotent.

    Every delivery to a client goes through here too, with ``reads_meta`` saying
    whether the client declared it reads :data:`READS_ASK_META`. One that did
    gets ``ask`` itself; any other gets a copy whose message is the question
    followed by the detail, so a generic client never loses the facts behind it.
    """
    question, rest = split_question(ask.message)
    known = _ask_entry(ask)
    ask.message = question
    detail = "\n\n".join(part for part in (rest, known.get("detail") or "") if part)
    with_ask_context(ask, detail=detail, evidence=cast(list[str], known.get("evidence") or []))
    if reads_meta:
        return ask
    return ask.model_copy(deep=True, update={"message": ask_text(ask)})


def ask_detail(ask: Ask) -> str | None:
    """Return what surrounds an ask's question: its detail, then its evidence."""
    entry = cast(dict[str, Any], (ask.meta or {}).get(ASK_META) or {}).get(ask.ask_id)
    found = cast(dict[str, Any], entry) if isinstance(entry, dict) else {}
    parts = [str(found.get("detail") or "")]
    evidence = [str(item) for item in cast(list[object], found.get("evidence") or [])]
    if evidence:
        parts.append("Evidence:\n" + "\n".join(f"- {item}" for item in evidence))
    return "\n\n".join(part for part in parts if part) or None


def ask_text(ask: Ask) -> str:
    """Return an ask's whole text: its question, then its detail and evidence."""
    return "\n\n".join(part for part in (ask.message, ask_detail(ask)) if part)


def ask_source(ask: Ask) -> str:
    """Return an ask's text as a message again, which :func:`short_ask` lays out the same way.

    The question, then the detail's prose, then the evidence as one ``- `` list.
    """
    entry = cast(dict[str, Any], (ask.meta or {}).get(ASK_META) or {}).get(ask.ask_id)
    found = cast(dict[str, Any], entry) if isinstance(entry, dict) else {}
    evidence = [str(item) for item in cast(list[object], found.get("evidence") or [])]
    listed = "\n".join(f"- {item}" for item in evidence)
    parts = (ask.message, str(found.get("detail") or ""), listed)
    return "\n\n".join(part for part in parts if part)


class ChoiceOption(BaseModel):
    """One option of a choice, as the person reads it.

    ``value`` is what the answer carries; ``label`` names it and ``description``
    says in one line what it means (where it runs, what it costs, its limits).
    """

    value: str
    label: str
    description: str | None = None
    recommended: bool = False


def as_options(options: Sequence[str | ChoiceOption]) -> list[ChoiceOption]:
    """Return ``options`` typed: a bare value is its own label."""
    return [
        item if isinstance(item, ChoiceOption) else ChoiceOption(value=item, label=item)
        for item in options
    ]


def choice_field(
    options: Sequence[ChoiceOption], *, title: str, description: str | None = None
) -> dict[str, Any]:
    """Return a choice's form field: a titled single select (``oneOf`` of ``const``).

    Each branch carries its option's one-line meaning; the recommended option is
    the field's ``default``.
    """
    branches: list[dict[str, Any]] = []
    for item in options:
        branch: dict[str, Any] = {"const": item.value, "title": item.label}
        if item.description:
            branch["description"] = item.description
        branches.append(branch)
    field_: dict[str, Any] = {"type": "string", "title": title, "oneOf": branches}
    if description:
        field_["description"] = description
    recommended = next((item.value for item in options if item.recommended), None)
    if recommended is not None:
        field_["default"] = recommended
    return field_


def choice_meta(
    ask_id: str,
    field_name: str,
    options: Sequence[ChoiceOption],
    *,
    title: str,
    recommended_reason: str | None = None,
) -> dict[str, Any]:
    """Return a choose ask's ``_meta``: its options typed, under :data:`CHOICE_META`.

    The entry is keyed by ask id, then by field, since one ask can hold two
    choices (a job's approval and the choice about the site's running services).
    """
    recommended = next((item.value for item in options if item.recommended), None)
    entry: dict[str, Any] = {
        "field": field_name,
        "title": title,
        "options": [item.model_dump() for item in options],
        "recommended": recommended,
        "recommended_reason": recommended_reason if recommended is not None else None,
        "recommended_basis": None,
        "note": None,
        "detail": None,
        "evidence": [],
    }
    return {CHOICE_META: {ask_id: {field_name: entry}}}


def with_choice_context(
    ask: Ask,
    field_name: str,
    *,
    note: str | None = None,
    detail: str | None = None,
    evidence: Sequence[str] = (),
) -> None:
    """Add what surrounds a choice's short question, so the question stays one line.

    ``note`` says what the answer covers; it is also the field's ``description``,
    so any form shows it. ``detail`` and ``evidence`` are the producer's own text,
    passed unchanged in the typed choice for a host to show behind a disclosure.
    """
    schema: dict[str, Any] = ask.requested_schema or {}
    properties = cast(dict[str, Any], schema.get("properties") or {})
    field_ = cast(dict[str, Any] | None, properties.get(field_name))
    if field_ is not None and note:
        field_["description"] = note
    by_ask = cast(dict[str, Any], (ask.meta or {}).get(CHOICE_META) or {})
    entry = cast(
        dict[str, Any] | None, cast(dict[str, Any], by_ask.get(ask.ask_id) or {}).get(field_name)
    )
    if entry is None:
        return
    entry["note"] = note or None
    entry["detail"], entry["evidence"] = laid_out(detail, evidence)
    known = _ask_entry(ask)
    if not known.get("detail") and not known.get("evidence"):
        known["detail"] = entry["detail"]
        known["evidence"] = list(entry["evidence"])


def with_recommended_basis(ask: Ask, field_name: str, basis: Mapping[str, Any] | None) -> None:
    """Add to ``ask``'s typed choice what its recommendation rests on, as given.

    ``basis`` is the producer's own record (JARVIS's ``recommendation_basis``:
    a recorded answer, the resource graph, or its heuristic); relay adds nothing
    and keeps it only where the choice recommends an option.
    """
    by_ask = cast(dict[str, Any], (ask.meta or {}).get(CHOICE_META) or {})
    fields = cast(dict[str, Any], by_ask.get(ask.ask_id) or {})
    entry = cast(dict[str, Any] | None, fields.get(field_name))
    if entry is None or basis is None or entry.get("recommended") is None:
        return
    entry["recommended_basis"] = dict(basis)


def with_choice_meta(meta: dict[str, Any] | None, extra: dict[str, Any]) -> dict[str, Any]:
    """Return ``meta`` with ``extra``'s :data:`CHOICE_META` entries added, per ask and field."""
    merged = dict(meta or {})
    entries = {
        ask_id: dict(cast(dict[str, Any], fields))
        for ask_id, fields in cast(dict[str, Any], merged.get(CHOICE_META) or {}).items()
    }
    for ask_id, fields in cast(dict[str, Any], extra.get(CHOICE_META) or {}).items():
        entries.setdefault(ask_id, {}).update(cast(dict[str, Any], fields))
    merged.update({key: value for key, value in extra.items() if key != CHOICE_META})
    merged[CHOICE_META] = entries
    return merged


def choice_ask(
    *,
    site: str,
    operation_id: str | None,
    message: str,
    field_name: str,
    options: Sequence[str | ChoiceOption],
    title: str | None = None,
    recommended_reason: str | None = None,
    ask_id: str,
) -> Ask:
    """Return a choose ask: a titled select whose options say what each means."""
    typed = as_options(options)
    heading = title or field_name.replace("_", " ").capitalize()
    schema = {
        "type": "object",
        "properties": {field_name: choice_field(typed, title=heading)},
        "required": [field_name],
    }
    return Ask(
        ask_id=ask_id,
        kind="choose",
        site=site,
        operation_id=operation_id,
        message=message,
        requested_schema=schema,
        meta=choice_meta(
            ask_id, field_name, typed, title=heading, recommended_reason=recommended_reason
        ),
    )


def explain_approval(ask: Ask, *, title: str, yes: str, no: str) -> None:
    """Title an approval and say what each answer does, in the fields a form draws.

    A choice keeps its values ``approve`` and ``decline``; its labels gain their
    meanings, with the typed copy under :data:`CHOICE_META`, as a choose ask's do.
    A plain approval's one boolean gains the title and, as its description, what
    a yes changes. :meth:`AskProvider.approve` calls this for every approval.
    """
    schema: dict[str, Any] = ask.requested_schema or {}
    properties = schema.get("properties")
    if not isinstance(properties, dict):
        return
    field_: Any = cast(dict[str, Any], properties).get("approve")
    if not isinstance(field_, dict):
        return
    if "oneOf" not in field_:
        plain = {**cast(dict[str, Any], field_), "title": title, "description": yes}
        ask.requested_schema = {
            **schema,
            "properties": {**cast(dict[str, Any], properties), "approve": plain},
        }
        return
    options = [
        ChoiceOption(value=APPROVE_YES, label="Approve", description=yes),
        ChoiceOption(value=APPROVE_NO, label="Decline", description=no),
    ]
    fields = {**cast(dict[str, Any], properties), "approve": choice_field(options, title=title)}
    ask.requested_schema = {**schema, "properties": fields}
    ask.meta = with_choice_meta(ask.meta, choice_meta(ask.ask_id, "approve", options, title=title))
    _fill_choices(ask)


def approval_ask(
    *,
    ask_id: str,
    site: str,
    operation_id: str | None,
    message: str,
    binding: dict[str, Any],
    title: str,
    yes: str,
    no: str,
    plain: bool = True,
) -> Ask:
    """Return an approve ask bound to ``binding``, its question short and its answers explained."""
    ask = Ask(
        ask_id=ask_id,
        kind="approve",
        site=site,
        operation_id=operation_id,
        message=message,
        requested_schema=approve_schema(plain=plain),
    )
    ask.bind(binding)
    ask = short_ask(ask)
    explain_approval(ask, title=title, yes=yes, no=no)
    return ask


def schema_options(schema: dict[str, Any] | None) -> list[ChoiceOption]:
    """Return a choose ask's options from its form: ``oneOf`` titles, else a bare ``enum``."""
    properties = (schema or {}).get("properties")
    if not isinstance(properties, dict):
        return []
    for raw in cast(dict[str, Any], properties).values():
        if not isinstance(raw, dict):
            continue
        prop = cast(dict[str, Any], raw)
        branches = prop.get("oneOf")
        if isinstance(branches, list):
            found: list[ChoiceOption] = []
            for item in cast(list[Any], branches):
                if isinstance(item, dict) and "const" in item:
                    branch = cast(dict[str, Any], item)
                    value = str(branch["const"])
                    found.append(
                        ChoiceOption(
                            value=value,
                            label=str(branch.get("title") or value),
                            description=cast(str | None, branch.get("description")),
                            recommended=prop.get("default") == value,
                        )
                    )
            if found:
                return found
        values = prop.get("enum")
        if isinstance(values, list):
            return as_options([str(item) for item in cast(list[Any], values)])
    return []


class Ask(BaseModel):
    """A question for the person, durable so any path can answer it.

    ``binding`` is what an approval approves: the site, the spec digest and the
    charge. An answer applies only while the operation still has that binding,
    so a retry with changed arguments needs a new approval (RL25a).
    """

    ask_id: str
    kind: AskKind
    site: str
    operation_id: str | None = None
    message: str
    requested_schema: dict[str, Any] | None = None
    url: str | None = Field(
        default=None, description="A sign-in page elsewhere that the person opens as it is"
    )
    listen_url: str | None = Field(
        default=None,
        description=(
            "Relay's own page for this ask, on relay's in-fence listener. Not a link to open:"
            " the host publishes the page at its own address."
        ),
    )
    binding: dict[str, Any] = Field(default_factory=dict[str, Any])
    binding_digest: str = ""
    meta: dict[str, Any] | None = Field(
        default=None, description="Optional typed data the elicitation carries in its _meta"
    )
    state: AskState = "pending"
    answer: dict[str, Any] | None = None
    answered_by: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    answered_at: datetime | None = None
    completed_at: datetime | None = Field(
        default=None,
        description=(
            "When a URL ask's page reported the sign-in finished, or when a files approval was used"
        ),
    )

    @model_validator(mode="after")
    def _relay_page_listens(self) -> Ask:
        # An ask stored before 2.0.0a109 kept relay's own page under ``url``.
        if self.binding.get("relay_page") and self.url and not self.listen_url:
            self.listen_url, self.url = self.url, None
        return self

    def bind(self, binding: dict[str, Any]) -> None:
        """Set the binding and its digest."""
        self.binding = binding
        self.binding_digest = canonical_digest(binding)

    def resolve(self, state: AskState, answer: dict[str, Any] | None, by: str) -> None:
        """Record the person's answer once. A second answer is ignored."""
        if self.state != "pending":
            return
        self.state = state
        self.answer = answer
        self.answered_by = by
        self.answered_at = utc_now()


@dataclass
class HookContext:
    """What relay gives a hook factory."""

    state_dir: Path
    asks: RecordStore[Ask]
    transport: Transport = "stdio"
    settings: dict[str, Any] = field(default_factory=dict[str, Any])


@runtime_checkable
class AskProvider(Protocol):
    """Builds asks and serves the pages behind them (W6 implements it)."""

    async def choose(
        self,
        *,
        site: SiteEntry,
        operation_id: str | None,
        message: str,
        field_name: str,
        options: Sequence[str | ChoiceOption],
        title: str | None = None,
        recommended_reason: str | None = None,
    ) -> Ask:
        """Build a form ask that picks one of ``options``.

        ``title`` is the field's human label. Each :class:`ChoiceOption` carries
        its label, its one-line meaning and whether it is recommended here
        (:func:`choice_ask` builds the form and its typed ``_meta``).
        """
        ...

    async def approve(
        self,
        *,
        site: SiteEntry,
        operation_id: str | None,
        message: str,
        binding: dict[str, Any],
        title: str,
        yes: str,
        no: str,
        plain: bool = True,
    ) -> Ask:
        """Build a form ask for a yes or no bound to ``binding``.

        ``plain=False`` when the message names facts the call's arguments do
        not: the form is then a choice (:func:`approve_schema`). ``title`` names
        the decision, ``yes`` what approving changes and ``no`` what declining
        leaves; every approval carries them in its form (:func:`explain_approval`),
        so a card names the change without reading the message's detail.
        """
        ...

    async def url(self, *, site: SiteEntry, operation_id: str | None, need: SignInNeed) -> Ask:
        """Build a URL ask: the provider's page, or relay's own single-use page."""
        ...

    async def satisfied(self, ask: Ask) -> bool:
        """Return whether a URL ask's page was completed."""
        ...

    def page_address(self, ask: Ask) -> str | None:
        """Return the approval page for a client that cannot elicit (RL25a)."""
        ...

    async def close(self) -> None:
        """Stop any page server."""
        ...


@runtime_checkable
class MountsPages(Protocol):
    """An ask provider that serves its pages on relay's own HTTP server.

    Optional: relay calls ``mount`` after building an HTTP server when the
    provider has it.
    """

    def mount(self, server: FastMCP[Any]) -> None:
        """Add the provider's routes to ``server``."""
        ...


class GuardDecision(BaseModel):
    """The guard's answer. A refusal carries a typed reason."""

    allowed: bool
    reason: RefusalReason | None = None
    message: str | None = None
    data: dict[str, Any] = Field(default_factory=dict[str, Any])

    def raise_if_refused(self) -> None:
        """Raise the refusal this decision carries."""
        if not self.allowed:
            raise Refusal(
                self.reason or RefusalReason.POLICY_REFUSED,
                self.message or "refused by the site's policy",
                **self.data,
            )


@runtime_checkable
class GuardHook(Protocol):
    """Code policy per site (RL24) and pricing (RL25). W13 implements it."""

    async def check_run(self, site: SiteEntry, spec: JobSpec) -> GuardDecision:
        """Decide whether ``spec`` may run on ``site``."""
        ...

    async def check_exec(
        self, site: SiteEntry, command: list[str], *, read_only: bool = False
    ) -> GuardDecision:
        """Decide whether ``command`` may run through ``exec``.

        With ``read_only`` the call came through ``exec_read``, which a client
        trusts never to change anything: allow ``command`` only when it reads,
        whatever the site's policy.
        """
        ...

    async def price(self, site: SiteEntry, spec: JobSpec) -> Charge:
        """Return the most ``spec`` may cost on ``site``."""
        ...

    async def prepare(
        self,
        site: SiteEntry,
        spec: JobSpec,
        *,
        adapter: BaseAdapter[Any],
        service: bool = False,
    ) -> JobSpec:
        """Return the spec ``adapter`` submits, for example with a reviewed package staged.

        Relay calls it just before it submits a job, and with ``service=True``
        just before it starts a service's job, which runs until it is stopped
        rather than to completion. It never changes the operation record, so the
        approved digest stays the one the person saw. A refusal fails the operation.
        """
        ...


@runtime_checkable
class ServeHook(Protocol):
    """The service runtime (RL19 to RL23). W9 implements it.

    Relay keeps the operation record. The hook keeps its own job handles under
    ``state_dir/serve/``, keyed by the record's operation id.
    """

    def attach(self, server: FastMCP[Any], changes: ServerChanges) -> None:
        """Mount the hook's tools on ``server``. Called once, while relay builds it."""
        ...

    async def start(
        self,
        site: SiteEntry,
        adapter: BaseAdapter[Any],
        spec: ServiceSpec,
        record: OperationRecord,
    ) -> Endpoint | None:
        """Start a service. ``None`` means it is not ready yet."""
        ...

    async def status(
        self, site: SiteEntry, adapter: BaseAdapter[Any], record: OperationRecord
    ) -> tuple[JobStatus, Endpoint | None]:
        """Observe a service."""
        ...

    async def stop(
        self, site: SiteEntry, adapter: BaseAdapter[Any], record: OperationRecord
    ) -> JobStatus:
        """Stop a service, giving it its grace period."""
        ...

    def ui_data(self, record: OperationRecord) -> dict[str, Any] | None:
        """Return what the service's panel needs, secret-bearing URLs included.

        Relay puts it only in the serve result's ``_meta``, never in describe
        or a task status (RL22).
        """
        ...

    async def close(self) -> None:
        """Release held forwards and sessions."""
        ...


SERVICE_CHOICES = "service_choices"
"""The ``record.result`` key of what a planned service's start keeps (its ports)."""


def service_choices(record: OperationRecord) -> dict[str, Any] | None:
    """Return the choices a service's plan stored on ``record``, if any."""
    found = (record.result or {}).get(SERVICE_CHOICES)
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


@runtime_checkable
class PlansServices(Protocol):
    """A serve hook that can say which package job a service's start submits.

    Relay asks JARVIS to plan that job before the person's yes, and binds the
    start to it. A serve hook without it gets an unbound service card.
    """

    async def plan_job(
        self,
        site: SiteEntry,
        adapter: BaseAdapter[Any],
        spec: ServiceSpec,
        record: OperationRecord,
    ) -> tuple[JobSpec, dict[str, Any]] | None:
        """Return the job and what its start keeps, or ``None`` for no package job."""
        ...


type HookFactory = Callable[[HookContext], object]

_overrides: dict[str, HookFactory] = {}


def set_hook(name: Literal["asks", "guard", "serve"], factory: HookFactory | None) -> None:
    """Override a hook in this process. ``None`` removes the override."""
    if factory is None:
        _overrides.pop(name, None)
    else:
        _overrides[name] = factory


def _module_missing(point: EntryPoint, exc: ModuleNotFoundError) -> bool:
    """Return whether ``exc`` says the entry point's own module is not installed."""
    module = point.module
    return exc.name is not None and (module == exc.name or module.startswith(f"{exc.name}."))


def hook_factory(name: Literal["asks", "guard", "serve"], default: HookFactory) -> HookFactory:
    """Return the factory for ``name``: an override, an entry point, or the default.

    An entry point whose module is not installed falls back to the default,
    which is the safe stub (the guard stub refuses guarded sites). Any other
    import error is raised.
    """
    if name in _overrides:
        return _overrides[name]
    for point in entry_points(group=HOOK_GROUP):
        if point.name == name:
            try:
                loaded: object = point.load()
            except ModuleNotFoundError as exc:
                if not _module_missing(point, exc):
                    raise
                _log.warning("hook %s: %s is not installed; using the stub", name, point.value)
                return default
            if not callable(loaded):
                raise Refusal(
                    RefusalReason.INVALID_CONFIG,
                    f"hook entry point {point.value!r} is not callable",
                    hook=name,
                )
            return loaded  # pyright: ignore[reportReturnType]
    return default
