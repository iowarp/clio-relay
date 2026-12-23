"""The Compute page's names, state and shared form pieces (RL32, RL50).

These builders are pure. They take what the page knows about each endpoint (a
site in relay's store), mint one action token per control, and return components
and a data model. The page (:mod:`clio_relay.surface.a2ui.tab`) gathers the facts
and wraps the result in A2UI messages. A client that renders relay's own catalog
gets the page of :mod:`clio_relay.surface.a2ui.table`, with its dialogs in
:mod:`clio_relay.surface.a2ui.dialog`; a Basic-only client gets the cards of
:mod:`clio_relay.surface.a2ui.cards` and the add form of
:mod:`clio_relay.surface.a2ui.adding`.

The page speaks the language the host sends with each request
(:mod:`clio_relay.surface.a2ui.i18n`), else English. The Basic cards are English.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, cast

from clio_relay.sites.models import SiteEntry, SpendAsk
from clio_relay.sites.store import NewSiteDefaults
from clio_relay.surface.a2ui.forms import Field
from clio_relay.surface.a2ui.i18n import _
from clio_relay.surface.a2ui.values import SPEND_ABOVE, SPEND_LIMIT, spend_value
from clio_relay.surface.last_known import when
from clio_relay.wording import with_article

SITES_SURFACE = "relay-sites"
ADD_SURFACE = "relay-add"

OPEN_ADD = "compute_open_add"
ADD_SITE = "compute_add_site"
ADD_FROM_CATALOG = "compute_add_from_catalog"
EDIT_SITE = "compute_edit_site"
SAVE_SITE = "compute_save_site"
CANCEL = "compute_cancel"
REMOVE_SITE = "compute_remove_site"
CONFIRM_REMOVE = "compute_confirm_remove"
PROBE_SITE = "compute_probe_site"
SWITCH_ADAPTER = "compute_switch_adapter"
CONNECT_SITE = "compute_connect_site"
SIGN_IN_ANSWER = "compute_sign_in_answer"
SET_VALUE = "compute_set_value"
OPEN_DIALOG = "compute_open_dialog"
PICK = "compute_pick"
TEST_ENDPOINT = "compute_test_endpoint"
STOP_TEST = "compute_stop_test"
SAVE_ENDPOINT = "compute_save_endpoint"
BACK = "compute_back"
CLOSE_DIALOG = "compute_close_dialog"
UNDO = "compute_undo"
VIEW_SITE = "compute_view_site"
VIEW_SKILL = "compute_view_skill"
VIEW_GRAPH = "compute_view_graph"
STEP_NEXT = "compute_step_next"
TEST_ANSWER = "compute_test_answer"
TOGGLE_SECTION = "compute_toggle_section"
ACTIONS = (
    OPEN_ADD,
    ADD_SITE,
    ADD_FROM_CATALOG,
    EDIT_SITE,
    SAVE_SITE,
    CANCEL,
    REMOVE_SITE,
    CONFIRM_REMOVE,
    PROBE_SITE,
    SWITCH_ADAPTER,
    SET_VALUE,
    CONNECT_SITE,
    SIGN_IN_ANSWER,
    OPEN_DIALOG,
    PICK,
    TEST_ENDPOINT,
    STOP_TEST,
    SAVE_ENDPOINT,
    BACK,
    CLOSE_DIALOG,
    UNDO,
    VIEW_SITE,
    VIEW_SKILL,
    VIEW_GRAPH,
    STEP_NEXT,
    TEST_ANSWER,
    TOGGLE_SECTION,
)
REACHES = "compute_reaches"
"""The page's read-only tool that says where a button's test or probe connects."""


def reach_declaration(row: str = "") -> dict[str, Any]:
    """Return a Test or probe's ``reaches``: the name of :data:`REACHES`, asked at the click.

    CLIO calls it with the button's context and lets exactly those connections through
    without asking, since the person pressed the button. ``row`` names a saved endpoint.
    """
    return {"reaches": REACHES} | ({"row": row} if row else {})


# Subjects that are not endpoints. An endpoint id never starts with "@".
ADD_SUBJECT = "@add"
DEFAULTS_SUBJECT = "@defaults"
UNDO_SUBJECT = "@undo"
DIALOG_SUBJECT = "@dialog"
SSH_HOSTS_SECTION = "@ssh-hosts"
"""The page's section of computers found in the person's SSH settings; it can be folded."""

# The page's dialogs: which one is open is TabState.dialog.
ADD_DIALOG = "add"
EDIT_DIALOG = "edit:"
SIGN_IN_DIALOG = "signin:"
REMOVE_DIALOG = "remove:"
DETAIL_DIALOG = "detail:"
SKILL_DIALOG = "skill:"
GRAPH_DIALOG = "graph:"
# The add dialog's tabs, by the id of each tab's child.
ADD_TABS = ("add-catalog", "add-saved", "add-own")
REMOVED_KEPT = 10
"""Removed endpoints the add dialog's Saved tab offers back, newest first."""

HOST_SIGN_IN = "data_source/login/"

# Where each form keeps its ``valid`` map, and the error keys that live in it.
ADD_PATH = "/drafts/add"
SIGN_IN_PATH = "/signin"
ADD_ERROR_PREFIXES = ("site.", "config.")
EDIT_ERROR_PREFIXES = ("site.", "adapters.")
CATALOG_PATH = "/catalog"
CATALOG_ERROR = "catalog"
CATALOG_SITE_ERROR = "catalog.id"
CATALOG_ID_ERROR = "catalog.site_id"

# Each protocol (an adapter) by name, as a person reads it, with what it does.
# Order is user-confirmed: SSH, Worker, Tapis, Globus Compute, IRI, SkyPilot (when offered).
PROTOCOLS = {
    "ssh": ("SSH", "Runs over an SSH connection to a login node"),
    "worker": ("Worker", "A worker on the site runs the work"),
    "tapis": ("Tapis", "Runs through a Tapis tenant such as TACC's"),
    "globus": ("Globus Compute", "Runs on a Globus Compute endpoint"),
    "iri": ("IRI", "Runs through a facility's IRI API"),
    "sky": ("SkyPilot", "Runs on cloud machines SkyPilot launches"),
    "local": ("Local", "Runs on this computer"),
}
# Security is the site's policy; the stored values stay guarded and open.
SECURITY = {
    "guarded": (
        "Secure",
        "Runs only JARVIS packages you approved once on this site; free-form commands are refused.",
    ),
    "open": ("Open", "Allows any code the agent writes"),
}
SECURITY_HELP = (
    "Controls what agents can run on this site. Secure runs only approved JARVIS packages; "
    "Open allows any code."
)
# When relay asks before it submits a job. A threshold is a number of node-hours.
SPEND_HELP = "When to check with you before a job is submitted."
SPEND_ALWAYS = ("Ask every time", "Asks before it submits any job")
SPEND_ABOVE_SUB = "Asks when a job could exceed your node-hour limit"
SPEND_NEVER = (
    "Always allow",
    "Never asks, for unlimited allocations",
)
# Thresholds every Spending picker offers, besides the ones endpoints already use.
SPEND_PRESETS = (10.0, 100.0)
_SPEND_MAX = 20
"""Spending options at most, inside the endpoint table's 24 per column."""
DEFAULTS = {"protocol": "ssh", "security": "guarded", "spend": "always"}

POLICY = Field(
    "policy",
    "Security",
    "choice",
    help=SECURITY_HELP,
    options=tuple(SECURITY),
    labels=tuple(label for label, _ in SECURITY.values()),
    option_subtitles=tuple(desc for _, desc in SECURITY.values()),
)
SPEND = Field(
    "spend",
    "Spending",
    "choice",
    help=SPEND_HELP,
    options=("always", SPEND_ABOVE, "never"),
    labels=(SPEND_ALWAYS[0], "Ask above a limit", SPEND_NEVER[0]),
    option_subtitles=(SPEND_ALWAYS[1], SPEND_ABOVE_SUB, SPEND_NEVER[1]),
)
SPEND_LIMIT_FIELD = Field(
    SPEND_LIMIT,
    "Limit (node-hours)",
    "number",
    help="Asks when a job could use more than this many node-hours (nodes × hours), "
    "or sets no time limit.",
    enabled_when=("spend", SPEND_ABOVE),
)
SKILL = Field("skill", "Skill", "text", help="A skill name, or the path of your own Markdown skill")
NAME = Field("name", "Name", "text")
ADD_FIELDS = (
    Field("id", "Site ID", "text", help="Lowercase letters, digits, - and _", required=True),
    NAME,
    POLICY,
    SPEND,
    SPEND_LIMIT_FIELD,
    SKILL,
)
EDIT_FIELDS = (
    NAME,
    Field("address", "Address", "text"),
    POLICY,
    SPEND,
    SPEND_LIMIT_FIELD,
    SKILL,
    Field("account", "Default account", "text"),
    Field("queue", "Default queue", "text"),
)

_STATUS = {
    "ready": "Ready",
    "needs_sign_in": "Needs a sign-in",
    "unavailable": "Unavailable",
    "reconnecting": "Reconnecting",
    "checking": "Checking",
}
_PROBE = {
    "ready": "Ready",
    "missing_allocation": "Missing an allocation",
    "needs_sign_in": "Needs a sign-in",
    "unreachable": "Unreachable",
    "not_configured": "Not configured",
}
SIGN_IN_STATES = {"signed_in": "Signed in", "signed_out": "Signed out", "expired": "Expired"}


def protocol_name(adapter: str) -> str:
    """Return a protocol's name as a person reads it."""
    return PROTOCOLS.get(adapter, (adapter, ""))[0]


_SCHEDULERS = {"slurm": "Slurm", "pbs": "PBS", "lsf": "LSF", "cobalt": "Cobalt"}


def scheduler_name(scheduler: str | None) -> str | None:
    """Return a scheduler's proper name, or None when the site has none.

    A name relay does not know is shown as the adapter reported it.
    """
    if scheduler is None:
        return None
    return _SCHEDULERS.get(scheduler, scheduler)


# Protocols named with an ordinary word, which the page words in the person's language.
_WORDED_PROTOCOLS = frozenset({"local"})
# The catalog's name for the computer relay runs on (catalog/sites/local.yaml).
LOCAL_SITE_NAME = "This computer"


def protocol_label(adapter: str) -> str:
    """Return a protocol's name in the page's language: "Local" is a word, "SSH" a name."""
    name = protocol_name(adapter)
    return _(name) if adapter in _WORDED_PROTOCOLS else name


def site_label(site: SiteEntry) -> str:
    """Return a site's name in the page's language when it is still the catalog's own."""
    if site.adapter == "local" and site.title == LOCAL_SITE_NAME:
        return _(LOCAL_SITE_NAME)
    return site.title


def protocol_order(names: Iterable[str], first: str = "") -> list[str]:
    """Return protocol names in the page's order: ``first``, the known ones, then the rest."""
    known = list(PROTOCOLS)

    def key(name: str) -> tuple[bool, int, str]:
        return (name != first, known.index(name) if name in known else len(known), name)

    return sorted(set(names), key=key)


def security_name(policy: str) -> str:
    """Return a site policy as the page's Security word."""
    return _(SECURITY.get(policy, (policy.capitalize(), ""))[0])


@dataclass(frozen=True)
class SiteView:
    """What the tab shows for one site, gathered before rendering."""

    site: SiteEntry
    status: dict[str, Any]
    identity: dict[str, Any] | None = None
    probe: dict[str, Any] | None = None
    skill: dict[str, Any] | None = None
    reviewed: int | None = None
    system_id: str | None = None
    has_system_id: bool = False
    host_sign_in: str | None = None
    seen_at: str | None = None
    """When relay's live read of the site found this status."""
    held_signed_in: bool = False
    """Whether an in-memory connection/sign-in is currently held (read without network I/O)."""
    facts: dict[str, Any] | None = None
    """Saved per-site facts snapshot from ``site-facts.json``."""


@dataclass
class TabState:
    """What the tab remembers between reads."""

    notice: str = ""
    editing: set[str] = field(default_factory=set[str])
    confirming: set[str] = field(default_factory=set[str])
    errors: dict[str, dict[str, str]] = field(default_factory=dict[str, dict[str, str]])
    sign_ins: dict[str, str] = field(default_factory=dict[str, str])
    """The sign-in ask Connect offered, by endpoint: its ask id, never its address."""
    links: dict[str, str] = field(default_factory=dict[str, str])
    """Each offered sign-in's page while its ask is still open, from the page's current
    address (:meth:~clio_relay.surface.a2ui.tab.ComputeTab.sign_in_links); never saved."""
    sign_in_status: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    """Live in-process SSH sign-in state and prompt, by endpoint; never saved."""
    testing: str = ""
    """Live add-dialog test progress line resolved from ``add['testing']``."""
    adding: bool = False
    defaults: dict[str, str] = field(default_factory=dict[str, str])
    """The site store's defaults for new endpoints, read on each load and never saved here."""
    pending: dict[str, str] = field(default_factory=dict[str, str])
    """A protocol picked for an endpoint that has no settings for it yet, by endpoint."""
    dialog: str = ""
    """The open modal dialog: ``add``, ``edit:<id>``, ``remove:<id>``, ``skill:<id>``,
    ``graph:<id>`` or ``signin:<id>``."""
    selected: str = ""
    """Site ID open in the right-side details inspector, or empty when closed."""
    edit_advanced: set[str] = field(default_factory=set[str])
    """Site IDs whose collapsed Advanced group is currently expanded in Edit."""
    edit_drafts: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    """In-progress Edit drafts preserved across Advanced toggles and picker changes."""
    add: dict[str, Any] = field(default_factory=dict[str, Any])
    """The add dialog's draft: its tab, what was picked, the values sent, the last test."""
    undo: dict[str, Any] = field(default_factory=dict[str, Any])
    """What the last toast's Undo reverses: an added id, or a removed entry."""
    removed: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    """Endpoints the person removed, newest first: ``{"entry": ..., "at": ...}``."""
    folded: set[str] = field(default_factory=set[str])
    """Page sections the person folded away, such as :data:`SSH_HOSTS_SECTION`."""

    def default(self, column: str) -> str:
        """Return the protocol, security or spend setting a new endpoint starts with."""
        return self.defaults.get(column) or DEFAULTS[column]

    def to_dict(self) -> dict[str, Any]:
        """Return the state as JSON-ready data."""
        return {
            "notice": self.notice,
            "editing": sorted(self.editing),
            "confirming": sorted(self.confirming),
            "errors": self.errors,
            "sign_ins": self.sign_ins,
            "adding": self.adding,
            "pending": self.pending,
            "dialog": self.dialog,
            "selected": self.selected,
            "edit_advanced": sorted(self.edit_advanced),
            "edit_drafts": self.edit_drafts,
            "add": _scrub_add_secrets(self.add),
            "undo": self.undo,
            "removed": self.removed,
            "folded": sorted(self.folded),
        }

    @classmethod
    def from_dict(cls, data: Any) -> TabState:
        """Read a state :meth:`to_dict` wrote; anything unreadable reads as empty."""
        if not isinstance(data, dict):
            return cls()
        raw = cast(dict[str, Any], data)

        def names(key: str) -> set[str]:
            value = raw.get(key)
            items = cast(list[Any], value) if isinstance(value, list) else []
            return {str(item) for item in items}

        def mapping(value: Any) -> dict[str, Any]:
            return cast(dict[str, Any], value) if isinstance(value, dict) else {}

        return cls(
            notice=str(raw.get("notice") or ""),
            editing=names("editing"),
            confirming=names("confirming"),
            errors={
                str(key): {str(k): str(v) for k, v in mapping(value).items()}
                for key, value in mapping(raw.get("errors")).items()
            },
            sign_ins={str(k): str(v) for k, v in mapping(raw.get("sign_ins")).items()},
            adding=raw.get("adding") is True,
            pending={str(k): str(v) for k, v in mapping(raw.get("pending")).items()},
            dialog=str(raw.get("dialog") or ""),
            selected=str(raw.get("selected") or ""),
            edit_advanced=names("edit_advanced"),
            edit_drafts={
                str(k): mapping(v)
                for k, v in mapping(raw.get("edit_drafts")).items()
                if isinstance(v, dict)
            },
            add=mapping(raw.get("add")),
            undo=mapping(raw.get("undo")),
            removed=[
                mapping(item)
                for item in cast(list[Any], raw.get("removed") or [])
                if isinstance(item, dict)
            ][:REMOVED_KEPT]
            if isinstance(raw.get("removed"), list)
            else [],
            folded=names("folded"),
        )

    def forget(self, site_id: str) -> None:
        """Drop everything the tab holds for a site."""
        self.editing.discard(site_id)
        self.confirming.discard(site_id)
        self.errors.pop(site_id, None)
        self.sign_ins.pop(site_id, None)
        self.links.pop(site_id, None)
        self.sign_in_status.pop(site_id, None)
        self.pending.pop(site_id, None)
        self.edit_advanced.discard(site_id)
        self.edit_drafts.pop(site_id, None)
        if self.selected == site_id:
            self.selected = ""
        if self.dialog in (
            EDIT_DIALOG + site_id,
            SIGN_IN_DIALOG + site_id,
            REMOVE_DIALOG + site_id,
            DETAIL_DIALOG + site_id,
            SKILL_DIALOG + site_id,
            GRAPH_DIALOG + site_id,
        ):
            self.dialog = ""


def scrub_draft_secrets(draft: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of an add-dialog draft without write-only secrets such as frps tokens."""
    config = draft.get("config")
    if not isinstance(config, dict):
        return draft
    worker = cast(dict[str, Any], config).get("worker")
    if not isinstance(worker, dict):
        return draft
    rendezvous = cast(dict[str, Any], worker).get("rendezvous")
    if not isinstance(rendezvous, dict) or "token" not in rendezvous:
        return draft
    clean_rendezvous = {k: v for k, v in cast(dict[str, Any], rendezvous).items() if k != "token"}
    clean_worker = {**cast(dict[str, Any], worker), "rendezvous": clean_rendezvous}
    clean_config = {**cast(dict[str, Any], config), "worker": clean_worker}
    return {**draft, "config": clean_config}


def _scrub_add_secrets(add: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of the add-dialog state without write-only secrets such as frps tokens."""
    draft = add.get("draft")
    if not isinstance(draft, dict):
        return add
    clean = scrub_draft_secrets(cast(dict[str, Any], draft))
    return add if clean is draft else {**add, "draft": clean}


# Text


def spend_text(ask: SpendAsk) -> str:
    """Return a spend setting as the page's Spending words."""
    if ask == "always":
        return _(SPEND_ALWAYS[0])
    if ask == "never":
        return _(SPEND_NEVER[0])
    return _("Ask above {limit} node-hours", limit=f"{ask:g}")


def spend_sentence(ask: SpendAsk) -> str:
    """Return what a site does before it spends, as the rest of a sentence about the site."""
    if ask == "always":
        return _("asks before every job")
    if ask == "never":
        return _("submits jobs without asking")
    return _("asks before a job that may use more than {limit} node-hours", limit=f"{ask:g}")


def spend_options(used: Iterable[str | float]) -> list[dict[str, str]]:
    """Return the Spending choices: ask every time, each threshold, then always allow.

    The thresholds are the presets and those in ``used``, the settings endpoints
    and the defaults already have, so every current setting is a choice.
    """
    in_use = {ask for ask in used if not isinstance(ask, str)}
    thresholds = sorted(in_use | set(SPEND_PRESETS))
    if len(thresholds) > _SPEND_MAX - 2:
        thresholds = sorted(in_use)[: _SPEND_MAX - 2]
    options = [
        {
            "value": "always",
            "label": _(SPEND_ALWAYS[0]),
            "description": _(SPEND_ALWAYS[1]),
            "icon": "notifications",
            "tone": "positive",
        }
    ]
    options += [
        {
            "value": spend_value(limit),
            "label": _("Ask above {limit}", limit=f"{limit:g}"),
            "description": _("Over {limit} node-hours, or no walltime", limit=f"{limit:g}"),
            "icon": "payment",
            "tone": "neutral",
        }
        for limit in thresholds
    ]
    options.append(
        {
            "value": "never",
            "label": _(SPEND_NEVER[0]),
            "description": _(SPEND_NEVER[1]),
            "icon": "notificationsOff",
            "tone": "warning",
        }
    )
    return options


def defaults_state(defaults: NewSiteDefaults) -> dict[str, str]:
    """Return the site store's defaults for new endpoints as the page's column values."""
    return {
        "protocol": defaults.adapter,
        "security": defaults.policy,
        "spend": spend_value(defaults.spend),
    }


def spend_draft(ask: SpendAsk) -> dict[str, Any]:
    """Return a spend setting as the form's choice and limit."""
    if isinstance(ask, str):
        return {"spend": ask, SPEND_LIMIT: None}
    return {"spend": SPEND_ABOVE, SPEND_LIMIT: f"{ask:g}"}


def duration_text(value: timedelta) -> str:
    minutes = value.total_seconds() / 60
    return f"{minutes / 60:g} h" if minutes >= 60 and minutes % 60 == 0 else f"{minutes:g} min"


def probe_text(state: str) -> str:
    """Return a probe state as a person reads it."""
    return _PROBE.get(state, state)


def status_text(view: SiteView) -> str:
    state = str(view.status.get("state", ""))
    shown = _STATUS.get(state, state)
    if state == "needs_sign_in" and view.status.get("provider"):
        return sign_in_text(str(view.status["provider"]))
    return shown


def last_known_note(view: SiteView) -> str | None:
    """Say a stored status is last known while CLIO reads the site, or ``None``."""
    last = view.status.get("last_state")
    if not last:
        return None
    word = _(_STATUS.get(str(last), str(last))).lower()
    seen_at = view.status.get("seen_at")
    if not seen_at:
        return _("Last known: {state}, from the last check. Checking it now", state=word)
    return _(
        "Last known: {state}, as of {time}. Checking it now",
        state=word,
        time=when(seen_at),
    )


def is_config_error(view: SiteView) -> bool:
    """Whether ``view`` is unavailable because of missing or invalid site settings."""
    if str(view.status.get("state") or "") != "unavailable":
        return False
    detail = str(view.status.get("detail") or "").lower()
    return any(
        marker in detail
        for marker in (
            "unusable settings",
            "config is not valid",
            "field required",
            "not_configured",
        )
    )


def effective_status_key(view: SiteView) -> str:
    """Return one consistent status key derived from status and saved test evidence."""
    raw = str(view.status.get("state") or "checking")
    if raw != "ready":
        return raw
    if view.site.adapter == "local" or view.held_signed_in or view.probe:
        return "ready"
    facts = view.facts if isinstance(view.facts, dict) else {}
    if facts.get("tested_at"):
        return "ready"
    return "not_tested"


def needs_sign_in(view: SiteView) -> bool:
    """Whether the site needs a sign-in, now or as relay last knew it."""
    return "needs_sign_in" in (view.status.get("state"), view.status.get("last_state"))


def can_connect(view: SiteView) -> bool:
    """Whether the site offers a Connect action without requiring a failed test first."""
    if is_config_error(view):
        return False
    signed_out = view.identity is not None and view.identity.get("state") != "signed_in"
    if needs_sign_in(view) or signed_out:
        return True
    if view.site.adapter in ("worker", "globus", "tapis", "iri", "sky"):
        return True
    return view.site.adapter == "ssh" and bool(view.site.config.get("interactive_sign_in"))


def sign_in_text(provider: str) -> str:
    """Return what a site that needs ``provider``'s sign-in shows: "Needs an ssh sign-in"."""
    return f"Needs {with_article(provider)} sign-in"


def summary(views: list[SiteView], notice: str = "") -> str:
    """Return the page as text, for a client that renders no A2UI and for every result."""
    lines = [notice] if notice else []
    if not views:
        lines.append("No sites yet.")
    for view in views:
        site = view.site
        line = f"{site.title} ({site.id}) uses {protocol_name(site.adapter)}"
        if site.alternatives:
            line += f", or {', '.join(protocol_name(name) for name in site.alternatives)}"
        line += f". Security is {security_name(site.policy)}."
        line += f" It {spend_sentence(site.spend.ask)}. {status_text(view)}."
        if note := last_known_note(view):
            line += f" {note}."
        if view.probe:
            found = _PROBE.get(str(view.probe.get("state", "")), "unknown")
            line += f" The last probe found it {found.lower()}."
        lines.append(line)
    return "\n".join(lines)


# The sites surface
