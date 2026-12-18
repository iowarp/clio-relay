"""Forms generated from an adapter's ``Config`` JSON Schema (RL32).

Each property becomes one field of a component CLIO already renders:

* a string is a short text field, a number a number field;
* a boolean is a check box, an enum a single choice;
* a list of strings is a long text field with one item per line;
* anything else (a mapping, a nested model) is a long text field of YAML.

Drafts live in the surface's data model as strings, booleans and lists, which
is what those components bind to. :func:`parse` turns a draft back into the
mapping the adapter's ``Config`` validates.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal, cast

import yaml

from clio_relay.adapters.base import ASKED_WHEN_ADDED, SHOWN_WHEN_KEY
from clio_relay.surface.a2ui.components import PICKER, Tree, bound
from clio_relay.surface.a2ui.i18n import _


def _first(raw: Any) -> str:
    if isinstance(raw, list):
        items = cast(list[Any], raw)
        return str(items[0]) if items and items[0] not in (None, "") else ""
    return "" if raw in (None, "") else str(raw)


FORM_ERROR = ""
"""The error key for a message about the whole form, not one field."""

Kind = Literal["text", "secret", "number", "integer", "bool", "choice", "lines", "yaml", "group"]

_WORDS = {
    "api": "API",
    "cpus": "CPUs",
    "gpus": "GPUs",
    "id": "ID",
    "ids": "IDs",
    "iri": "IRI",
    "oauth": "OAuth",
    "pki": "PKI",
    "scp": "scp",
    "ssh": "SSH",
    "tms": "TMS",
    "url": "URL",
    "urls": "URLs",
}


# Labels a property name can't give. Globus's ``endpoint`` would read as the page's own
# "Endpoint", so it names the Globus Compute endpoint it is.
_LABELS = {
    ("globus", "endpoint"): "Globus Compute endpoint UUID",
    ("globus", "collection"): "Globus collection ID",
    ("ssh", "ssh_profile"): "SSH host",
    ("ssh", "identity_file"): "SSH key file",
    ("ssh", "askpass"): "Askpass program",
    ("tapis", "tenant_id"): "Tapis tenant",
    ("tapis", "base_url"): "Tenant URL",
    ("iri", "base_url"): "Facility API URL",
    ("iri", "resource_id"): "Resource ID",
    ("worker", "ssh_profile"): "SSH host",
    ("worker", "link_mode"): "Connection method",
    ("worker", "rendezvous"): "Relay server",
    ("worker", "relay_wheel"): "Worker wheel",
    ("worker", "relay_requirement"): "Worker package",
}
_OPTION_LABELS: dict[tuple[str, str], dict[str, str]] = {
    ("worker", "link_mode"): {
        "ssh": "SSH tunnel",
        "stcp": "Relay server (stcp)",
        "xtcp": "Direct with relay fallback (xtcp)",
    },
}
_OPTION_SUBTITLES: dict[tuple[str, str], dict[str, str]] = {
    ("worker", "link_mode"): {
        "ssh": "Connects over your SSH login; no relay server needed",
        "stcp": "Routes traffic through a relay server when direct SSH is blocked",
        "xtcp": "Tries a direct connection first, falling back to the relay server",
    },
}
_HOST_HELP = "An alias from ~/.ssh/config or a hostname such as user@login.cluster.edu"
_HELP = {
    ("ssh", "ssh_profile"): _HOST_HELP,
    (
        "ssh",
        "identity_file",
    ): "Optional. Leave blank to use ~/.ssh/config IdentityFile or your SSH agent.",
    ("ssh", "askpass"): "Optional program that answers key passphrases or interactive prompts.",
    ("worker", "ssh_profile"): _HOST_HELP,
    ("globus", "endpoint"): "UUID of the Globus Compute endpoint for this site.",
    (
        "globus",
        "collection",
    ): "Optional Globus collection UUID when the site transfers files via Globus.",
    ("tapis", "tenant_id"): "Short Tapis tenant name such as tacc.",
    ("tapis", "base_url"): "Base URL of the Tapis tenant API.",
    ("iri", "base_url"): "Base URL of the facility's IRI API.",
    ("iri", "resource_id"): "Resource identifier on the IRI facility.",
}
_PLACEHOLDERS = {
    ("ssh", "ssh_profile"): "login.cluster.edu or user@host",
    ("ssh", "identity_file"): "~/.ssh/id_ed25519",
    ("globus", "endpoint"): "00000000-0000-0000-0000-000000000000",
    ("tapis", "tenant_id"): "tacc",
    ("iri", "base_url"): "https://api.facility.org/iri/v1",
}
# Fields managed automatically or through a dedicated picker (never shown as raw config fields):
# - interactive_sign_in is detected during Test, never chosen by the person.
# - account is edited through the unified Allocation picker on Save and Edit.
_HIDDEN_FIELDS = frozenset({("ssh", "interactive_sign_in"), ("ssh", "account")})


def humanize(key: str) -> str:
    """Return a field label for a property name.

    ``connect_timeout_s`` becomes ``Connect timeout (seconds)``.
    """
    seconds = key.endswith("_s")
    words = (key[:-2] if seconds else key).split("_")
    shown = [_WORDS.get(word, word) for word in words if word]
    if shown and shown[0] == shown[0].lower():
        shown[0] = shown[0][:1].upper() + shown[0][1:]
    label = " ".join(shown)
    return f"{label} (seconds)" if seconds else label


@dataclass(frozen=True)
class Field:
    """One generated form field."""

    key: str
    label: str
    kind: Kind
    help: str | None = None
    placeholder: str | None = None
    required: bool = False
    options: tuple[str, ...] = ()
    labels: tuple[str, ...] = ()
    option_subtitles: tuple[str, ...] = ()
    default: Any = None
    # An optional setting the add dialog asks for too (``ASK_WHEN_ADDED``).
    asked: bool = False
    # A sibling choice and the value it must hold for this field to apply; until then a
    # reader that knows ``enabled`` (schemas 0.9.1) shows the field shaded.
    enabled_when: tuple[str, str] | None = None
    # A sibling choice and the values for which this field or group is shown at all.
    shown_when: tuple[str, tuple[str, ...]] | None = None
    children: tuple[Field, ...] = ()

    def option_labels(self) -> list[dict[str, str]]:
        """Return the choice's options as ChoicePicker options."""
        shown = self.labels or self.options
        return [
            {
                "label": _(label),
                "value": value,
                **(
                    {"description": _(self.option_subtitles[index])}
                    if index < len(self.option_subtitles) and self.option_subtitles[index]
                    else {}
                ),
            }
            for index, (label, value) in enumerate(zip(shown, self.options, strict=True))
        ]

    def picker_items(self) -> list[dict[str, str]]:
        """Return the choice's options as ``clio.picker.v1`` items."""
        shown = self.labels or self.options
        return [
            {
                "value": value,
                "title": _(label),
                **(
                    {"subtitle": _(self.option_subtitles[index])}
                    if index < len(self.option_subtitles) and self.option_subtitles[index]
                    else {}
                ),
            }
            for index, (label, value) in enumerate(zip(shown, self.options, strict=True))
        ]


@dataclass(frozen=True)
class Form:
    """The fields of one adapter's ``Config``."""

    adapter: str
    fields: tuple[Field, ...] = field(default_factory=tuple[Field, ...])
    # Offered for a new site or a new way to reach one. A test-only adapter is not.
    listed: bool = True


def _resolve(schema: dict[str, Any], defs: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Return the property's own schema, following ``$ref``, and whether null is allowed."""
    nullable = False
    branches = schema.get("anyOf") or schema.get("oneOf")
    if isinstance(branches, list):
        kept = [
            cast(dict[str, Any], item)
            for item in cast(list[Any], branches)
            if isinstance(item, dict) and cast(dict[str, Any], item).get("type") != "null"
        ]
        nullable = len(kept) < len(cast(list[Any], branches))
        schema = {**schema, **kept[0]} if len(kept) == 1 else {**schema, "type": "object"}
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        schema = {**defs.get(ref.removeprefix("#/$defs/"), {}), **schema}
        schema.pop("$ref", None)
    return schema, nullable


_A2UI_FORBIDDEN_KEYS = frozenset(
    {
        "css",
        "style",
        "styles",
        "html",
        "rawHtml",
        "dangerouslySetInnerHTML",
        "srcdoc",
        "script",
        "imports",
        "command",
        "commands",
        "eventHandlers",
        "onClick",
        "onChange",
    }
)


def _kind(schema: dict[str, Any]) -> Kind:
    if isinstance(schema.get("enum"), list):
        return "choice"
    kind = schema.get("type")
    if kind == "boolean":
        return "bool"
    if kind == "integer":
        return "integer"
    if kind == "number":
        return "number"
    if kind == "string":
        if schema.get("format") == "password" or schema.get("writeOnly") is True:
            return "secret"
        return "text"
    if kind == "array":
        items = schema.get("items")
        if isinstance(items, dict) and cast(dict[str, Any], items).get("type") == "string":
            return "lines"
    props = schema.get("properties")
    if (
        kind == "object"
        and isinstance(props, dict)
        and schema.get("additionalProperties") is False
        and not (_A2UI_FORBIDDEN_KEYS & set(cast(dict[str, Any], props)))
    ):
        return "group"
    return "yaml"


def _fields_from(
    adapter: str,
    properties: dict[str, Any],
    required: set[str],
    defs: dict[str, Any],
) -> tuple[Field, ...]:
    fields: list[Field] = []
    for key, raw in properties.items():
        if (adapter, key) in _HIDDEN_FIELDS:
            continue
        own, _nullable = _resolve(cast(dict[str, Any], raw), defs)
        kind = _kind(own)
        options = tuple(str(item) for item in cast(list[Any], own.get("enum") or []))
        children: tuple[Field, ...] = ()
        if kind == "group":
            sub_props = cast(dict[str, Any], own.get("properties") or {})
            sub_req = set(cast(list[str], own.get("required") or []))
            children = _fields_from(adapter, sub_props, sub_req, defs)
        raw_shown = own.get(SHOWN_WHEN_KEY)
        shown_rule: tuple[str, tuple[str, ...]] | None = None
        if isinstance(raw_shown, dict):
            shown_map = cast(dict[str, Any], raw_shown)
            dep = shown_map.get("field")
            allowed = shown_map.get("in")
            if isinstance(dep, str) and isinstance(allowed, list) and allowed:
                shown_rule = (dep, tuple(str(item) for item in cast(list[Any], allowed)))
        opt_labels = _OPTION_LABELS.get((adapter, key))
        labels = tuple(opt_labels.get(opt, opt) for opt in options) if opt_labels else ()
        opt_subs = _OPTION_SUBTITLES.get((adapter, key))
        option_subtitles = tuple(opt_subs.get(opt, "") for opt in options) if opt_subs else ()
        fields.append(
            Field(
                key=key,
                label=_LABELS.get((adapter, key)) or humanize(key),
                kind=kind,
                help=_HELP.get((adapter, key)) or cast(str | None, own.get("description")),
                placeholder=_PLACEHOLDERS.get((adapter, key)),
                required=key in required,
                options=options,
                labels=labels,
                option_subtitles=option_subtitles,
                default=own.get("default"),
                asked=own.get(ASKED_WHEN_ADDED) is True,
                shown_when=shown_rule,
                children=children,
            )
        )
    return tuple(fields)


def _drivers(fields: tuple[Field, ...]) -> set[str]:
    """Return sibling choice keys that control another field's ``shown_when``."""
    return {item.shown_when[0] for item in fields if item.shown_when}


def _is_shown(item: Field, fields: tuple[Field, ...], values: dict[str, Any] | None) -> bool:
    if item.shown_when is None:
        return True
    dep, allowed = item.shown_when
    raw = values.get(dep) if values is not None else None
    current = _first(raw)
    if not current:
        driver = next((entry for entry in fields if entry.key == dep), None)
        current = str(driver.default) if driver is not None and driver.default is not None else ""
    return current in allowed


def form(adapter: str, schema: dict[str, Any], *, listed: bool = True) -> Form:
    """Return the form for an adapter's ``Config`` schema."""
    defs = cast(dict[str, Any], schema.get("$defs") or {})
    required = set(cast(list[str], schema.get("required") or []))
    properties = cast(dict[str, Any], schema.get("properties") or {})
    return Form(
        adapter=adapter,
        fields=_fields_from(adapter, properties, required, defs),
        listed=listed,
    )


def draft_value(item: Field, value: Any, *, picker: bool = False) -> Any:
    """Return what the field's component binds to for ``value`` (or its default when None)."""
    if item.kind == "secret":
        return ""
    if item.kind == "group":
        mapping = cast(dict[str, Any], value) if isinstance(value, dict) else {}
        return {child.key: draft_value(child, mapping.get(child.key)) for child in item.children}
    current = item.default if value is None else value
    if item.kind == "bool":
        return bool(current)
    if item.kind == "choice":
        if picker:
            return _first(current)
        if isinstance(current, list):
            # A draft the client sent back is already the picker's list.
            return [str(value) for value in cast(list[Any], current) if value not in (None, "")]
        return [str(current)] if current is not None else []
    if current is None:
        return ""
    if item.kind == "lines" and isinstance(current, list):
        return "\n".join(str(line) for line in cast(list[Any], current))
    if item.kind == "yaml":
        if isinstance(current, str):
            # A draft the client sent back is already the person's text.
            return current
        return yaml.safe_dump(current, sort_keys=False).strip() if current else ""
    return str(current)


def draft(
    fields: tuple[Field, ...], values: dict[str, Any], *, pickers: bool = False
) -> dict[str, Any]:
    """Return a data-model draft for ``fields``, from saved ``values`` and the defaults."""
    drivers: set[str] = _drivers(fields) if pickers else set()
    return {
        item.key: draft_value(item, values.get(item.key), picker=item.key in drivers)
        for item in fields
    }


class FormError(ValueError):
    """A draft value that is not what its field takes."""

    def __init__(self, key: str, message: str) -> None:
        super().__init__(message)
        self.key = key


def parse_value(item: Field, raw: Any) -> Any:
    """Return the value one draft value stands for, or None when it is empty."""
    if item.kind == "group":
        if isinstance(raw, str):
            if not raw.strip():
                return None
            try:
                return yaml.safe_load(raw)
            except yaml.YAMLError:
                raise FormError(item.key, "Enter YAML") from None
        if not isinstance(raw, dict):
            return None
        sub = cast(dict[str, Any], raw)
        parsed_group: dict[str, Any] = {}
        for child in item.children:
            if child.key not in sub:
                continue
            try:
                value = parse_value(child, sub[child.key])
            except FormError as exc:
                raise FormError(f"{item.key}.{exc.key}", str(exc)) from None
            if value is None or value == child.default:
                continue
            parsed_group[child.key] = value
        return parsed_group or None
    if item.kind == "bool":
        return bool(raw)
    if item.kind == "choice":
        chosen = cast(list[Any], raw) if isinstance(raw, list) else [raw]
        picked = [str(value) for value in chosen if value not in (None, "")]
        return picked[0] if picked else None
    text = "" if raw is None else str(raw)
    if item.kind == "lines":
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        return lines or None
    if not text.strip():
        return None
    if item.kind in ("text", "secret"):
        return text.strip()
    if item.kind in ("number", "integer"):
        try:
            number = float(text.strip())
        except ValueError:
            raise FormError(item.key, "Enter a number") from None
        if item.kind == "integer":
            if not number.is_integer():
                raise FormError(item.key, "Enter a whole number")
            return int(number)
        return int(number) if number.is_integer() else number
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        raise FormError(item.key, "Enter YAML") from None


def parse(fields: tuple[Field, ...], values: dict[str, Any]) -> dict[str, Any]:
    """Return the config a draft describes. A value equal to its default is left out."""
    config: dict[str, Any] = {}
    for item in fields:
        if item.key not in values:
            continue
        if not _is_shown(item, fields, values):
            continue
        value = parse_value(item, values[item.key])
        if value is None or value == item.default:
            continue
        config[item.key] = value
    return config


# Components for a form's fields


def _segment(key: str) -> str:
    return key.replace("~", "~0").replace("/", "~1")


def valid_path(form_path: str, key: str) -> str:
    """Return where a form keeps whether the field under error ``key`` is valid."""
    return f"{form_path}/valid/{_segment(key)}"


def valid_map(errors: dict[str, str], prefixes: tuple[str, ...]) -> dict[str, bool]:
    """Return a form's ``valid`` data: false for each field with an error under ``prefixes``."""
    return {key: False for key in errors if key and key.startswith(prefixes)}


def _exactly(text: str) -> str:
    """Return a regex that matches only ``text``, valid with or without the u flag.

    Both catalogs lack an equals function, so a field's "still holds this" test is a regex.
    """
    escaped = "".join(f"\\{c}" if c in "^$\\.*+?()[]{}|/" else c for c in text)
    return f"^{escaped}$"


def error_checks(
    error: str | None,
    check_path: str | None,
    value_path: str | None = None,
    shown: str | None = None,
) -> dict[str, Any]:
    """Return a component's `checks`: one bound to `check_path` when there is an error.

    With ``value_path`` and the ``shown`` text the field held when the error was found,
    the error clears as soon as the person changes the field, before relay checks it again.
    """
    if not error or check_path is None:
        return {}
    condition: dict[str, Any] = bound(check_path)
    if value_path is not None and shown is not None:
        condition = {
            "call": "or",
            "args": {
                "values": [
                    condition,
                    {
                        "call": "not",
                        "args": {
                            "value": {
                                "call": "regex",
                                "args": {"value": bound(value_path), "pattern": _exactly(shown)},
                                "returnType": "boolean",
                            }
                        },
                        "returnType": "boolean",
                    },
                ]
            },
            "returnType": "boolean",
        }
    return {"checks": [{"condition": condition, "message": error}]}


def field_components(
    tree: Tree,
    base: str,
    item: Field,
    path: str,
    error: str | None,
    check_path: str | None = None,
    rich: bool = False,
    shown: Any = None,
    on_pick: dict[str, Any] | None = None,
) -> list[str]:
    """Add one form field, its help and its error, and return their ids.

    Each field shows its own error, through a check bound to ``check_path``
    that the form's data sets false. Without a ``check_path`` the error is a caption.
    A text field's error also clears once it no longer holds ``shown``, the text it
    was rendered with.
    ``rich`` is a reader on schemas 0.9.1 or later, which knows a TextField's ``enabled``.
    """
    label = _("{label} (required)", label=_(item.label)) if item.required else _(item.label)
    value = bound(path)
    texts = item.kind not in ("bool", "choice")
    checks = error_checks(
        error, check_path, path if texts else None, shown if isinstance(shown, str) else None
    )
    enabled: dict[str, Any] = {}
    if rich and item.enabled_when and item.kind not in ("bool", "choice"):
        other, wanted = item.enabled_when
        enabled["enabled"] = {
            "call": "includes",
            "args": {"value": bound(f"{path.rpartition('/')[0]}/{other}"), "item": wanted},
            "returnType": "boolean",
        }
    help_prop = {"help": _(item.help)} if (rich and item.help) else {}
    placeholder_prop = {"placeholder": _(item.placeholder)} if (rich and item.placeholder) else {}
    if item.kind == "bool":
        ids = [tree.add(base, "CheckBox", label=label, value=value, **checks)]
    elif item.kind == "choice" and on_pick is not None:
        ids = [
            tree.add(
                base,
                PICKER,
                label=label,
                variant="select",
                items=item.picker_items(),
                value=value,
                onPick=on_pick,
                **help_prop,
                **({"error": error} if error else {}),
            )
        ]
    elif item.kind == "choice":
        ids = [
            tree.add(
                base,
                "ChoicePicker",
                label=label,
                options=item.option_labels(),
                value=value,
                variant="mutuallyExclusive",
                displayStyle="chips",
                **help_prop,
                **checks,
            )
        ]
    else:
        variant = {
            "secret": "obscured",
            "number": "number",
            "integer": "number",
            "lines": "longText",
            "yaml": "longText",
        }.get(item.kind, "shortText")
        ids = [
            tree.add(
                base,
                "TextField",
                label=label,
                value=value,
                variant=variant,
                **help_prop,
                **placeholder_prop,
                **checks,
                **enabled,
            )
        ]
    if error and not checks and not (item.kind == "choice" and on_pick is not None):
        ids.append(tree.text(f"{base}-error", error, "caption"))
    if item.help and (not rich or item.kind == "bool"):
        ids.append(tree.text(f"{base}-help", _(item.help), "caption"))
    return ids


def field_rows(
    tree: Tree,
    base: str,
    fields: tuple[Field, ...],
    path: str,
    errors: dict[str, str],
    prefix: str,
    form_path: str,
    rich: bool = False,
    values: dict[str, Any] | None = None,
    on_pick: Callable[[str], dict[str, Any]] | None = None,
) -> list[str]:
    """Add a form's fields, with ``values`` the draft they show (see ``field_components``)."""
    drivers: set[str] = _drivers(fields) if on_pick is not None else set()
    ids: list[str] = []
    for item in fields:
        if on_pick is not None and not _is_shown(item, fields, values):
            continue
        key = prefix + item.key
        shown = values.get(item.key) if values is not None else None
        if item.kind == "group":
            ids.append(tree.text(f"{base}-g-{item.key}-title", _(item.label), "h5"))
            if item.help:
                ids.append(tree.text(f"{base}-g-{item.key}-help", _(item.help), "caption"))
            if errors.get(key):
                ids.append(tree.text(f"{base}-g-{item.key}-error", errors[key], "caption"))
            ids += field_rows(
                tree,
                f"{base}-g-{item.key}",
                item.children,
                f"{path}/{item.key}",
                errors,
                f"{key}.",
                form_path,
                rich,
                cast(dict[str, Any], shown) if isinstance(shown, dict) else None,
            )
            continue
        ids += field_components(
            tree,
            f"{base}-f-{item.key}",
            item,
            f"{path}/{item.key}",
            errors.get(key),
            valid_path(form_path, key),
            rich,
            shown,
            on_pick=on_pick(item.key) if (on_pick is not None and item.key in drivers) else None,
        )
    return ids


def form_error(tree: Tree, base: str, errors: dict[str, str]) -> list[str]:
    message = errors.get(FORM_ERROR)
    return [tree.text(f"{base}-error", message, "caption")] if message else []
