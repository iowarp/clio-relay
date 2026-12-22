"""What a client says about A2UI, and how relay wraps A2UI messages (HS1, HS2).

A client declares A2UI with the ``org.a2ui/a2ui`` extension. At ``2026-07-28``
the declaration travels in each request's ``_meta``; at ``2025-11-25`` it is in
the session's capabilities. Its settings name the protocol versions and, per
version, the catalog ids the client renders. Relay sends A2UI only to a client
that renders relay's catalog or the Basic catalog it is built from.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, cast

import mcp_types
from fastmcp import Context

EXTENSION_ID = "org.a2ui/a2ui"
MIME_TYPE = "application/a2ui+json"
RELAY_CATALOG_ID = "https://iowarp.ai/a2ui/catalogs/clio-relay-compute/v1"
BASIC_CATALOG_ID = "https://a2ui.org/specification/v0_9/catalogs/basic/catalog.json"
VERSIONS = ("v0.9.1", "v0.9")

Message = dict[str, Any]


@dataclass(frozen=True)
class A2UIClient:
    """The A2UI a client renders: the message version and the catalog relay uses.

    ``schemas`` is the clio-schemas release the client validates components with,
    when it names one. Its schemas refuse properties they do not define.
    """

    version: str
    catalog_id: str
    schemas: str = ""

    def knows(self, release: str) -> bool:
        """Return whether the client's schemas are ``release`` or newer."""
        return _release(self.schemas) >= _release(release)


TABLE_PICKER = "0.9.1"
"""The clio-schemas release with the picker table, its groups and TextField ``enabled``."""
COMPUTE_REDESIGN = "0.9.12"
"""The clio-schemas release with step-list, markdown, fact-groups and extended Compute props."""


def _release(text: str) -> tuple[int, ...]:
    parts: list[int] = []
    for part in text.strip().split(".")[:3]:
        digits = "".join(char for char in part if char.isdigit())
        if not digits or digits != part:
            break
        parts.append(int(digits))
    return tuple(parts)


def _settings(ctx: Context) -> dict[str, Any] | None:
    try:
        found = ctx.client_extension_settings(EXTENSION_ID)
    except (AttributeError, RuntimeError):
        found = None
    if found is not None:
        return dict(found)
    try:
        capabilities = ctx.session.client_capabilities
    except (AttributeError, RuntimeError):
        return None
    extensions: Any = getattr(capabilities, "extensions", None) if capabilities else None
    if not isinstance(extensions, dict):
        return None
    legacy: Any = cast(dict[str, Any], extensions).get(EXTENSION_ID)
    return cast(dict[str, Any], legacy) if isinstance(legacy, dict) else None


def _strings(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item) for item in value if isinstance(item, str)]  # pyright: ignore[reportUnknownVariableType]


def request_locale(ctx: Context | None) -> str | None:
    """Return the language the host sent with this request, if any (see :mod:`.i18n`)."""
    if ctx is None:
        return None
    try:
        meta: Any = ctx.request_context.meta if ctx.request_context else None
    except (AttributeError, RuntimeError, LookupError):
        return None
    return meta_locale(meta)


def meta_locale(meta: Any) -> str | None:
    """Return the language a request's ``_meta`` carries, if any.

    The low-level task handlers (``tasks/get``) hold the request's ``_meta``
    directly rather than through a :class:`fastmcp.Context`.
    """
    from clio_relay.surface.a2ui.i18n import LOCALE_META

    if meta is None:
        return None
    if isinstance(meta, dict):
        found: Any = cast(dict[str, Any], meta).get(LOCALE_META)
    else:
        extra: Any = getattr(meta, "model_extra", None) or {}
        found = cast(dict[str, Any], extra).get(LOCALE_META) if isinstance(extra, dict) else None
        if found is None:
            found = getattr(meta, LOCALE_META, None)
    return found if isinstance(found, str) and found.strip() else None


def a2ui_client(ctx: Context | None) -> A2UIClient | None:
    """Return what the requesting client renders, or None when it renders no A2UI relay sends."""
    if ctx is None:
        return None
    settings = _settings(ctx)
    if settings is None:
        return None
    offered = _strings(settings.get("versions")) or list(VERSIONS)
    capabilities: Any = settings.get("clientCapabilities") or {}
    if not isinstance(capabilities, dict):
        capabilities = {}
    per_versions = cast(dict[str, Any], capabilities)
    schemas: Any = settings.get("clioSchemas")
    named = schemas if isinstance(schemas, str) else ""
    for version in VERSIONS:
        if version not in offered:
            continue
        per_version: Any = per_versions.get(version)
        catalogs = _strings(
            cast(dict[str, Any], per_version).get("supportedCatalogIds")
            if isinstance(per_version, dict)
            else None
        )
        for catalog_id in (RELAY_CATALOG_ID, BASIC_CATALOG_ID):
            if catalog_id in catalogs:
                return A2UIClient(version=version, catalog_id=catalog_id, schemas=named)
    return None


def embedded(uri: str, messages: list[Message]) -> mcp_types.EmbeddedResource:
    """Wrap A2UI messages as the embedded resource a tool result carries (HS1)."""
    return mcp_types.EmbeddedResource(
        type="resource",
        resource=mcp_types.TextResourceContents(
            uri=uri, mime_type=MIME_TYPE, text=json.dumps(messages)
        ),
    )


def create(
    client: A2UIClient, surface_id: str, components: list[dict[str, Any]], data: dict[str, Any]
) -> list[Message]:
    """Return the messages that create a surface (a tab read)."""
    return [
        {
            "version": client.version,
            "createSurface": {"surfaceId": surface_id, "catalogId": client.catalog_id},
        },
        *update(client, surface_id, components, data),
    ]


def update(
    client: A2UIClient,
    surface_id: str,
    components: list[dict[str, Any]],
    data: dict[str, Any] | None,
) -> list[Message]:
    """Return the messages that redraw a surface CLIO already holds (a tool result).

    ``data`` None keeps the person's drafts as they are.
    """
    messages: list[Message] = [
        {
            "version": client.version,
            "updateComponents": {"surfaceId": surface_id, "components": components},
        }
    ]
    if data is not None:
        messages.append(
            {
                "version": client.version,
                "updateDataModel": {"surfaceId": surface_id, "path": "/", "value": data},
            }
        )
    return messages


def downgrade_v0911(components: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Strip 0.9.12-only components and properties for clients on clio-schemas < 0.9.12.

    Strict clio-schemas validators reject unknown properties or component types.
    Clients advertising ``clioSchemas >= 0.9.12`` receive the full tree untouched.
    """
    out: list[dict[str, Any]] = []
    extra: list[dict[str, Any]] = []
    for raw in components:
        comp = dict(raw)
        kind = str(comp.get("component") or "")
        cid = str(comp.get("id") or "")
        if kind == "clio.step-list.v1":
            child_ids: list[str] = []
            if comp.get("title"):
                tid = f"{cid}-t"
                extra.append(
                    {"id": tid, "component": "Text", "text": str(comp["title"]), "variant": "h5"}
                )
                child_ids.append(tid)
            for idx, step in enumerate(cast(list[dict[str, Any]], comp.get("steps") or [])):
                sid = f"{cid}-s{idx}"
                label = f"{idx + 1}. {step.get('title', '')} ({step.get('state', '')})"
                if step.get("detail"):
                    label += f": {step['detail']}"
                extra.append({"id": sid, "component": "Text", "text": label, "variant": "body"})
                child_ids.append(sid)
                prompt = step.get("prompt")
                if isinstance(prompt, dict):
                    p = cast(dict[str, Any], prompt)
                    if p.get("body"):
                        pid = f"{sid}-b"
                        extra.append(
                            {
                                "id": pid,
                                "component": "Text",
                                "text": str(p["body"]),
                                "variant": "caption",
                            }
                        )
                        child_ids.append(pid)
                    if p.get("verbatim"):
                        vid = f"{sid}-v"
                        extra.append(
                            {
                                "id": vid,
                                "component": "Text",
                                "text": str(p["verbatim"]),
                                "variant": "code",
                            }
                        )
                        child_ids.append(vid)
                    for a_idx, act in enumerate(cast(list[dict[str, Any]], p.get("actions") or [])):
                        bid = f"{sid}-a{a_idx}"
                        lbl_id = f"{bid}-l"
                        extra.append(
                            {"id": lbl_id, "component": "Text", "text": str(act.get("label", ""))}
                        )
                        extra.append(
                            {
                                "id": bid,
                                "component": "Button",
                                "child": lbl_id,
                                "action": act.get("action"),
                            }
                        )
                        child_ids.append(bid)
            stop = comp.get("stop")
            if isinstance(stop, dict):
                s = cast(dict[str, Any], stop)
                bid = f"{cid}-stop"
                lbl_id = f"{bid}-l"
                extra.append({"id": lbl_id, "component": "Text", "text": str(s.get("label", ""))})
                extra.append(
                    {"id": bid, "component": "Button", "child": lbl_id, "action": s.get("action")}
                )
                child_ids.append(bid)
            out.append({"id": cid, "component": "Column", "children": child_ids})
            continue
        if kind == "clio.markdown.v1":
            child_ids = []
            if comp.get("title"):
                tid = f"{cid}-t"
                extra.append(
                    {"id": tid, "component": "Text", "text": str(comp["title"]), "variant": "h5"}
                )
                child_ids.append(tid)
            if comp.get("source"):
                sid = f"{cid}-src"
                extra.append(
                    {
                        "id": sid,
                        "component": "Text",
                        "text": str(comp["source"]),
                        "variant": "caption",
                    }
                )
                child_ids.append(sid)
            body = str(comp.get("markdown") or comp.get("empty") or "")
            if body:
                bid = f"{cid}-md"
                extra.append({"id": bid, "component": "Text", "text": body, "variant": "body"})
                child_ids.append(bid)
            out.append({"id": cid, "component": "Column", "children": child_ids})
            continue
        if kind == "clio.fact-groups.v1":
            child_ids = []
            if comp.get("meta"):
                mid = f"{cid}-m"
                extra.append(
                    {
                        "id": mid,
                        "component": "Text",
                        "text": str(comp["meta"]),
                        "variant": "caption",
                    }
                )
                child_ids.append(mid)
            unknown_lbl = str(comp.get("unknownLabel") or "Not measured yet")
            for g_idx, grp in enumerate(cast(list[dict[str, Any]], comp.get("groups") or [])):
                gid = f"{cid}-g{g_idx}"
                heading = str(grp.get("title") or "")
                if grp.get("technical"):
                    heading = f"{heading} ({grp['technical']})"
                extra.append({"id": gid, "component": "Text", "text": heading, "variant": "h5"})
                child_ids.append(gid)
                for f_idx, fact in enumerate(cast(list[dict[str, Any]], grp.get("facts") or [])):
                    fid = f"{gid}-f{f_idx}"
                    flabel = str(fact.get("label") or "")
                    if fact.get("technical"):
                        flabel = f"{flabel} ({fact['technical']})"
                    fval = str(fact.get("value") or unknown_lbl)
                    if fact.get("source"):
                        fval = f"{fval} [{fact['source']}]"
                    fk = f"{fid}-k"
                    fv = f"{fid}-v"
                    extra.append(
                        {"id": fk, "component": "Text", "text": flabel, "variant": "caption"}
                    )
                    extra.append({"id": fv, "component": "Text", "text": fval, "variant": "body"})
                    extra.append(
                        {
                            "id": fid,
                            "component": "Row",
                            "children": [fk, fv],
                            "justify": "spaceBetween",
                            "align": "start",
                        }
                    )
                    child_ids.append(fid)
            out.append({"id": cid, "component": "Column", "children": child_ids})
            continue

        if kind == "TextField":
            comp.pop("help", None)
            comp.pop("placeholder", None)
        elif kind == "ChoicePicker":
            comp.pop("help", None)
            if isinstance(comp.get("options"), list):
                comp["options"] = [
                    {k: v for k, v in cast(dict[str, Any], opt).items() if k != "description"}
                    for opt in cast(list[Any], comp["options"])
                    if isinstance(opt, dict)
                ]
        elif kind == "Button":
            comp.pop("tooltip", None)
            comp.pop("tone", None)
        elif kind == "Tabs":
            comp.pop("activeTab", None)
            comp.pop("onTabChange", None)
            if isinstance(comp.get("tabs"), list):
                comp["tabs"] = [
                    {
                        k: v
                        for k, v in cast(dict[str, Any], tab).items()
                        if k not in ("id", "icon", "tooltip")
                    }
                    for tab in cast(list[Any], comp["tabs"])
                    if isinstance(tab, dict)
                ]
        elif kind == "clio.picker.v1":
            comp.pop("help", None)
            comp.pop("hiddenNote", None)
            comp.pop("rowActionLabel", None)
            if isinstance(comp.get("items"), list):
                comp["items"] = [
                    {k: v for k, v in cast(dict[str, Any], item).items() if k != "meta"}
                    for item in cast(list[Any], comp["items"])
                    if isinstance(item, dict)
                ]
        elif kind == "clio.choice-table.v1":
            comp.pop("rowActionsStyle", None)
            if isinstance(comp.get("rows"), list):
                cleaned_rows: list[dict[str, Any]] = []
                for row in cast(list[Any], comp["rows"]):
                    if not isinstance(row, dict):
                        continue
                    r = dict(cast(dict[str, Any], row))
                    if isinstance(r.get("menu"), list):
                        r["menu"] = [
                            {
                                k: v
                                for k, v in cast(dict[str, Any], m).items()
                                if k not in ("icon", "tooltip")
                            }
                            for m in cast(list[Any], r["menu"])
                            if isinstance(m, dict)
                        ]
                    cleaned_rows.append(r)
                comp["rows"] = cleaned_rows
            defaults = comp.get("defaults")
            if isinstance(defaults, dict):
                d = dict(cast(dict[str, Any], defaults))
                d.pop("options", None)
                comp["defaults"] = d
        elif kind == "clio.dialog.v1":
            comp.pop("back", None)
            comp.pop("footerNote", None)
            comp.pop("alert", None)
            tabs = comp.get("tabs")
            if isinstance(tabs, dict):
                t = dict(cast(dict[str, Any], tabs))
                t.pop("onTabChange", None)
                comp["tabs"] = t
            status = comp.get("status")
            if isinstance(status, dict):
                st = dict(cast(dict[str, Any], status))
                st_act = st.get("action")
                if isinstance(st_act, dict):
                    a = dict(cast(dict[str, Any], st_act))
                    a.pop("icon", None)
                    a.pop("tooltip", None)
                    st["action"] = a
                comp["status"] = st
        out.append(comp)
    return out + extra
