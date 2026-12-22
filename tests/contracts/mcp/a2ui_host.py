"""A test host that folds A2UI messages and acts on them the way CLIO does."""

from __future__ import annotations

import copy
import json
import re
from typing import Any, cast

import mcp_types
from fastmcp import Client
from mcp.client.extension import advertise

from clio_relay.surface.a2ui import BASIC_CATALOG_ID, EXTENSION_ID, RELAY_CATALOG_ID, TAB_URI
from clio_relay.surface.a2ui.components import TABLE
from clio_relay.surface.a2ui.i18n import LOCALE_META
from clio_relay.surface.a2ui.protocol import MIME_TYPE
from clio_relay.surface.server import create_server
from clio_relay.surface.settings import RelayPaths

TOOLS = {
    "describe",
    "run",
    "install",
    "exec",
    "exec_read",
    "files",
    "files_read",
    "serve",
    "packages",
    "packages_read",
    "shutdown",
    "cancel",
    "site_clean",
    "site_fact",
    "runs_read",
    "vault",
}
# A client that renders relay's catalog gets the endpoint table.
AD = {
    "versions": ["v0.9.1"],
    "clientCapabilities": {"v0.9.1": {"supportedCatalogIds": [BASIC_CATALOG_ID, RELAY_CATALOG_ID]}},
}
# A client that renders only the Basic catalog gets the endpoint cards.
BASIC_AD = {
    "versions": ["v0.9.1"],
    "clientCapabilities": {"v0.9.1": {"supportedCatalogIds": [BASIC_CATALOG_ID]}},
}


def a2ui_client(paths: RelayPaths, ad: dict[str, Any] | None = None) -> Client[Any]:
    return Client(create_server(paths), extensions=[advertise(EXTENSION_ID, ad or AD)])


def basic_client(paths: RelayPaths) -> Client[Any]:
    return a2ui_client(paths, BASIC_AD)


def body(contents: object) -> str:
    assert isinstance(contents, mcp_types.TextResourceContents), contents
    return contents.text


def said(result: Any) -> str:
    first = result.content[0]
    assert isinstance(first, mcp_types.TextContent), first
    return first.text


def _unescape(part: str) -> str:
    return part.replace("~1", "/").replace("~0", "~")


def get(data: Any, path: str) -> Any:
    for part in [p for p in path.strip("/").split("/") if p]:
        if not isinstance(data, dict):
            return None
        data = cast(dict[str, Any], data).get(_unescape(part))
    return data


def put(data: dict[str, Any], path: str, value: Any) -> None:
    parts = [_unescape(p) for p in path.strip("/").split("/") if p]
    if not parts:
        data.clear()
        data.update(copy.deepcopy(value))
        return
    for part in parts[:-1]:
        data = data.setdefault(part, {})
    data[parts[-1]] = copy.deepcopy(value)


TOAST_META = "io.iowarp/toast"


def toast(result: Any) -> dict[str, Any] | None:
    """Return the toast an action's result asks the host to show, if any."""
    meta = cast(dict[str, Any], result.meta or {})
    return meta.get(TOAST_META)


class Host:
    """Folds A2UI messages the way CLIO does and presses buttons for a test.

    ``locale`` is the language the host sends with every request, as CLIO does.
    """

    def __init__(self, client: Client[Any], locale: str | None = None) -> None:
        self.client = client
        self.surfaces: dict[str, dict[str, Any]] = {}
        self.meta = {LOCALE_META: locale} if locale else None

    def apply(self, messages: list[dict[str, Any]]) -> None:
        for message in messages:
            if "createSurface" in message:
                sid = message["createSurface"]["surfaceId"]
                self.surfaces[sid] = {"components": {}, "data": {}}
            elif "updateComponents" in message:
                found = message["updateComponents"]
                for component in found["components"]:
                    self.surfaces[found["surfaceId"]]["components"][component["id"]] = component
            elif "updateDataModel" in message:
                found = message["updateDataModel"]
                data = self.surfaces[found["surfaceId"]]["data"]
                put(data, found.get("path", "/"), found.get("value"))

    async def open(self) -> list[dict[str, Any]]:
        contents = await self.client.read_resource(TAB_URI, meta=self.meta)
        assert len(contents) == 1 and contents[0].mime_type == MIME_TYPE
        messages = json.loads(body(contents[0]))
        assert "createSurface" in messages[0]
        self.surfaces = {}
        self.apply(messages)
        return messages

    def visible(self, sid: str) -> set[str]:
        """Return the ids reachable from the surface's root."""
        components = self.surfaces[sid]["components"]
        seen: set[str] = set()
        stack = ["root"]
        while stack:
            cid = stack.pop()
            if cid in seen or cid not in components:
                continue
            seen.add(cid)
            component = components[cid]
            stack += component.get("children", [])
            for key in ("child", "content", "trigger"):
                if key in component:
                    stack.append(component[key])
            stack += [tab["child"] for tab in component.get("tabs", [])]
        return seen

    def text(self, sid: str) -> str:
        components = self.surfaces[sid]["components"]
        return "\n".join(
            str(components[cid].get("text"))
            for cid in sorted(self.visible(sid))
            if components[cid]["component"] == "Text"
        )

    def failing(self, sid: str) -> dict[str, str]:
        """Return each visible field's failing check message, judged as web_core does."""
        components = self.surfaces[sid]["components"]
        found: dict[str, str] = {}
        for cid in sorted(self.visible(sid)):
            for check in components[cid].get("checks", []):
                if not self._holds(sid, check["condition"]):
                    found[cid] = check["message"]
        return found

    def _holds(self, sid: str, condition: Any) -> bool:
        """Judge a check's condition: a bound path, or an ``or``/``not``/``regex`` call."""
        assert isinstance(condition, dict), "a literal condition reads as valid"
        bound = cast(dict[str, Any], condition)
        if set(bound) == {"path"}:
            return bool(get(self.surfaces[sid]["data"], str(bound["path"])))
        args = cast(dict[str, Any], bound["args"])
        if bound["call"] == "or":
            return any(self._holds(sid, value) for value in args["values"])
        if bound["call"] == "not":
            return not self._holds(sid, args["value"])
        assert bound["call"] == "regex", f"unknown check call {bound['call']}"
        value = get(self.surfaces[sid]["data"], str(args["value"]["path"]))
        return re.search(args["pattern"], "" if value is None else str(value)) is not None

    def set(self, sid: str, path: str, value: Any) -> None:
        put(self.surfaces[sid]["data"], path, value)

    def get(self, sid: str, path: str) -> Any:
        return get(self.surfaces[sid]["data"], path)

    def _context(self, sid: str, event: dict[str, Any]) -> dict[str, Any]:
        context: dict[str, Any] = {}
        for key, value in cast(dict[str, Any], event.get("context", {})).items():
            bound = cast(dict[str, Any], value) if isinstance(value, dict) else None
            if bound is not None and set(bound) == {"path"}:
                context[key] = get(self.surfaces[sid]["data"], str(bound["path"]))
            else:
                context[key] = value
        return context

    def action(self, sid: str, button: str) -> tuple[str, dict[str, Any]]:
        assert button in self.visible(sid), f"{button} is not on {sid}"
        event = self.surfaces[sid]["components"][button]["action"]["event"]
        return str(event["name"]), self._context(sid, event)

    async def call(self, name: str, context: dict[str, Any]) -> Any:
        result = await self.client.call_tool(name, context, raise_on_error=False, meta=self.meta)
        assert result.content[0].type == "text"
        if not result.is_error:
            embedded = [
                item for item in result.content if isinstance(item, mcp_types.EmbeddedResource)
            ]
            assert len(embedded) == 1
            messages = json.loads(body(embedded[0].resource))
            assert not any("createSurface" in message for message in messages)
            self.apply(messages)
        return result

    async def press(self, sid: str, button: str) -> Any:
        return await self.call(*self.action(sid, button))

    # The endpoint table, as CLIO's choice-table renderer drives it

    def table(self, sid: str = "relay-sites", table: str = "endpoints") -> dict[str, Any]:
        assert table in self.visible(sid), f"{table} is not on {sid}"
        component = self.surfaces[sid]["components"][table]
        assert component["component"] == TABLE
        return component

    def row(self, row_id: str, sid: str = "relay-sites") -> dict[str, Any]:
        rows = {row["id"]: row for row in self.table(sid)["rows"]}
        assert row_id in rows, f"no row {row_id}"
        return rows[row_id]

    def choice(
        self, row_id: str, column: str, value: str, sid: str = "relay-sites"
    ) -> tuple[str, dict[str, Any]]:
        """Return the call a pick makes: the event's context, the row's, then the pick.

        A ``row_id`` of "" is the defaults row, as CLIO's renderer sends it.
        """
        component = self.table(sid)
        event = component["onChoose"]["event"]
        owner = component["defaults"] if row_id == "" else self.row(row_id, sid)
        context = self._context(sid, event) | owner.get("context", {})
        return str(event["name"]), context | {"row": row_id, "column": column, "value": value}

    async def choose(self, row_id: str, column: str, value: str, sid: str = "relay-sites") -> Any:
        return await self.call(*self.choice(row_id, column, value, sid))

    def menu_item(
        self, row_id: str, item: str, sid: str = "relay-sites"
    ) -> tuple[str, dict[str, Any]]:
        items = {entry["id"]: entry for entry in self.row(row_id, sid).get("menu", [])}
        assert item in items, f"{item} is not in {row_id}'s menu"
        event = items[item]["action"]["event"]
        return str(event["name"]), self._context(sid, event) | {"row": row_id}

    async def menu(self, row_id: str, item: str, sid: str = "relay-sites") -> Any:
        return await self.call(*self.menu_item(row_id, item, sid))

    # The page's dialogs and pickers, as CLIO's dialog and picker renderers drive them

    def component(self, cid: str, sid: str = "relay-sites") -> dict[str, Any]:
        assert cid in self.visible(sid), f"{cid} is not on {sid}"
        return self.surfaces[sid]["components"][cid]

    def is_open(self, dialog: str, sid: str = "relay-sites") -> bool:
        return bool(self.get(sid, self.component(dialog, sid)["open"]["path"]))

    async def dialog(self, dialog: str, part: str, sid: str = "relay-sites") -> Any:
        """Press a dialog's ``test``, ``cancel`` or ``confirm``, or close it (``onClose``)."""
        found = self.component(dialog, sid)
        assert self.is_open(dialog, sid), f"{dialog} is closed"
        if part == "cancel" and "action" not in found["cancel"]:
            part = "onClose"
        event = found[part]["event"] if part == "onClose" else found[part]["action"]["event"]
        return await self.call(str(event["name"]), self._context(sid, event))

    async def pick(self, picker: str, value: str, sid: str = "relay-sites") -> Any:
        """Pick ``value`` in a picker: write its bound value, then send its onPick."""
        found = self.component(picker, sid)
        self.set(sid, found["value"]["path"], value)
        event = found["onPick"]["event"]
        return await self.call(str(event["name"]), self._context(sid, event) | {"value": value})

    def items(self, picker: str, sid: str = "relay-sites") -> list[dict[str, Any]]:
        return list(self.component(picker, sid)["items"])

    async def undo(self, result: Any, sid: str = "relay-sites") -> Any:
        """Press Undo on the toast ``result`` raised."""
        found = toast(result)
        assert found and "undo" in found, f"no Undo in {found}"
        event = found["undo"]["action"]["event"]
        return await self.call(str(event["name"]), self._context(sid, event))

    async def add(self, sid: str = "relay-sites") -> Any:
        """Open the add dialog, or the Basic page's add form."""
        button = "add-open" if "add-open" in self.visible(sid) else "sites-add"
        return await self.press(sid, button)
