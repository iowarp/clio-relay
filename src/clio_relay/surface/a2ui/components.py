"""A small builder for A2UI components, limited to relay's catalog (RL33).

Relay's catalog is a subset of the Basic catalog plus three of CLIO's own
components: the choice table (:data:`TABLE`), a dialog frame (:data:`DIALOG`)
and a picker list (:data:`PICKER`). :data:`COMPONENTS` names them, and
:class:`Tree` refuses any other component, so a surface can never ask CLIO for a
component it does not already render. Only a client that lists relay's catalog
gets CLIO's components.
"""

from __future__ import annotations

from typing import Any

COMPONENTS = frozenset(
    {
        "Text",
        "Row",
        "Column",
        "Card",
        "Tabs",
        "Divider",
        "Button",
        "TextField",
        "CheckBox",
        "ChoicePicker",
        "Icon",
        "clio.choice-table.v1",
        "clio.dialog.v1",
        "clio.picker.v1",
        "clio.step-list.v1",
        "clio.markdown.v1",
        "clio.fact-groups.v1",
    }
)
TABLE = "clio.choice-table.v1"
DIALOG = "clio.dialog.v1"
PICKER = "clio.picker.v1"
STEP_LIST = "clio.step-list.v1"
MARKDOWN = "clio.markdown.v1"
FACT_GROUPS = "clio.fact-groups.v1"

Component = dict[str, Any]

_MARKDOWN_SPECIALS = str.maketrans({char: "\\" + char for char in "\\`*_[]<>"})


def markdown_plain(value: str) -> str:
    """Return ``value`` escaped so a Text's Markdown shows it as typed (a site name, a host)."""
    return value.translate(_MARKDOWN_SPECIALS)


class Tree:
    """Collects one surface's components. Ids are unique within the tree."""

    def __init__(self) -> None:
        self.components: list[Component] = []
        self._ids: set[str] = set()

    def add(self, component_id: str, component: str, **props: Any) -> str:
        """Add one component and return its id."""
        if component not in COMPONENTS:
            raise ValueError(f"{component} is not in the component catalog")
        if component_id in self._ids:
            raise ValueError(f"component id {component_id!r} is used twice")
        self._ids.add(component_id)
        self.components.append(
            {"id": component_id, "component": component}
            | {key: value for key, value in props.items() if value is not None}
        )
        return component_id

    def text(self, component_id: str, text: str | dict[str, Any], variant: str = "body") -> str:
        return self.add(component_id, "Text", text=text, variant=variant)

    def column(self, component_id: str, children: list[str], **props: Any) -> str:
        return self.add(component_id, "Column", children=children, **props)

    def row(self, component_id: str, children: list[str], **props: Any) -> str:
        return self.add(component_id, "Row", children=children, **props)

    def card(self, component_id: str, child: str, **props: Any) -> str:
        return self.add(component_id, "Card", child=child, **props)

    def divider(self, component_id: str) -> str:
        return self.add(component_id, "Divider")

    def button(
        self,
        component_id: str,
        label: str,
        action: dict[str, Any],
        variant: str = "default",
        tone: str | None = None,
        tooltip: str | None = None,
    ) -> str:
        """Add a button labelled ``label``."""
        label_id = self.text(f"{component_id}-label", label)
        return self.add(
            component_id,
            "Button",
            child=label_id,
            action=action,
            variant=variant,
            tone=tone,
            tooltip=tooltip,
        )

    def fact_button(
        self,
        component_id: str,
        text: str,
        tooltip: str,
        action: dict[str, Any],
        variant: str = "caption",
    ) -> str:
        """Add a quiet text the person can hover for ``tooltip`` and click for ``action``.

        Only a Button carries a tooltip, so a fact that explains itself is a borderless one.
        ``text`` is Markdown: pass names and hosts through :func:`markdown_plain`.
        """
        label_id = self.text(f"{component_id}-label", text, variant)
        return self.add(
            component_id,
            "Button",
            child=label_id,
            action=action,
            variant="borderless",
            tooltip=tooltip,
        )

    def icon_label(self, component_id: str, icon: str, label: str) -> str:
        """Add an icon and a label side by side, as one button's child."""
        icon_id = self.add(f"{component_id}-icon", "Icon", name=icon)
        text_id = self.text(f"{component_id}-text", label)
        return self.row(component_id, [icon_id, text_id], align="center")

    def icon_button(
        self,
        component_id: str,
        icon: str,
        label: str,
        action: dict[str, Any],
        *,
        tooltip: str | None = None,
        tone: str | None = None,
    ) -> str:
        """Add a uniform square button showing only ``icon``, with a shared tooltip."""
        icon_id = self.add(f"{component_id}-icon", "Icon", name=icon)
        return self.add(
            component_id,
            "Button",
            child=icon_id,
            action=action,
            variant="borderless",
            tone=tone,
            tooltip=tooltip or label,
            accessibility={"label": tooltip or label},
        )

    def step_list(self, component_id: str, steps: list[dict[str, Any]], **props: Any) -> str:
        """Add a ``clio.step-list.v1`` component."""
        return self.add(component_id, STEP_LIST, steps=steps, **props)

    def markdown(self, component_id: str, **props: Any) -> str:
        """Add a ``clio.markdown.v1`` component."""
        return self.add(component_id, MARKDOWN, **props)

    def fact_groups(self, component_id: str, groups: list[dict[str, Any]], **props: Any) -> str:
        """Add a ``clio.fact-groups.v1`` component."""
        return self.add(component_id, FACT_GROUPS, groups=groups, **props)

    def fact(self, component_id: str, label: str, value: str) -> str:
        """Add a caption and its value side by side, with no separator between them."""
        caption = self.text(f"{component_id}-k", label, "caption")
        body = self.text(f"{component_id}-v", value)
        return self.row(component_id, [caption, body], justify="spaceBetween", align="start")


def event(name: str, context: dict[str, Any]) -> dict[str, Any]:
    """Return a button action that calls the tool ``name`` with ``context`` as its arguments."""
    return {"event": {"name": name, "context": context}}


def open_url(url: str) -> dict[str, Any]:
    """Return a button action that opens ``url``."""
    return {"functionCall": {"call": "openUrl", "args": {"url": url}}}


def bound(path: str) -> dict[str, str]:
    """Return a data binding to ``path`` in the surface's data model."""
    return {"path": path}
