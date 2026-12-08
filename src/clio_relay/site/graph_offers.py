"""What ``describe`` says of the site's one resource graph, and the proposals that fill its gaps.

JARVIS reads one graph per site (jarvis-cd's ``graph_status``): the cluster's
(``$JARVIS_RESOURCE_GRAPH`` or the site's ``jarvis_graph`` setting), the
person's full copy of it when they cannot write the cluster's file, or, with
neither, relay's own. Nothing is merged over it. What JARVIS reads from the
nodes (sysfs, the network collector) or the scheduler's configuration for a
section the graph lacks, has in a legacy form or misses hosts in, is a
proposal (``jarvis rg proposals``). Only the person's confirmation writes it,
that section alone, into the graph (``jarvis rg confirm``).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import Any, cast

VALUE_CHARS = 4000
"""The largest proposed value ``describe`` shows inline; ``jarvis rg proposals`` shows any."""

CONFIRM_NOTE = (
    "Each is what JARVIS read for a section the graph lacks, has in a legacy form or "
    "misses hosts in; nothing reads a proposal. Show the person the choices (when they "
    "disagree, the person picks one). Only once the person agrees, run that choice's "
    "exec (with its plan on a guarded site): it writes that section alone into the "
    "graph, keeping every other byte and the file's mode (or, when the person can't "
    "write that file, into the site's full copy of it, which JARVIS then reads). Then "
    "describe again"
)


def one_graph(status: object, named: str | None) -> dict[str, Any]:
    """The graph JARVIS reads, where it comes from and what beside it is unused.

    ``status`` is jarvis-cd's ``jarvis.graph-status.v1`` (None before JARVIS is
    set up, or with a JARVIS that predates it); ``named`` is the graph relay
    named to JARVIS.
    """
    if not isinstance(status, Mapping):
        return {"path": named}
    found = cast(Mapping[str, Any], status)
    graph: dict[str, Any] = {"path": found.get("graph") or named, "origin": found.get("origin")}
    if found.get("copy"):
        graph["copy"] = found["copy"]
    if found.get("unused"):
        graph["unused"] = found["unused"]
    return graph


def offers(
    document: object, confirm: Callable[[str, str], list[str]], graph: str | None
) -> dict[str, Any] | None:
    """The proposals in ``jarvis rg proposals +json`` output, each choice with its confirm exec.

    ``confirm`` builds the exec argv for a section and the source the person picks.
    None when there is no proposal.
    """
    if not isinstance(document, Mapping):
        return None
    sections = cast(Mapping[str, Any], document).get("sections")
    if not isinstance(sections, Mapping) or not sections:
        return None
    listed: list[dict[str, Any]] = []
    for name, entry in sorted(cast(Mapping[str, Any], sections).items()):
        if not isinstance(entry, Mapping):
            continue
        found = cast(Mapping[str, Any], entry)
        alternatives = found.get("alternatives")
        choices: list[dict[str, Any]] = []
        for source, alternative in cast(Mapping[str, Any], alternatives or {}).items():
            item: Mapping[str, Any] = (
                cast(Mapping[str, Any], alternative) if isinstance(alternative, Mapping) else {}
            )
            choice: dict[str, Any] = {
                "source": source,
                "proposed_at": item.get("proposed_at"),
                "detail": item.get("detail"),
            }
            value = item.get("value")
            if len(json.dumps(value, default=str)) <= VALUE_CHARS:
                choice["value"] = value
            else:
                choice["value_note"] = "too long to show here; jarvis rg proposals shows it"
            choice["exec"] = confirm(name, source)
            choice["plan"] = {
                "kind": "resource_graph",
                "summary": (
                    f"Write the {name} section JARVIS read from {source} into the site's "
                    f"resource graph {graph or ''}, that section alone; the file keeps "
                    "every other byte and its mode. If that file can't be written, the "
                    "site's full copy of it gets the section instead, and describe names it"
                ).replace("  ", " "),
                "submits": False,
            }
            choices.append(choice)
        listed.append(
            {
                "section": name,
                "why": found.get("why"),
                "reasons": found.get("reasons"),
                "agree": found.get("agree"),
                "choices": choices,
            }
        )
    return {"sections": listed, "note": CONFIRM_NOTE} if listed else None
