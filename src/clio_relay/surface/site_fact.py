"""``site_fact``: record one fact about a site's node, once the person says yes.

The agent proposes what it measured about one node (its clock, that it is slow
or unhealthy, any open key), with the evidence as it saw it, how it measured it
and who did. Relay asks the person once, quoting the evidence verbatim, and the
yes is bound to the site and to the whole proposal and is used once; asking the
same proposal again joins the ask already in flight. On yes, JARVIS records the
fact with its provenance in the site's resource graph (``jarvis rg nodefacts
set``, through the path every person-confirmed graph section takes), and
``describe`` returns it under ``facts.resource_graph.node_facts``.

It runs JARVIS with the argv the site's own ``describe`` names
(``facts.jarvis.exec``) over the adapter that serves ``exec``, so it is the same
on every adapter and transport. Relay never acts on a fact: no exclusion, no
placement change. Reading it and choosing stays the agent's.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import TYPE_CHECKING, Annotated, Any, cast

import mcp_types
from fastmcp import Context, FastMCP
from fastmcp.tools import InputRequiredToolResult, ToolResult
from pydantic import Field, JsonValue

from clio_relay import jarvis_submit
from clio_relay.adapters.hooks import Ask, ask_detail, split_question
from clio_relay.jobs.refusals import Refusal, RefusalReason, declined
from clio_relay.jobs.spec import canonical_digest
from clio_relay.surface import exec_plan, job_card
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
from clio_relay.surface.results import CHANGE, text

if TYPE_CHECKING:
    from clio_relay.sites.models import SiteEntry
    from clio_relay.surface.server import RelayServer
    from clio_relay.surface.service import RelayService

FACT_KIND = "site_fact"
EVIDENCE_LIMIT = 16384
"""JARVIS's own limit on the evidence it keeps verbatim."""
WRITE_TIMEOUT_S = 120.0
DESCRIBE_TIMEOUT_S = 180.0
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _invalid(message: str, **data: Any) -> Refusal:
    return Refusal(RefusalReason.INVALID_ARGUMENTS, message, **data)


def proposal(
    site: str,
    node: str,
    key: str,
    value: JsonValue,
    *,
    evidence: str,
    method: str,
    measured_by: str,
    measured_at: str | None,
    reason: str | None,
) -> dict[str, Any]:
    """Return the checked proposal the person is asked about."""
    for field, name in (("node", node), ("key", key)):
        if not _NAME.match(name):
            raise _invalid(
                f"{field} {name!r} is not a plain name (letters, digits, '.', '_', '-')",
                field=field,
            )
    for field, given in (("evidence", evidence), ("method", method), ("measured_by", measured_by)):
        if not given.strip():
            raise _invalid(f"a site fact needs {field}", field=field)
    if len(evidence.encode("utf-8")) > EVIDENCE_LIMIT:
        raise _invalid(
            f"the evidence is over {EVIDENCE_LIMIT} bytes; keep the lines that show it",
            field="evidence",
        )
    return {
        "site": site,
        "node": node,
        "key": key,
        "value": value,
        "evidence": evidence,
        "method": method,
        "measured_by": measured_by,
        "measured_at": measured_at,
        "reason": reason,
    }


def describe_proposal(planned: dict[str, Any]) -> str:
    """Return the ask's text: the fact, its provenance and the evidence verbatim."""
    when = f" at {planned['measured_at']}" if planned.get("measured_at") else ""
    reason = str(planned.get("reason") or "").strip()
    why = f" Why: {reason}{'' if reason.endswith(('.', '!', '?')) else '.'}" if reason else ""
    return (
        f"Record that {planned['key']} is {json.dumps(planned['value'])} for node "
        f"{planned['node']} on {planned['site']}? {planned['measured_by']} measured it"
        f"{when} with: {planned['method']}.{why} Relay writes it, with this provenance, "
        "into the site's resource graph, and describe returns it from then on. Relay changes "
        "no placement and excludes no node.\n\n"
        f"Evidence, as given:\n{planned['evidence']}"
    )


def _meanings(planned: dict[str, Any]) -> tuple[str, str, str]:
    node, site = planned["node"], planned["site"]
    return (
        f"Record a fact about {node}",
        f"Relay records {planned['key']} for {node} in {site}'s resource graph.",
        f"Relay records nothing about {node}.",
    )


async def _approve(service: RelayService, planned: dict[str, Any]) -> Ask:
    """Return the accepted ask for this proposal, asking the person when there is none."""
    binding = {
        "kind": FACT_KIND,
        "site": planned["site"],
        "plan_sha256": canonical_digest(planned),
    }
    digest = canonical_digest(binding)
    found = [
        ask
        for ask in service.asks.all()
        if ask.binding_digest == digest and ask.completed_at is None
    ]
    if found:
        ask = found[0]
    else:
        title, yes, no = _meanings(planned)
        ask = await service.ask_provider.approve(
            site=service.site(str(planned["site"])),
            operation_id=None,
            message=describe_proposal(planned),
            binding=binding,
            title=title,
            yes=yes,
            no=no,
            plain=False,
        )
        if service.asks.get(ask.ask_id) is None:
            service.asks.put(ask.ask_id, ask)
    if ask.state == "pending":
        raise NeedsPerson(ask)
    if ask.state != "accepted":
        exec_plan.used(service, ask)
        raise declined(
            split_question(ask.message)[0],
            f"Relay recorded nothing about {planned['node']} on {planned['site']}.",
            ask_id=ask.ask_id,
            site=planned["site"],
        )
    return ask


async def _jarvis_argv(service: RelayService, site: SiteEntry) -> list[str]:
    """The argv prefix that runs relay's JARVIS with the site's record, as describe names it."""
    try:
        info = await asyncio.wait_for(
            service.adapter_for(site, "describe").describe(), DESCRIBE_TIMEOUT_S
        )
    except Refusal:
        raise
    except Exception as error:  # noqa: BLE001 - reported to the agent as a typed refusal
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"relay could not describe {site.id} now ({error}), so it cannot find the "
            "site's JARVIS; call describe for the reason, then site_fact again",
            site=site.id,
        ) from error
    facts: dict[str, Any] = info.facts
    jarvis: object = facts.get("jarvis")
    found: object = cast(dict[str, Any], jarvis).get("exec") if isinstance(jarvis, dict) else None
    if not isinstance(found, list) or not found:
        raise Refusal(
            RefusalReason.VERB_NOT_IMPLEMENTED,
            f"{site.id} reports no JARVIS record (describe has no facts.jarvis.exec), so relay "
            "has no resource graph to record a site fact in",
            verb=FACT_KIND,
            site=site.id,
        )
    return [str(part) for part in cast(list[object], found)]


async def _record(
    service: RelayService, planned: dict[str, Any], ask: Ask, prefix: list[str]
) -> dict[str, Any]:
    site = service.site(str(planned["site"]))
    argv = [
        *prefix,
        "rg",
        "nodefacts",
        "set",
        planned["node"],
        planned["key"],
        json.dumps(planned["value"]),
        f"evidence={planned['evidence']}",
        f"method={planned['method']}",
        f"measured_by={planned['measured_by']}",
        f"recorded_by=the person, through relay ask {ask.ask_id}",
        "+json",
    ]
    if planned.get("measured_at"):
        argv.insert(-1, f"measured_at={planned['measured_at']}")
    if planned.get("reason"):
        argv.insert(-1, f"reason={planned['reason']}")
    adapter = service.adapter_for(site, "exec")
    result = await adapter.exec(argv, timeout_s=WRITE_TIMEOUT_S, max_output_bytes=1 << 20)
    report = jarvis_submit.graph_report(result.stdout)
    if result.timed_out or result.exit_code != 0 or report is None or "fact" not in report:
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS if report else RefusalReason.UNREACHABLE,
            f"JARVIS did not record the fact on {site.id}"
            + (" (it timed out)" if result.timed_out else ""),
            site=site.id,
            ask_id=ask.ask_id,
            exit_code=result.exit_code,
            jarvis=report,
            stderr=result.stderr[-4000:] or None,
        )
    return {**report, "ask_id": ask.ask_id, "site": site.id}


async def _propose(service: RelayService, planned: dict[str, Any]) -> dict[str, Any]:
    # Find the site's JARVIS first, so the person is never asked for a fact relay can't record.
    prefix = await _jarvis_argv(service, service.site(str(planned["site"])))
    ask = await _approve(service, planned)
    try:
        return await _record(service, planned, ask, prefix)
    finally:
        exec_plan.used(service, ask)


def _answer(service: RelayService, site: str, ask_id: str, responses: dict[str, Any]) -> None:
    """Record the answer a retried call carries, for this site's fact asks only."""
    ask = service.asks.get(ask_id)
    if ask is None or ask_id not in responses or ask.site != site:
        return
    if ask.binding.get("kind") != FACT_KIND:
        return
    answer_response(service, ask_id, responses[ask_id], by="input_required")


def _needs_person(service: RelayService, ask: Ask) -> ToolResult:
    refusal = Refusal(
        RefusalReason.NEEDS_APPROVAL,
        "relay asks the person before it records a site fact. Open the page, or run "
        "`clio-relay asks answer`, then call site_fact again with the same arguments",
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


async def site_fact_tool(
    service: RelayService, ctx: Context, planned: dict[str, Any]
) -> ToolResult | InputRequiredToolResult:
    """Record ``planned`` once the person says yes."""
    site = str(planned["site"])
    try:
        service.site(site)
        if ctx.request_state and ctx.input_responses is not None:
            _answer(service, site, ctx.request_state, ctx.input_responses)
        try:
            recorded = await _propose(service, planned)
        except NeedsPerson as waiting:
            ask = waiting.ask
            if "form" not in elicitation_modes(ctx):
                return _needs_person(service, ask)
            pages = service.ask_provider
            if modern(ctx):
                asked = input_required([ask], ask.ask_id, pages, reads_meta=reads_ask_meta(ctx))
                return InputRequiredToolResult(asked)
            said = await elicit_inline(ctx, ask, pages)
            answer_response(service, ask.ask_id, said, by="elicitation")
            try:
                recorded = await _propose(service, planned)
            except NeedsPerson as still:
                return _needs_person(service, still.ask)
    except Refusal as refusal:
        return refusal_result(refusal)
    return ToolResult(
        content=[mcp_types.TextContent(type="text", text=text(recorded))],
        structured_content=recorded,
    )


def install(server: FastMCP[Any], relay: RelayServer) -> None:
    """Add ``site_fact`` to ``server``."""

    @server.tool(
        name="site_fact",
        title="Record a fact about a site's node",
        annotations=CHANGE,
        meta={job_card.CONFIRM_META: job_card.CONFIRM_TOOL},
    )
    async def site_fact(  # pyright: ignore[reportUnusedFunction]
        site: Annotated[str, Field(description="The site id")],
        node: Annotated[str, Field(description="The node's host name, as the scheduler names it")],
        key: Annotated[
            str,
            Field(
                description="What the fact is about, an open dotted name such as "
                "cpu.clock_ghz or health"
            ),
        ],
        value: Annotated[
            JsonValue,
            Field(description="The fact's value, any JSON; null records an explicit unknown"),
        ],
        evidence: Annotated[
            str,
            Field(
                description="What shows it, verbatim as measured: the lines, not a summary "
                f"(at most {EVIDENCE_LIMIT} bytes)"
            ),
        ],
        method: Annotated[str, Field(description="How it was measured: the command or probe")],
        measured_by: Annotated[str, Field(description="Who or what measured it")],
        ctx: Context,
        measured_at: Annotated[
            str | None, Field(description="When it was measured (ISO 8601); now if not given")
        ] = None,
        reason: Annotated[
            str | None, Field(description="Why it should be recorded, in one sentence")
        ] = None,
    ) -> ToolResult | InputRequiredToolResult:
        """Propose one fact about a site's node, such as a measured clock or that it is
        slow or unhealthy. Relay asks the person once, quoting the evidence verbatim;
        on yes JARVIS records it, with who measured it, how, when and the evidence,
        in the site's resource graph, and describe returns it under
        facts.resource_graph.node_facts. Relay excludes no node and changes no
        placement: choosing what to do with a fact stays yours."""
        try:
            planned = proposal(
                site,
                node,
                key,
                value,
                evidence=evidence,
                method=method,
                measured_by=measured_by,
                measured_at=measured_at,
                reason=reason,
            )
        except Refusal as refusal:
            return refusal_result(refusal)
        return await site_fact_tool(relay.service, ctx, planned)
