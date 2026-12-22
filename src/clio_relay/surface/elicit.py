"""Tool results for refusals, and the ways relay puts an ask to the person.

A modern client gets a multi-round-trip input request, a legacy one gets an
elicitation, and a client with neither gets a typed refusal naming the ask.
Each is worded by :func:`hooks.short_ask`: the question alone for a client that
declared it reads relay's typed ask ``_meta``, the question and its detail for
any other.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol, cast

import mcp_types
from fastmcp import Context
from fastmcp.server.extensions import read_client_extension_settings
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TASKS_EXTENSION_ID
from mcp_types.version import MODERN_PROTOCOL_VERSIONS

from clio_relay.adapters.hooks import (
    APPROVAL_META,
    ASK_META,
    CHOICE_META,
    READS_ASK_META,
    Ask,
    ask_detail,
    short_ask,
)
from clio_relay.jobs.refusals import Refusal, RefusalReason, declined_outcome
from clio_relay.site.graph import SIZED_KEY
from clio_relay.surface.instructions import ADD_SITE

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService


class Pages(Protocol):
    """Where an ask's page is now: the ask provider, the one address path.

    It keeps an external sign-in page's own ``url`` and refreshes relay's own page
    against the current listener and token, so an address stored before relay
    started again is never handed out.
    """

    def page_address(self, ask: Ask) -> str | None: ...


_BY_ASK = (CHOICE_META, ASK_META)
_LOOKUP_ERRORS = (AttributeError, RuntimeError, LookupError, TypeError)
DECLINED_KEY = "declined"


def declined_text(outcome: dict[str, Any]) -> str:
    """The line a person reads for a ``declined`` outcome, with what they said beside it."""
    said = f"\nThe person said: {outcome['comment']}" if outcome.get("comment") else ""
    return f"Declined: {outcome['question']}\n{outcome['not_done']}{said}"


def refusal_result(refusal: Refusal) -> ToolResult:
    """Render a refusal as an error tool result with a typed reason.

    A decline is the person's answer, not an error: it renders as a result
    whose ``structuredContent.declined`` says what was asked and not done.
    """
    outcome = declined_outcome(refusal.to_dict())
    if outcome is not None:
        return ToolResult(
            content=[mcp_types.TextContent(type="text", text=declined_text(outcome))],
            structured_content={DECLINED_KEY: outcome},
            is_error=False,
        )
    wire = refusal.to_dict()
    if refusal.reason is RefusalReason.SITE_NOT_FOUND:
        # Relay's own tools cannot fix this one; the agent reads who can.
        wire["message"] = f"{refusal.message}. {ADD_SITE}"
    return ToolResult(
        content=[
            mcp_types.TextContent(type="text", text=f"{refusal.reason.value}: {wire['message']}")
        ],
        structured_content={"refusal": wire},
        is_error=True,
    )


def modern(ctx: Context) -> bool:
    """True on a connection that speaks the modern protocol."""
    rc = ctx.request_context
    return rc is not None and rc.protocol_version in MODERN_PROTOCOL_VERSIONS


def tasks_opted_in(ctx: Context) -> bool:
    """True when the client opted into the tasks extension."""
    return modern(ctx) and ctx.client_extension_settings(TASKS_EXTENSION_ID) is not None


def elicitation_modes(ctx: Context) -> set[str]:
    """The elicitation modes the client declared: form, url, both or none."""
    try:
        capabilities = ctx.session.client_capabilities
    except (AttributeError, RuntimeError):
        return set()
    elicitation = getattr(capabilities, "elicitation", None) if capabilities else None
    if elicitation is None:
        return set()
    form = getattr(elicitation, "form", None)
    url = getattr(elicitation, "url", None)
    modes: set[str] = set()
    if form is not None or url is None:
        modes.add("form")
    if url is not None:
        modes.add("url")
    return modes


def ask_mode(ask: Ask) -> str:
    """The elicitation mode an ask needs."""
    return "url" if ask.kind == "url" else "form"


def _declares(settings: Any, session: Any) -> bool:
    for identifier in READS_ASK_META:
        try:
            if settings(identifier) is not None:
                return True
        except _LOOKUP_ERRORS:
            pass
    try:
        capabilities = session.client_capabilities if session is not None else None
    except _LOOKUP_ERRORS:
        return False
    for group in ("extensions", "experimental"):
        found: Any = getattr(capabilities, group, None) if capabilities else None
        if isinstance(found, dict) and any(name in found for name in READS_ASK_META):
            return True
    return False


def reads_ask_meta(ctx: Context | None) -> bool:
    """True when the client declared it reads relay's typed ask and choice ``_meta``.

    The declaration is the ``io.iowarp.clio-relay/ask`` (or ``/choice``) client
    extension: in each request's ``_meta`` at ``2026-07-28``, in the session's
    ``extensions`` or ``experimental`` capabilities at ``2025-11-25``.
    """
    if ctx is None:
        return False
    try:
        session: Any = ctx.session
    except _LOOKUP_ERRORS:
        session = None
    return _declares(ctx.client_extension_settings, session)


def request_reads_ask_meta(rc: Any) -> bool:
    """:func:`reads_ask_meta` for a low-level request context (``tasks/get``)."""
    if rc is None:
        return False

    def settings(identifier: str) -> dict[str, Any] | None:
        return read_client_extension_settings(rc, identifier)

    return _declares(settings, getattr(rc, "session", None))


def elicit_request(ask: Ask, pages: Pages, *, reads_meta: bool) -> mcp_types.ElicitRequest:
    """Return the elicitation for one ask, worded for whether the client reads its ``_meta``."""
    if ask.kind == "url":
        prompt_builder = getattr(pages, "ssh_prompt_schema", None)
        if callable(prompt_builder):
            prompt_form = cast("tuple[str, dict[str, Any]] | None", prompt_builder(ask))
            if prompt_form is not None:
                prompt_message, prompt_schema = prompt_form
                return mcp_types.ElicitRequest(
                    params=mcp_types.ElicitRequestFormParams(
                        message=prompt_message,
                        requested_schema=prompt_schema,
                    )
                )
        return mcp_types.ElicitRequest(
            params=mcp_types.ElicitRequestURLParams(
                message=short_ask(ask, reads_meta=reads_meta).message,
                url=pages.page_address(ask) or "",
                elicitation_id=ask.ask_id,
            )
        )
    ask = short_ask(ask, reads_meta=reads_meta)
    return mcp_types.ElicitRequest(
        params=mcp_types.ElicitRequestFormParams(
            message=ask.message,
            requested_schema=ask.requested_schema or {"type": "object", "properties": {}},
            _meta=cast("mcp_types.RequestParamsMeta | None", ask.meta),
        )
    )


def asks_meta(asks: list[Ask], **beside: Any) -> dict[str, Any]:
    """The ``_meta`` that carries ``asks``' typed data, with ``beside`` (a job card, say) on top.

    The 2026-07-28 schema gives an embedded input request no ``_meta``, so every
    result that carries input requests (an ``InputRequiredResult``, a task's
    ``tasks/get``) carries its asks' :data:`ASK_META` and :data:`CHOICE_META` here,
    merged by ask id so each ask's entry survives beside the others'.
    """
    meta: dict[str, Any] = {}
    for ask in asks:
        for key, value in (ask.meta or {}).items():
            if key in _BY_ASK and isinstance(meta.get(key), dict) and isinstance(value, dict):
                meta[key] = {**meta[key], **cast(dict[str, Any], value)}
            else:
                meta[key] = value
    return {**meta, **beside}


def input_required(
    asks: list[Ask], request_state: str, pages: Pages, *, reads_meta: bool
) -> mcp_types.InputRequiredResult:
    """The modern input request for ``asks``, their ``_meta`` on the result (:func:`asks_meta`)."""
    requests: dict[str, Any] = {
        ask.ask_id: elicit_request(ask, pages, reads_meta=reads_meta) for ask in asks
    }
    meta = asks_meta(asks)
    return mcp_types.InputRequiredResult(
        input_requests=requests,
        request_state=request_state,
        _meta=cast("mcp_types.RequestParamsMeta | None", meta or None),
    )


async def elicit_inline(ctx: Context, ask: Ask, pages: Pages) -> mcp_types.ElicitResult:
    """Put one ask to a legacy client as an elicitation, with the ask's ``_meta``."""
    request = elicit_request(ask, pages, reads_meta=reads_ask_meta(ctx))
    if isinstance(request.params, mcp_types.ElicitRequestURLParams):
        return await ctx.session.elicit_url(
            message=request.params.message,
            url=request.params.url,
            elicitation_id=ask.ask_id,
        )
    return await ctx.session.send_request(request, mcp_types.ElicitResult)


def elicit_document(ask: Ask, pages: Pages, *, reads_meta: bool) -> dict[str, Any]:
    """The elicitation for one ask, as JSON."""
    return elicit_request(ask, pages, reads_meta=reads_meta).model_dump(
        by_alias=True, mode="json", exclude_none=True
    )


def response_parts(response: Any) -> tuple[str, dict[str, Any] | None]:
    """Split an elicitation answer into its action and content."""
    if isinstance(response, mcp_types.ElicitResult):
        return response.action, dict(response.content) if response.content else None
    if isinstance(response, dict):
        action = str(response.get("action", "cancel"))  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
        content = response.get("content")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        return action, dict(content) if isinstance(content, dict) else None  # pyright: ignore[reportUnknownArgumentType]
    return "cancel", None


def response_comment(response: Any) -> str | None:
    """The person's comment on an elicitation answer, from its ``APPROVAL_META``."""
    if isinstance(response, mcp_types.ElicitResult):
        meta: object = response.meta
    elif isinstance(response, dict):
        meta = cast(dict[str, object], response).get("_meta")
    else:
        meta = None
    approval = cast(dict[str, object], meta).get(APPROVAL_META) if isinstance(meta, dict) else None
    said = cast(dict[str, object], approval).get("comment") if isinstance(approval, dict) else None
    return (said.strip() or None) if isinstance(said, str) else None


def answer_response(service: RelayService, ask_id: str, response: Any, *, by: str) -> Ask:
    """Record an elicitation answer to ``ask_id``, its comment included."""
    action, content = response_parts(response)
    return service.answer(ask_id, action, content, by=by, comment=response_comment(response))


def ask_view(ask: Ask, pages: Pages) -> dict[str, Any]:
    """An ask as a client sees it on an operation, with the person's comment if any.

    A URL ask still open carries its one address, ``page``, from ``pages`` (:class:`Pages`).
    An approval of a Slurm package job carries how its CPUs per rank are sized
    (``slurm_cpus``), or why that is not known yet, as its message says.
    """
    shown: dict[str, Any] = {
        "ask_id": ask.ask_id,
        "kind": ask.kind,
        "state": ask.state,
        "message": ask.message,
        "detail": ask_detail(ask),
    }
    if ask.kind == "url":
        if ask.state == "pending" and ask.completed_at is None:
            shown["page"] = pages.page_address(ask)
        shown["completed"] = ask.completed_at is not None
    if comment := (ask.answer or {}).get("comment"):
        shown["comment"] = str(comment)
    if (sized := (ask.meta or {}).get(SIZED_KEY)) is not None:
        shown[SIZED_KEY] = sized
    return shown
