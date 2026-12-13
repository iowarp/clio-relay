"""How relay's tools render: the annotations they carry and an operation as a result."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import mcp_types
from fastmcp.tools import FunctionTool, ToolResult
from fastmcp.utilities.tasks import TaskConfig

from clio_relay.jarvis_plan import TERMINAL
from clio_relay.jobs.records import OperationRecord, OperationState
from clio_relay.site.graph import SIZED_KEY, sized
from clio_relay.surface import held_services, last_known
from clio_relay.surface.endpoints import address
from clio_relay.surface.progress import observation_line
from clio_relay.surface.sealed_text import directives

if TYPE_CHECKING:
    from clio_relay.surface.service import RelayService

OPERATION_META = "ai.iowarp.relay/operation"
SERVICE_META = "ai.iowarp.relay/service"

# Relay acts only on the sites the person registered, each under its own policy, and it
# asks itself for the decisions that policy names (spend, installs, reviews). So its
# world is closed in the MCP sense, and a client that accepts bounded changes without a
# question can run relay calls unattended while relay's own asks still reach the person.
# A read tool never changes anything, so a host may run it in a mode that only reads.
READ = mcp_types.ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)
CHANGE = mcp_types.ToolAnnotations(
    read_only_hint=False, destructive_hint=True, open_world_hint=False
)
START = mcp_types.ToolAnnotations(
    read_only_hint=False, destructive_hint=False, open_world_hint=False
)
TASK_POLL_INTERVAL_MS = 2000


def task_optional(
    fn: Any, name: str, title: str, *, meta: dict[str, Any] | None = None
) -> FunctionTool:
    """A start tool a client of the tasks extension may run as a task."""
    tool = FunctionTool.from_function(
        fn,
        name=name,
        title=title,
        annotations=START,
        meta=meta,
        task=TaskConfig(
            mode="optional", poll_interval=timedelta(milliseconds=TASK_POLL_INTERVAL_MS)
        ),
    )
    # Tasks are the 2026-07-28 extension only. A 2025-11-25 client gets the
    # handle path, so its listing must not claim core task support.
    tool.execution = mcp_types.ToolExecution(task_support="forbidden")
    return tool


def text(value: dict[str, Any]) -> str:
    """``value`` as the JSON a tool's text content shows."""
    return json.dumps(value, indent=2, sort_keys=True, default=str)


def _comments(view: dict[str, Any], *, besides: str | None = None) -> str:
    """Quote what the person said beside their answers, so the model reads it too.

    ``besides`` is an ask whose comment is already quoted (a decline's own).
    """
    asks: list[dict[str, Any]] = view.get("asks") or []
    return "".join(
        f'\n\nThe person {ask["state"]} "{ask["message"]}" and said: {ask["comment"]}'
        for ask in asks
        if ask.get("comment") and ask.get("ask_id") != besides
    )


def _held(view: dict[str, Any], *, submitted: bool = True) -> str:
    """Say what relay did with the site's other running services this job asked about.

    What it did as the job was submitted (``ended`` or ``kept``) is the submit's news:
    a later reply (a cancel's, a describe's) passes ``submitted=False`` and leaves it
    out; the choice stays in ``result.running_services_choice``.
    """
    result: dict[str, Any] = view.get("result") or {}
    choice: dict[str, Any] = result.get(held_services.KEY) or {}
    if not submitted and choice.get("outcome") in held_services.AT_SUBMIT:
        return ""
    return f"\n{choice['said']}" if choice.get("said") else ""


def _sealed(view: dict[str, Any]) -> str:
    """The plan the job's approval seals, its sealed text, the script submitted, the Slurm CPUs.

    For a PSI/J job the sealed text is the job description JARVIS hands PSI/J;
    PSI/J writes the batch script from it at submit, and ``batch_script`` is
    that script, read back from the site.
    """
    line = ""
    described = view.get("script_kind") == "job_description"
    if sha := view.get("plan_sha256"):
        line += f"\nThe plan the approval seals: JARVIS's, sha256 {sha} (sealed_plan)."
    if script := view.get("script_sha256"):
        line += (
            f"\nSealed job description sha256 {script} (script): what JARVIS hands PSI/J. "
            "PSI/J writes the batch script from it at submit."
            if described
            else f"\nSealed batch script sha256 {script} (script)."
        )
    if shown := sized({SIZED_KEY: view.get("slurm_cpus")}):
        line += f"\n{shown}."
    written: dict[str, Any] = view.get("batch_script") or {}
    if written.get("sha256"):
        line += (
            f"\nThe batch script PSI/J wrote at submit: {written.get('path')}, "
            f"sha256 {written['sha256']} (batch_script)."
        )
    if view.get("state") == "awaiting_input" and isinstance(text := view.get("script"), str):
        what = (
            "job description the yes hands PSI/J" if described else "batch script the yes submits"
        )
        line += f"\nThe {what}:\n{text.rstrip()}"
    elif found := directives(str(written.get("text") or "")):
        line += "\nIts directives (the full script is batch_script.text):\n" + "\n".join(found)
    return line


def _summary(view: dict[str, Any], *, submitted: bool = True) -> str:
    declined: dict[str, Any] | None = view.get("declined")
    if declined:
        said = f"\nThe person said: {declined['comment']}" if declined.get("comment") else ""
        return (
            (
                f"Operation {view['operation_id']} on {view['site']} was declined: "
                f"{declined['question']}\n{declined['not_done']}{said}"
            )
            + _held(view)
            + _comments(view, besides=declined.get("ask_id") if said else None)
        )
    result: dict[str, Any] = view.get("result") or {}
    end: dict[str, Any] = result.get("end") or {}
    block: dict[str, Any] | None = view.get("last_known")
    line = f"Operation {view['operation_id']} on {view['site']} "
    if end and OperationState(view["state"]).final:
        line += f"{end['headline']} ({view['state']}"
        own = end.get("application_exit_code")
        if view.get("exit_code") is not None and own is not None and own != view["exit_code"]:
            line += f", JARVIS's exit code {view['exit_code']}, the application's {own}"
        elif view.get("exit_code") is not None:
            line += f", exit code {view['exit_code']}"
        line += f"). {end['sentence']}"
    elif block:
        line += last_known.lead(view["state"], block, view.get("updated_at"))
    else:
        line += f"is {view['state']}"
        if view.get("exit_code") is not None:
            line += f" with exit code {view['exit_code']}"
        failed: dict[str, Any] = result.get("failed_step") or {}
        if failed:
            line += f", but its step {failed.get('package') or 'in the pipeline'} failed"
        line += "."
    line += _held(view, submitted=submitted)
    line += _sealed(view)
    if not OperationState(view["state"]).final:
        seen = observation_line(view)
        if seen:
            line += f"\n{seen}."
    endpoint: dict[str, Any] = result.get("endpoint") or {}
    ports: list[dict[str, Any]] = endpoint.get("ports") or []
    if ports and OperationState(view["state"]).final:
        line += "\nIts endpoint is closed: the service has ended."
        ports = []
    if ports and block:
        line += "\nIts address, as last seen:"
    for port in ports:
        line += f"\n{port['name']}: {address(port)}"
    if ports and block:
        line += (
            "\nWhether the service still answers there can't be told until the site is "
            "reached again."
        )
    elif ports and view["state"] == OperationState.RUNNING.value:
        line += (
            f"\nThe service is ready and keeps running until cancel(operation="
            f"{view['operation_id']!r}) or its job ends; describe(job=...) follows it."
        )
        line += _computing(view)
    raw_logs = result.get("logs")
    logs: dict[str, Any] = cast(dict[str, Any], raw_logs) if isinstance(raw_logs, dict) else {}
    line += logs_text(logs, view["site"])
    install_log = result.get("install_log")
    if isinstance(install_log, str) and install_log and "install log" not in logs:
        line += f"\n\nInstall log: {install_log}."
    unreachable: dict[str, Any] = result.get("service_error") or {}
    if unreachable:
        line += (
            f"\n\nThe service cannot reach this desktop: {unreachable.get('reason')}: "
            f"{unreachable.get('message')}"
        )
    line += crashed_services(result.get("outcomes") or {})
    if view.get("error"):
        line += f"\n\n{view['error'].get('reason')}: {view['error'].get('message')}"
    return line + _comments(view)


_APPLICATION = {"completed": "finished", "failed": "failed", "cancelled": "was cancelled"}


def logs_text(logs: dict[str, Any], site: str) -> str:
    """Show the start and end of each log a job wrote, and where the rest of it is.

    ``logs`` maps a stream (stdout, stderr, the install log) to a window from
    :func:`clio_relay.surface.outputs.window`. A window shows a file's start and
    end; a longer file says its whole size, its path and the ``files_read`` call
    that reads the part between, so nothing it holds is out of the agent's reach.
    """
    line = ""
    for stream, found in logs.items():
        shown: dict[str, Any] = found
        path, size, start = (
            shown.get("path"),
            int(shown.get("size") or 0),
            int(shown.get("from") or 0),
        )
        head = shown.get("head")
        head_to = int(shown.get("head_to") or 0)
        if not size:
            line += f"\n\n{stream}: empty ({path})."
            continue
        if not start:
            line += f"\n\n{stream} ({path}, {size} bytes, whole):\n{shown.get('text') or ''}"
            continue
        if isinstance(head, str) and head_to:
            line += (
                f"\n\n{stream}: its first {head_to} and last {size - start} of {size} bytes. "
                f"The whole file is {path}; "
                f'files_read(site="{site}", op="read", path="{path}", offset={head_to}, '
                f"limit={start - head_to}) reads the part between, up to 4 MiB a call:\n"
                f"{head}\n[… {start - head_to} bytes …]\n{shown.get('text') or ''}"
            )
            continue
        line += (
            f"\n\n{stream}: its last {size - start} of {size} bytes. The whole file is {path}; "
            f'files_read(site="{site}", op="read", path="{path}", offset=0, limit={start}) '
            f"reads the part before this, up to 4 MiB a call:\n{shown.get('text') or ''}"
        )
    return line


def crashed_services(outcomes: dict[str, Any]) -> str:
    """Say which services crashed, apart from how the application itself ended.

    ``outcomes`` is JARVIS's ``jarvis.execution.outcomes.v1``; a service that served
    the steps can crash while the application finishes, and the job still completes.
    """
    services: list[dict[str, Any]] = outcomes.get("services") or []
    crashed = [item for item in services if item.get("outcome") == "crashed"]
    if not crashed:
        return ""
    application: dict[str, Any] = outcomes.get("application") or {}
    state = str(application.get("state") or "")
    said = _APPLICATION.get(state, f"is {state}" if state else "ended")
    line = ""
    for item in crashed:
        name = str(item.get("pkg_id") or item.get("package") or "service")
        when = " while the steps ran" if item.get("during_steps") else ""
        error = f": {item['error']}" if item.get("error") else ""
        line += f"\n\nThe application {said}, but its service {name} crashed{when}{error}"
    return line


def _computing(view: dict[str, Any]) -> str:
    """Name the compute steps still running beside a ready service, and how to wait for them."""
    card: dict[str, Any] = view.get("job") or {}
    items: list[dict[str, Any]] = card.get("components") or []
    running = [
        str(item.get("label") or item.get("id"))
        for item in items
        if item.get("role") == "compute" and item.get("state") not in TERMINAL
    ]
    if not running or "until" in view:
        return ""
    return (
        f"\nIts compute steps ({', '.join(running)}) still run; serve(service="
        f"{view['operation_id']!r}, until='steps') waits for them to end, as a task, "
        "and returns their result."
    )


def operation_result(view: dict[str, Any], *, submitted: bool = True) -> ToolResult:
    """Render an operation. A failed job is an error result; a cancelled or declined one is not.

    So is a service relay could not bring to the desktop, though its job runs on.
    ``submitted`` is False for a reply that did not start or submit the job (a
    cancel's, a describe's): it leaves out what was done as the job was submitted.
    """
    result: dict[str, Any] = view.get("result") or {}
    unreachable = bool(result.get("service_error")) and not result.get("ready_at")
    return ToolResult(
        content=[mcp_types.TextContent(type="text", text=_summary(view, submitted=submitted))],
        structured_content=view,
        meta={OPERATION_META: view["operation_id"]},
        is_error=view["state"] == OperationState.FAILED.value or unreachable,
    )


def record_result(
    service: RelayService, record: OperationRecord, *, submitted: bool = True
) -> ToolResult:
    """Render an operation, with a service's panel data in ``_meta`` only (RL22)."""
    result = operation_result(service.view(record), submitted=submitted)
    if record.kind == "serve":
        ui = service.serve_hook.ui_data(record)
        if ui is not None:
            result.meta = {**(result.meta or {}), SERVICE_META: ui}
    return result


def cancel_result(service: RelayService, record: OperationRecord) -> ToolResult:
    """Render a cancel's or stop's reply: it did not submit the job (``submitted=False``)."""
    return record_result(service, record, submitted=False)
