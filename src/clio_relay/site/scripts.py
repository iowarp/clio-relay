"""The POSIX ``sh`` scripts the site layer runs on a site's login node.

Each verb is one shell call (over ``ssh``, or where the worker runs) that runs
one of these scripts with ``sh``, sent on standard input (see
:func:`clio_relay.adapters.ssh.process.framed`).
They print sections that start with an ``@@name`` line, so one round trip
returns everything a verb needs. They use only POSIX ``sh`` and the tools every
Linux and macOS host has.

The site keeps relay's directory ``R`` (``remote_dir``, under the home
directory unless absolute)::

    R/content/cas/sha256/<2 hex>/<digest>   inputs, by content (RL16)
    R/psij/<hash>/                          PSI/J's launcher scripts
    R/incoming/<operation>.<call>/          one call's uploads on their way in
    R/jobs/<operation>/                     the job record (RL17)

The job directory holds ``spec.json``, ``inputs.json``, ``scheduler``,
``submit.sh`` or ``supervise.sh`` and ``child.sh``, ``submit.out``,
``submit.err``, ``submit.rc``, ``states`` (one ``<time> <state> <detail>`` line
per change), ``cancel`` once cancelled, and ``final`` once the job ended.

A package job is JARVIS's instead (``scheduler`` says ``jarvis``): the
directory holds ``relay.pipeline.yaml`` and ``relay-jarvis.sh`` from
:mod:`clio_relay.jarvis_submit`, and the handle ``ppl submit`` printed. The
execution lives in the JARVIS install that submitted it (``R/jarvis-cd/installs``), with
its pipelines and outputs in the site's JARVIS state ``R/jarvis``; its record is the job record.
"""

from __future__ import annotations

import posixpath
import shlex
from collections.abc import Iterable, Sequence
from pathlib import PurePosixPath

from clio_relay import jarvis_graph, jarvis_submit
from clio_relay.adapters import sched_info
from clio_relay.jarvis_installs import root_lines
from clio_relay.jarvis_remote import ENTER_JOB, FRESH
from clio_relay.login_load import BATCH_HINT_SH
from clio_relay.site import graph as site_graph
from clio_relay.site import store

SCHEDULER_COMMANDS: tuple[tuple[str, str], ...] = (
    ("slurm", "sbatch"),
    ("pbs", "qsub"),
    ("lsf", "bsub"),
    ("cobalt", "cqsub"),
)

# Files relay keeps in a job directory. They are not outputs.
INTERNAL_FILES = frozenset(
    {
        "spec.json",
        "inputs.json",
        "scheduler",
        "submit.sh",
        "submit.out",
        "submit.err",
        "submit.rc",
        "supervise.sh",
        "supervisor.log",
        "child.sh",
        "states",
        "cancel",
        "final",
        "exit_code",
        "pid",
        "child_pid",
        "signalled",
        "inputs.dropped",
        *jarvis_submit.SITE_FILES,
    }
)

q = shlex.quote


def root_expression(remote_dir: str) -> str:
    """Return a shell expression for relay's directory on the site."""
    path = remote_dir.rstrip("/") or "/"
    if path.startswith("/"):
        return q(path)
    if path.startswith("~/"):
        path = path[2:]
    return f'"$HOME"/{q(path)}'


_PRELUDE = (
    FRESH
    + """\
ts() { date -u +%Y-%m-%dT%H:%M:%SZ; }
sha() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | cut -d' ' -f1
  fi
}
cas() { printf '%s/content/cas/sha256/%s/%s' "$R" "$(printf %s "$1" | cut -c1-2)" "$1"; }
"""
)

# The job and upload directories, and their parents when the job seems missing.
_SEE_JOB = '[ -d "$J" ] || fresh "$R/jobs"\nfresh "$J" "$I"\n'


def _head(remote_dir: str, operation_id: str | None = None, upload: str | None = None) -> str:
    lines = [f"R={root_expression(remote_dir)}"]
    if operation_id is not None:
        lines.append(f'J="$R/jobs/"{q(operation_id)}')
        lines.append(f'I="$R/incoming/"{q(upload or operation_id)}')
    see = _SEE_JOB if operation_id is not None else ""
    return "\n".join(lines) + "\n" + _PRELUDE + see


def _detect(choice: str) -> str:
    if choice != "auto":
        return f'S={q(choice)}\nprintf "%s\\n" "@@scheduler $S"\n'
    lines = ["S=none"]
    for name, command in reversed(SCHEDULER_COMMANDS):
        lines.append(f"command -v {command} >/dev/null 2>&1 && S={name}")
    lines.append('printf "%s\\n" "@@scheduler $S"')
    return "\n".join(lines) + "\n" + BATCH_HINT_SH


def check_script(
    remote_dir: str,
    operation_id: str,
    scheduler: str,
    digests: Iterable[str],
    *,
    upload: str | None = None,
) -> str:
    """Before a submit: the root, the scheduler, which inputs the site has, any submission.

    ``upload`` names this call's own upload directory under ``R/incoming`` (the
    operation's id when not given): two calls for one operation, in any process,
    never share or remove each other's.
    """
    have = "\n".join(
        f'c=$(cas {q(digest)}); fresh "${{c%/*}}"; [ -f "$c" ] && echo "@@have {digest}"'
        for digest in sorted(set(digests))
    )
    return (
        _head(remote_dir, operation_id, upload)
        + 'printf "%s\\n" "@@root $R"\n'
        + _detect(scheduler)
        + f"{have}\n"
        + 'if [ -f "$J/submit.rc" ]; then printf "%s\\n" "@@rc $(cat "$J/submit.rc")"; '
        + 'echo "@@out"; cat "$J/submit.out" 2>/dev/null; echo; '
        + 'printf "%s\\n" "@@used $(cat "$J/scheduler" 2>/dev/null)"; fi\n'
        + 'mkdir -p "$I" && echo "@@ready"\n'
    )


def submit_script(
    remote_dir: str,
    operation_id: str,
    *,
    blobs: Sequence[str],
    inputs: Sequence[tuple[str, str]],
    job_files: Sequence[str],
    launcher_dir: str | None,
    launcher_files: Sequence[str],
    submit_command: str,
    upload: str | None = None,
    mode: str = "submit",
) -> str:
    """Move the uploads into place, link the inputs and submit, once (RL16, RL17).

    A plan keeps no ``states`` and no ``submit.*``; a check runs in the uploads.
    """
    move_blobs = "\n".join(
        f"""f="$I"/{q(d)}
if [ -f "$f" ]; then
  got=$(sha "$f")
  if [ -n "$got" ] && [ "$got" != {q(d)} ]; then echo "@@corrupt {d}"; rm -f "$f"
  else c=$(cas {q(d)}); mkdir -p "$(dirname "$c")"; mv -f "$f" "$c"; chmod 444 "$c"; fi
fi"""
        for d in blobs
    )
    launcher = ""
    if launcher_dir is not None:
        copies = " && ".join(f'cp "$I"/{q(name)} "$L.$$"/' for name in launcher_files)
        launcher = f"""L="$R/psij"/{q(launcher_dir)}
if [ ! -d "$L" ]; then
  mkdir -p "$L.$$" && {copies} && chmod 755 "$L.$$"/* && mv "$L.$$" "$L" 2>/dev/null
  # If another submit installed it first, mv put this copy inside theirs.
  rm -rf "$L.$$" "$L/${{L##*/}}.$$"
fi
"""
    moves = "\n".join(f'  mv -f "$I"/{q(name)} "$J"/{q(name)}' for name in job_files)
    links = "\n".join(
        f"""  c=$(cas {q(digest)}); t="$J"/{q(name)}; fresh "${{c%/*}}"
  if [ ! -f "$c" ]; then echo "@@missing {digest}"; ok=0
  else mkdir -p "$(dirname "$t")"; rm -f "$t"; ln "$c" "$t" 2>/dev/null || cp "$c" "$t"; fi"""
        for name, digest in inputs
    )
    where = "$I" if mode == "check" else "$J"
    head = (
        _head(remote_dir, operation_id, upload)
        + f'umask 077\nmkdir -p "{where}" "$R/content/cas/sha256" "$R/psij"\n'
        + f"{move_blobs}\n{launcher}"
    )
    answer = "$J/submit" if mode == "submit" else "$I/submit"
    run = f'(cd "{where}" && {submit_command}) </dev/null >"{answer}.out" 2>"{answer}.err"'
    tail = (
        f'echo "@@out"; cat "{answer}.out" 2>/dev/null; echo\n'
        f'echo "@@err"; cat "{answer}.err" 2>/dev/null; echo\n'
        'rm -rf "$I"\n'
    )
    if mode != "submit":
        stage = "" if mode == "check" else f"{moves}\n{links}\n"
        return (
            head + f'ok=1\n{stage}[ "$ok" = 1 ] && {{ {run}; printf "%s\\n" "@@rc $?"; }}\n' + tail
        )
    return (
        # A dropped connection must not stop a submit between the scheduler's answer
        # and the record of it.
        "trap '' HUP PIPE\n"
        + head
        + 'if [ -f "$J/submit.rc" ] && [ "$(cat "$J/submit.rc")" != 0 ]; then\n'
        + '  rm -f "$J/submit.rc"; rmdir "$J/.submit.lock" 2>/dev/null\nfi\n'
        + 'if mkdir "$J/.submit.lock" 2>/dev/null; then\n'
        + "  ok=1\n"
        + f"{moves}\n{links}\n"
        + '  if [ "$ok" = 1 ]; then\n'
        + '    printf "%s\\n" "$(ts) submitted" >> "$J/states"\n'
        + f"    {run}\n"
        + '    printf "%s\\n" "$?" > "$J/submit.rc.tmp"\n'
        + '    mv -f "$J/submit.rc.tmp" "$J/submit.rc"\n'
        + '  else rmdir "$J/.submit.lock"; fi\n'
        + "else\n"
        + "  n=0\n"
        + '  while [ ! -f "$J/submit.rc" ] && [ $n -lt 600 ]; do\n'
        + '    sleep 1; fresh "$J"; n=$((n+1))\n  done\n'
        + "fi\n"
        + 'if [ -f "$J/submit.rc" ]; then printf "%s\\n" "@@rc $(cat "$J/submit.rc")"; fi\n'
        + tail
    )


DETACHED_SUBMIT = (
    "if command -v setsid >/dev/null 2>&1; then "
    '(setsid sh "$J/supervise.sh" </dev/null >"$J/supervisor.log" 2>&1 &); '
    'else (nohup sh "$J/supervise.sh" </dev/null >"$J/supervisor.log" 2>&1 &); fi; '
    'n=0; while [ ! -s "$J/pid" ] && [ $n -lt 300 ]; do '
    "sleep 0.1 2>/dev/null || sleep 1; n=$((n+1)); done; "
    '[ -s "$J/pid" ] && printf "%s\\n" "pid:$(cat "$J/pid")"'
)


def supervise_script(job_dir: PurePosixPath) -> str:
    """The supervisor of a job on a host with no scheduler (RL17)."""
    return f"""#!/bin/sh
J={q(str(job_dir))}
cd "$J" || exit 1
ts() {{ date -u +%Y-%m-%dT%H:%M:%SZ; }}
printf '%s\\n' "$$" > pid.tmp && mv -f pid.tmp pid
if [ -e cancel ]; then
  echo 143 > exit_code.tmp && mv -f exit_code.tmp exit_code
  exit 0
fi
if command -v setsid >/dev/null 2>&1; then setsid sh "$J/child.sh" & else sh "$J/child.sh" & fi
child=$!
printf '%s\\n' "$child" > child_pid
printf '%s\\n' "$(ts) running pid $child" >> states
wait $child
ec=$?
printf '%s\\n' "$ec" > exit_code.tmp && mv -f exit_code.tmp exit_code
"""


def child_script(
    *,
    directory: PurePosixPath,
    executable: str,
    arguments: Sequence[str],
    environment: dict[str, str],
    inherit_environment: bool,
    stdin_path: PurePosixPath | None,
    stdout_path: PurePosixPath,
    stderr_path: PurePosixPath,
) -> str:
    """The job itself, for the supervisor to start."""
    command = shlex.join([executable, *arguments])
    if inherit_environment:
        exports = "".join(f"export {name}={q(value)}\n" for name, value in environment.items())
        launch = f"exec {command}"
    else:
        exports = ""
        pairs = " ".join(q(f"{name}={value}") for name, value in environment.items())
        launch = f"exec env -i {pairs} {command}"
    stdin = q(str(stdin_path)) if stdin_path is not None else "/dev/null"
    return f"""#!/bin/sh
cd {q(str(directory))} || exit 1
{exports}{launch} <{stdin} >{q(str(stdout_path))} 2>{q(str(stderr_path))}
"""


# Inputs are hard links into the content store, so an input the job left alone is
# not an output. One the job replaced has a single link and is listed.
_LISTING = 'echo "@@outputs"; find . -type f -links 1 -exec wc -c {} + 2>/dev/null\n'


def _mtime_expr(target: str) -> str:
    return f"$(stat -c %Y {target} 2>/dev/null || stat -f %m {target} 2>/dev/null)"


def status_script(
    job_dir: str,
    *,
    mode: str,
    status_command: str | None,
    native_id: str | None,
    accounting_command: str | None = None,
) -> str:
    """One poll: the record, then the scheduler or the supervisor (RL17).

    ``accounting_command`` runs only when the queue no longer lists the job and
    the job wrote no exit code, as the last evidence of how it ended.
    """
    body = f"J={q(job_dir)}\n" + ENTER_JOB
    body += 'if [ -f final ]; then echo "@@final"; cat final; echo\n' + _LISTING + "exit 0; fi\n"
    body += 'echo "@@last"; tail -n 1 states 2>/dev/null\n'
    body += 'echo "@@inputs"; cat inputs.json 2>/dev/null; echo\n'
    if mode == "scheduler" and status_command is not None and native_id is not None:
        ec = q(native_id + ".ec")
        nf = q(native_id + ".nodefile")
        body += (
            f"out=$({status_command} 2>&1 </dev/null); rc=$?\n"
            'printf "%s\\n" "@@schedrc $rc"; echo "@@sched"; printf "%s\\n" "$out"\n'
            f'echo "@@ec"; cat {ec} 2>/dev/null; echo\n'
            f'if [ -s {ec} ]; then printf "%s\\n" "@@ec_mtime {_mtime_expr(ec)}"; '
            f'elif [ -s signalled ]; then printf "%s\\n" "@@ec_mtime {_mtime_expr("signalled")}"; '
            "fi\n"
            f'[ -e {nf} ] && printf "%s\\n" "@@start_mtime {_mtime_expr(nf)}"\n'
            '[ -s signalled ] && printf "%s\\n" "@@signalled $(cat signalled)"\n'
        )
        if accounting_command is not None:
            body += (
                f"if {{ [ ! -s {ec} ] || [ -s signalled ]; }} && ! printf '%s\\n' \"$out\" | "
                f"awk '{{print $1}}' | grep -qxF {q(native_id)}; then\n"
                f'  echo "@@acct"; {accounting_command} 2>/dev/null </dev/null; echo\n'
                "fi\n"
            )
    else:
        body += (
            'echo "@@exit"; cat exit_code 2>/dev/null; echo\n'
            f'[ -s exit_code ] && printf "%s\\n" "@@ec_mtime {_mtime_expr("exit_code")}"\n'
            f'[ -s child_pid ] && printf "%s\\n" "@@start_mtime {_mtime_expr("child_pid")}"\n'
            "pid=$(cat pid 2>/dev/null)\n"
            'if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then echo "@@alive"; fi\n'
            '[ -s child_pid ] && echo "@@started"\n'
        )
    body += '[ -e cancel ] && echo "@@cancel"\n'
    body += "exit 0\n"
    return body


def drop_inputs_script(job_dir: str, root: str, inputs: Sequence[store.StagedInput]) -> str:
    """Once a JARVIS job ended: drop spent and transient inputs from the content store."""
    return (
        f"J={q(job_dir)}\n"
        + 'cd "$J" || exit 3\n'
        + FRESH
        + store.drop_script(root, inputs)
        + ": > inputs.dropped\n"
    )


def record_script(
    job_dir: str,
    line: str,
    *,
    final: bool,
    root: str | None = None,
    inputs: Sequence[store.StagedInput] = (),
) -> str:
    """Append a state change. With ``final``, standard input becomes the ``final`` file.

    A final record also drops spent and transient inputs from the content store
    (see :mod:`clio_relay.site.store`).
    """
    body = f"J={q(job_dir)}\n" + 'cd "$J" || exit 3\n'
    if final:
        body += "cat > final.tmp && mv -f final.tmp final\n"
    body += f"printf '%s %s\\n' \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\" {q(line)} >> states\n"
    if final and root is not None and inputs:
        body += FRESH + store.drop_script(root, inputs)
    if final:
        body += _LISTING
    return body


def cancel_script(job_dir: str, *, cancel_command: str | None) -> str:
    """Mark the job cancelled and stop it."""
    body = (
        f"J={q(job_dir)}\n"
        + ENTER_JOB
        + '[ -f final ] && { echo "@@final"; exit 0; }\n'
        + ": > cancel\n"
        + "printf '%s cancel requested\\n' \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\" >> states\n"
    )
    if cancel_command is not None:
        body += (
            f'out=$({cancel_command} 2>&1 </dev/null); printf "%s\\n" "@@rc $?"\n'
            'printf "%s\\n" "$out"\n'
        )
    else:
        body += (
            "c=$(cat child_pid 2>/dev/null)\n"
            'if [ -n "$c" ]; then\n'
            '  kill -TERM -- "-$c" 2>/dev/null || kill -TERM "$c" 2>/dev/null\n'
            "fi\n"
            'echo "@@rc 0"\n'
        )
    return body


def find_script(remote_dir: str, operation_id: str, scheduler: str | None = None) -> str:
    """Find a submission from its job directory, which is named by the operation (RL17).

    With ``scheduler`` (the site's setting) it also says which scheduler the site has.
    """
    return (
        _head(remote_dir, operation_id)
        + 'printf "%s\\n" "@@root $R"\n'
        + (_detect(scheduler) if scheduler else "")
        + 'if [ -f "$J/submit.rc" ]; then printf "%s\\n" "@@rc $(cat "$J/submit.rc")"; '
        + 'printf "%s\\n" "@@used $(cat "$J/scheduler" 2>/dev/null)"; '
        + 'echo "@@out"; cat "$J/submit.out" 2>/dev/null; echo; fi\n'
    )


def graph_script(remote_dir: str, jarvis: str = "", graph: str = "") -> str:
    """Print where JARVIS keeps the site's record, its net report, its graph's proposals
    and the per-node facts the person confirmed.

    ``jarvis rg net show +json``, ``jarvis rg proposals +json`` and ``jarvis rg
    nodefacts show +json`` only read, so they are safe on a login host. The net
    report names the one graph JARVIS reads (``graph_status``). They need the
    site's JARVIS root set up
    (:data:`clio_relay.jarvis_installs.SETUP_SCRIPT`).
    ``jarvis`` is the site's ``jarvis`` setting; empty is relay's pin.
    ``graph`` is the site's ``jarvis_graph`` setting; empty is the graph the site
    publishes as ``$JARVIS_RESOURCE_GRAPH``, else the home's own
    (:data:`jarvis_submit.GRAPH_LOOKUP`). ``@@graph_source`` says which.
    """
    home = remote_dir.rstrip("/") or "/"
    return (
        jarvis_submit.graph_lines(home, graph, root_expression)
        + f"D={root_expression(jarvis_submit.site_decisions(home))}\n"
        + root_lines(home, jarvis, root_expression)
        + 'printf "%s\\n" "@@graph_path $G" "@@graph_source $GS" "@@site_home $SH" '
        '"@@decisions_path $D"\n'
        'if [ -n "$G" ] && [ -f "$G" ] && [ -r "$G" ]; then\n'
        '  BP=; [ -x "${JB%/*}/python" ] && BP="${JB%/*}/python"\n'
        '  [ -z "$BP" ] && BP=$(command -v python3 2>/dev/null || true)\n'
        '  if [ -n "$BP" ]; then\n'
        '    echo "@@billing"\n'
        f'    "$BP" -c {q(site_graph.BILLING_PY)} "$G" </dev/null 2>/dev/null || true\n'
        "  fi\n"
        "fi\n"
        'if [ -x "$JB" ] && [ -f "$R/jarvis_config.yaml" ]; then\n'
        "  JP=\n"
        "  JB_BASE=${JB%/bin/jarvis}\n"
        '  for cand in "$JB_BASE/tools/jarvis-cd/bin/python" '
        '"$JB_BASE/uv-tools/jarvis-cd/bin/python" "${JB%/*}/python"; do\n'
        '    if [ -x "$cand" ]; then JP="$cand"; break; fi\n'
        "  done\n"
        '  if [ -z "$JP" ]; then\n'
        '    shb=$(head -n 1 "$JB" 2>/dev/null '
        '| sed -n "s/^#![[:space:]]*\\([^[:space:]]*\\).*/\\1/p")\n'
        '    case ${shb##*/} in python*) [ -x "$shb" ] && JP="$shb" ;; esac\n'
        "  fi\n"
        '  if [ -n "$JP" ]; then\n'
        '    JPV=$("$JP" -c \'import sys; print(".".join(map(str, sys.version_info[:3])))\' '
        "</dev/null 2>/dev/null) || JPV=\n"
        '    [ -n "$JPV" ] && printf "%s\\n" "@@jarvis_python $JPV"\n'
        "  fi\n"
        + jarvis_graph.NO_BUILTIN
        + 'T=; command -v timeout >/dev/null 2>&1 && T="timeout 60"\n'
        'echo "@@graph"\n'
        'JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
        '$T "$JB" rg net show +json </dev/null 2>&1\n'
        'echo "@@proposals"\n'
        'JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
        '$T "$JB" rg proposals +json </dev/null 2>&1\n'
        'echo "@@node_facts"\n'
        'JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
        '$T "$JB" rg nodefacts show +json </dev/null 2>&1\n'
        "fi\n"
    )


def graph_collect_command(
    remote_dir: str, scheduler: str, jarvis: str = "", graph: str = ""
) -> list[str]:
    """Return the ``exec`` argv that submits relay's network collection on ``scheduler``.

    It writes relay's collection package (:mod:`clio_relay.jarvis_graph`) and
    :func:`jarvis_submit.graph_pipeline` under the site home's JARVIS site directory, registers the
    package in the site's JARVIS root, and runs ``jarvis ppl submit``, with the
    site graph in the site's JARVIS root,
    printing JARVIS's handle as JSON. An argument after the argv's own (``$1``)
    is the queue the job goes to; with none, the scheduler's default. ``graph``
    is the site's ``jarvis_graph`` setting. Without a named graph, JARVIS writes
    what it collects into relay's own graph. Beside a named graph (the site's
    ``$JARVIS_RESOURCE_GRAPH``, or the setting's) it writes nothing there: what it
    collects becomes proposals in relay's site home, which the person confirms
    into that one graph (:func:`graph_confirm_command`).
    """
    home = remote_dir.rstrip("/") or "/"
    pipeline = jarvis_submit.render_pipeline(jarvis_submit.graph_pipeline(scheduler))
    # The scheduler block is the pipeline's last mapping, so a partition line ends it.
    queue = (
        'case "${1:-}" in\n'
        '  "") ;;\n'
        '  *[!A-Za-z0-9_.-]*) printf "%s\\n" "not a queue name: $1" >&2; exit 64 ;;\n'
        '  *) printf \'  partition: %s\\n\' "$1" >> "$S/site_net.yaml" ;;\n'
        "esac\n"
        if scheduler not in ("", "none")
        else ""
    )
    # Relay's own collection files stay under the site home, even beside a published graph.
    site = posixpath.dirname(jarvis_submit.site_graph(home))
    script = (
        f"S={root_expression(site)}\n"
        + root_lines(home, jarvis, root_expression)
        + _SET_UP
        + jarvis_submit.graph_lines(home, graph, root_expression)
        + jarvis_graph.write_lines('"$S"')
        + f'printf %s {q(pipeline)} > "$S/site_net.yaml"\n'
        + queue
        + 'mkdir -p "$SH"\n'
        + 'JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
        'exec "$JB" ppl submit "$S/site_net.yaml" +json\n'
    )
    return ["sh", "-c", script, "site_net"]


def graph_confirm_command(
    remote_dir: str, section: str, source: str, jarvis: str = "", graph: str = ""
) -> list[str]:
    """Return the ``exec`` argv that writes one proposed section into the site's one graph.

    ``jarvis rg confirm`` splices ``section``, as the ``source`` proposal has it,
    alone into the graph JARVIS reads, keeping every other byte, the file's mode
    and its owner. A person who cannot write the cluster's file gets a full copy
    of it with the section, which JARVIS then reads instead. Run it once the
    person agrees to that proposal. ``graph`` is the site's ``jarvis_graph`` setting.
    """
    home = remote_dir.rstrip("/") or "/"
    script = (
        root_lines(home, jarvis, root_expression)
        + jarvis_submit.graph_lines(home, graph, root_expression)
        + 'mkdir -p "$SH"\n'
        + 'JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
        'exec "$JB" rg confirm "$1" source="$2" +json\n'
    )
    return ["sh", "-c", script, "graph_confirm", section, source]


def _jarvis_env(home: str, jarvis: str, graph: str = "") -> str:
    """Shell lines that name relay's JARVIS (``JB``) and the site's JARVIS record."""
    return (
        jarvis_submit.graph_lines(home, graph, root_expression)
        + f"D={root_expression(jarvis_submit.site_decisions(home))}\n"
        f"SR={root_expression(posixpath.join(home, jarvis_submit.SPACK_DIR))}\n"
        + root_lines(home, jarvis, root_expression)
    )


# The JARVIS root (``$R``) of the install at relay's pin is set up by relay's setup
# (jarvis_installs), without jarvis-cd's builtin; every call leaves builtin out too.
_SET_UP = (
    '[ -x "$JB" ] && [ -f "$R/jarvis_config.yaml" ] '
    '|| { echo "JARVIS is not set up on this site yet" >&2; exit 69; }\n' + jarvis_graph.NO_BUILTIN
)


_JARVIS_EXPORTS = (
    'mkdir -p "$SH" 2>/dev/null\n'
    'export JARVIS_ROOT="$R" JARVIS_RESOURCE_GRAPH="$JG" JARVIS_SITE_HOME="$SH" '
    'JARVIS_SPACK_DECISIONS="$D"\n'
    'if [ -x "$SR/bin/spack" ]; then export JARVIS_SPACK_ROOT="$SR"; fi\n'
)


def jarvis_command(remote_dir: str, jarvis: str = "", graph: str = "") -> list[str]:
    """Return the ``exec`` argv prefix that runs relay's JARVIS with the site's record.

    The caller appends JARVIS's own arguments (``sched info +json``, ``spack
    prepare ... +json``, ``rg skill show NAME +json``, ``rg net set ...``). It
    exports the site graph (the published one when ``graph`` names it), the
    decisions file, the site's JARVIS root and,
    when it has ``bin/spack``, the site's JARVIS Spack, as every relay job does.
    """
    home = remote_dir.rstrip("/") or "/"
    script = _jarvis_env(home, jarvis, graph) + _SET_UP + _JARVIS_EXPORTS + 'exec "$JB" "$@"\n'
    return ["sh", "-c", script, "jarvis"]


def sched_script(
    remote_dir: str, jarvis: str = "", graph: str = "", *, scheduler_only: bool = False
) -> str:
    """Print ``jarvis sched info +json`` under ``@@sched`` when JARVIS is placed.

    JARVIS reads the scheduler, the MPI candidates, the network and the site
    skills itself, with light reads only, so it is safe on a login host. Without
    JARVIS it prints ``@@nosched``. ``scheduler_only`` asks JARVIS for the
    scheduler's facts alone (``+scheduler_only``: no Spack, modules or graph).
    """
    home = remote_dir.rstrip("/") or "/"
    only = " +scheduler_only" if scheduler_only else ""
    return (
        "(\n"
        + _jarvis_env(home, jarvis, graph)
        + 'if [ -x "$JB" ] && [ -f "$R/jarvis_config.yaml" ]; then\n'
        + "  "
        + jarvis_graph.NO_BUILTIN
        + '  T=; command -v timeout >/dev/null 2>&1 && T="timeout 90"\n'
        + "  "
        + _JARVIS_EXPORTS.replace("\nif", "\n  if")
        + '  echo "@@sched"\n'
        f'  $T "$JB" sched info{only} +json </dev/null 2>&1\n'
        "else\n"
        '  echo "@@nosched"\n'
        "fi\n"
        ")\n"
    )


def describe_script(
    scheduler: str,
    remote_dir: str | None = None,
    jarvis: str = "",
    graph: str = "",
    *,
    scheduler_only: bool = False,
) -> str:
    """Report the host, JARVIS's site graph and JARVIS's scheduler facts.

    Short reads only. The graph part is :func:`graph_script` and the scheduler
    part :func:`sched_script`, when ``remote_dir`` is given. On Slurm it also
    prints the queue names and the ``sinfo`` lines JARVIS's ``sched info``
    reads (:data:`sched_info.SINFO_FORMAT`), so a site where relay has not
    placed JARVIS yet still has its partitions. ``scheduler_only`` is a site
    look's script: JARVIS's scheduler facts alone, with no graph part.
    """
    queues = (
        'T_ACCT=; command -v timeout >/dev/null 2>&1 && T_ACCT="timeout 5"\n'
        'case "$S" in\n'
        'slurm) echo "@@queues"; sinfo -h -o %R 2>/dev/null\n'
        f'  echo "@@sinfo"; sinfo --noheader --format={q(sched_info.SINFO_FORMAT)} 2>/dev/null\n'
        "  if command -v sacctmgr >/dev/null 2>&1; then\n"
        '    echo "@@accounts"\n'
        '    $T_ACCT sacctmgr -n -P show assoc user="$(whoami 2>/dev/null || id -un)" '
        'format=account 2>/dev/null | cut -d"|" -f1 | sort -u\n'
        "  fi ;;\n"
        "pbs) echo \"@@queues\"; qstat -Q 2>/dev/null | awk 'NR>2 {print $1}'\n"
        "  if command -v projects >/dev/null 2>&1; then\n"
        '    echo "@@accounts"; $T_ACCT projects 2>/dev/null | tr " " "\\n" | sort -u\n'
        "  fi ;;\n"
        "lsf) if command -v bugroup >/dev/null 2>&1; then\n"
        "    echo \"@@accounts\"; $T_ACCT bugroup 2>/dev/null | awk 'NR>1 {print $1}' | sort -u\n"
        "  fi ;;\n"
        "esac\n"
    )
    jarvis_part = ""
    if remote_dir is not None and scheduler_only:
        jarvis_part = sched_script(remote_dir, jarvis, graph, scheduler_only=True)
    elif remote_dir is not None:
        # sched info first: it records the scheduler's cpu proposal the graph part lists.
        jarvis_part = sched_script(remote_dir, jarvis, graph) + graph_script(
            remote_dir, jarvis, graph
        )
    return (
        jarvis_part + 'printf "%s\\n" "@@host $(hostname 2>/dev/null)"\n'
        'printf "%s\\n" "@@os $(uname -s 2>/dev/null)"\n'
        'printf "%s\\n" "@@machine $(uname -m 2>/dev/null)"\n'
        'printf "%s\\n" "@@cpus $(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null)"\n'
        'printf "%s\\n" "@@home $HOME"\n' + _detect(scheduler) + queues
    )


def relay_jarvis(
    command: Sequence[str], remote_dir: str, jarvis: str = "", graph: str = ""
) -> list[str]:
    """Return ``command`` with a bare ``jarvis`` program run as relay's JARVIS.

    ``jarvis`` in ``exec`` names relay's JARVIS with the site's record
    (:func:`jarvis_command`), at the start or after the login-load wrapper
    (:func:`clio_relay.login_load.light_argv`). The arguments after it reach
    JARVIS as ``"$@"``, never parsed by a shell. Any other command is unchanged.
    """
    argv = list(command)
    at = 4 if argv[:2] == ["sh", "-c"] and argv[3:4] == ["clio-light"] else 0
    if argv[at : at + 1] != ["jarvis"]:
        return argv
    return [*argv[:at], *jarvis_command(remote_dir, jarvis, graph), *argv[at + 1 :]]


_FIND_PROGRAM = (
    'case "$1" in */*) ;; *)\n'
    '  case "$(command -v -- "$1" 2>/dev/null)" in /*) ;; *)\n'
    "    if command -v bash >/dev/null 2>&1; then\n"
    '      set -- bash -lc \'"$@"\' relay-exec "$@"\n'
    "    fi ;;\n"
    "  esac ;;\n"
    "esac\n"
    'exec "$@"\n'
)


def _program_index(argv: Sequence[str]) -> int:
    """Return where the program sits in ``argv``: past the light wrapper and ``env NAME=VALUE``."""
    at = 4 if argv[:2] == ["sh", "-c"] and argv[3:4] == ["clio-light"] else 0
    if argv[at : at + 1] == ["env"]:
        at += 1
        while at < len(argv) and "=" in argv[at] and not argv[at].startswith("-"):
            at += 1
    return at


def found_program(command: Sequence[str], remote_dir: str | None = None) -> list[str]:
    """Return ``command`` with its program found the way a person's login finds it.

    A bare program that is not a file on the non-login ``PATH``, such as Lmod's
    ``module`` shell function or a Spack a login profile puts on the ``PATH``,
    runs in a login shell, which defines it; the login shell gets the arguments
    as ``"$@"``, so it never parses them again. This holds for the program
    after the light wrapper (:func:`clio_relay.login_load.light_argv`) and after
    ``env NAME=VALUE`` too. With ``remote_dir``, a bare ``spack`` is relay's
    Spack (``<remote_dir>/spack``, ``facts.jarvis.spack_root``) when it is there,
    as a bare ``jarvis`` is relay's JARVIS.
    """
    argv = list(command)
    at = _program_index(argv)
    if at >= len(argv) or "/" in argv[at]:
        return argv
    spack = ""
    if remote_dir is not None:
        home = remote_dir.rstrip("/") or "/"
        spack = (
            f"SR={root_expression(posixpath.join(home, jarvis_submit.SPACK_DIR))}\n"
            'if [ "$1" = spack ] && [ -x "$SR/bin/spack" ]; then\n'
            '  shift; set -- "$SR/bin/spack" "$@"\n'
            "fi\n"
        )
    return [*argv[:at], "sh", "-c", spack + _FIND_PROGRAM, "relay-exec", *argv[at:]]


def exec_script(
    command: Sequence[str], remote_dir: str | None = None, jarvis: str = "", graph: str = ""
) -> str:
    """Run one command from the home directory, stopped when relay lets go.

    Relay holds the session's standard input open. When it closes, because the
    call ended, timed out or was cancelled, or the connection dropped, the
    watchdog stops the command's process group.

    The program is found as :func:`found_program` says. With ``remote_dir``, a
    bare ``jarvis`` is relay's JARVIS (:func:`relay_jarvis`).
    """
    if remote_dir is not None:
        command = relay_jarvis(command, remote_dir, jarvis, graph)
    joined = shlex.join(found_program(command, remote_dir))
    return (
        'cd "$HOME" 2>/dev/null\n'
        f"set -- {joined}\n"
        "exec 3<&0\n"
        "if command -v setsid >/dev/null 2>&1; then\n"
        '  setsid "$@" </dev/null 3<&- &\n'
        "else\n"
        '  "$@" </dev/null 3<&- &\n'
        "fi\n"
        "c=$!\n"
        # The watchdog's cat holds the session's stdin; its trap takes the cat down
        # with it, so nothing of relay's lingers in the session after the command.
        "(\n"
        "  trap 'kill \"$k\" 2>/dev/null; exit 0' TERM\n"
        "  cat <&3 >/dev/null 2>&1 &\n"
        "  k=$!\n"
        '  wait "$k"\n'
        '  kill -TERM -"$c" 2>/dev/null || kill -TERM "$c" 2>/dev/null\n'
        '  sleep 2; kill -KILL -"$c" 2>/dev/null || kill -KILL "$c" 2>/dev/null\n'
        ") >/dev/null 2>&1 &\n"
        "w=$!\n"
        "exec 3<&-\n"
        'wait "$c"; rc=$?\n'
        'kill "$w" 2>/dev/null\n'
        'exit "$rc"\n'
    )


def listing_entries(lines: Iterable[str]) -> list[tuple[str, int]]:
    """Parse ``wc -c`` lines from ``find .`` into ``(relative path, size)``."""
    found: list[tuple[str, int]] = []
    for raw in lines:
        parts = raw.strip().split(None, 1)
        if len(parts) != 2 or not parts[1].startswith("./"):
            continue
        try:
            size = int(parts[0])
        except ValueError:
            continue
        found.append((parts[1][2:], size))
    return found
