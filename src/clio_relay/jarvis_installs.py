"""Each JARVIS relay sets up on a site, in its own directory, so an update never moves a job.

A submitted job keeps running the JARVIS that submitted it: its job description
seals that install's Python and its JARVIS root, and the job imports jarvis-cd
and reads the root's clio-jarvis clone again when it stops and finishes. So
:data:`SETUP_SCRIPT` never changes an install a job may use. Each setup is a
directory of its own, ``<CLIO site home>/jarvis-cd/installs/<key>/``, keyed by
what it was set up with (:func:`clio_relay.jarvis_site.site_pin`): ``tools/``
(jarvis-cd's uv tool venv), ``bin/jarvis`` and ``root/``, the JARVIS root with
its own ``repos.yaml`` and clio-jarvis clone, and ``roots/<hash>/``, one more
root per outputs directory a run used (the site script makes it), each sharing
``root``'s state and repositories with the outputs directory as JARVIS's shared
one. So one install serves every relay on the account, each with its own
outputs directory (:mod:`clio_relay.site_outputs`).
``jarvis-cd/current`` links to the one new calls use, and setup swaps it
atomically once the new install is complete.

Every install shares the site's JARVIS state, ``<CLIO site home>/jarvis``
(:data:`~clio_relay.jarvis_site.SITE_ROOT_DIR`): its ``config`` (the pipelines),
``private`` and ``shared``, the install root's own shared directory. The
site's record (graph and decisions) is beside them under ``jarvis-cd/site``.
A site set up before installs had their own directories keeps its root and
program there (``<home>/jarvis``, ``<home>/bin/jarvis``), and every script
reads it while no ``current`` exists.

Every call resolves ``current`` to its real path once; the site script writes
that install's program and root into the job directory (``relay.jarvis``,
:data:`ROOT_FILE`), and relay's ``jarvis execution`` calls for the job read
both from there. Setup removes an install it no longer points to only when no
job recorded against it can still run (:data:`CLEAN_FUNCTIONS`).
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable
from pathlib import Path

from clio_relay.jarvis_site import DIGEST_FUNCTIONS, HOME_LINES, REQUIREMENTS_FUNCTIONS

INSTALL_HOME = "jarvis-cd"
"""Relay's JARVIS directory under the CLIO site home."""
INSTALLS_DIR = "installs"
CURRENT_LINK = "current"
"""In :data:`INSTALL_HOME`: the link to the install new calls use."""
ROOT_FILE = "relay.root"
"""In a job directory: the real path of the JARVIS root the job was submitted from."""
RETIRED_FILE = "relay.retired"
"""In an install setup no longer points to: when it stopped being current (epoch seconds)."""
KEEP_RETIRED_S = 86400
"""How long a retired install is kept whatever else holds, for calls between two steps."""


def root_lines(home: str, jarvis: str, expression: Callable[[str], str]) -> str:
    """Shell lines setting ``R`` to the current install's root and ``JB`` to its ``jarvis``.

    Both are real paths, resolved once. A site set up before installs had their
    own directories uses its root and program there. ``jarvis`` is the site's
    ``jarvis`` setting, which names the program instead; ``expression`` turns a
    site path into a shell expression.
    """
    current = expression(posixpath.join(home, INSTALL_HOME, CURRENT_LINK))
    legacy_root = expression(posixpath.join(home, "jarvis"))
    legacy_program = expression(posixpath.join(home, "bin", "jarvis"))
    lines = (
        f"C=$(cd -P {current} 2>/dev/null && pwd) || C=\n"
        'if [ -n "$C" ]; then R="$C/root"; JB="$C/bin/jarvis"\n'
        f"else R={legacy_root}; JB={legacy_program}; fi\n"
    )
    return lines + (f"JB={expression(jarvis)}\n" if jarvis else "")


def job_root_line(legacy_root: str, quote: Callable[[str], str]) -> str:
    """The shell line setting ``root`` to the job's JARVIS root, read in its job directory.

    A job submitted before installs had their own directories names none, and
    used ``legacy_root``.
    """
    return (
        f"root=$(cat {ROOT_FILE} 2>/dev/null) || root=\n"
        f'[ -n "$root" ] || root={quote(legacy_root)}\n'
    )


def recorded(job_dir: Path, name: str) -> str:
    """The path a job directory's ``name`` file records (:data:`ROOT_FILE`), or ``""``."""
    try:
        return (job_dir / name).read_text("utf-8").strip()
    except FileNotFoundError:
        return ""


CLEAN_FUNCTIONS = r"""relay_retire() {
  [ -n "$1" ] && [ -d "$1" ] && [ ! -f "$1/relay.retired" ] || return 0
  date +%s > "$1/relay.retired"
}
# relay_unused DIR ROOT PROGRAM PATTERN...: whether nothing can still use the install in
# DIR: retired a day ago, no process on this host names it (PATTERN), and every
# execution recorded against it (its job description names ROOT or PATTERN) has ended.
relay_unused() {
  d=$1 r=$2 p=$3
  shift 3
  stamp="$d/relay.retired"
  [ -f "$stamp" ] || { date +%s > "$stamp"; return 1; }
  at=$(cat "$stamp" 2>/dev/null) || at=0
  case $at in ''|*[!0-9]*) at=0 ;; esac
  [ $(( $(date +%s) - at )) -ge 86400 ] || return 1
  # A removal cut short leaves the marker without the program: read with the current one.
  [ -x "$p" ] || p=$keep/bin/jarvis
  rr=$(cd -P "$r" 2>/dev/null && pwd) || rr=$r
  procs=$(ps -eo args 2>/dev/null) || procs=
  for pat in "$@"; do
    case $procs in
      *"$pat"*) printf '%s\n' "+ keep $d: a process runs $pat" >>"$log"; return 1 ;;
    esac
  done
  T=; command -v timeout >/dev/null 2>&1 && T="timeout 120"
  # The install's root and each root it holds for an outputs directory (the site script).
  for jr in "$r" "$d"/roots/*; do
  [ -f "$jr/jarvis_config.yaml" ] || continue
  shared=$(sed -n 's/^shared_dir:[[:space:]]*//p' "$jr/jarvis_config.yaml" 2>/dev/null \
    | sed "s/^['\"]//; s/['\"]\$//" | head -n 1)
  [ -n "$shared" ] || continue
  for rec in "$shared"/*/executions/*/.jarvis-execution.json; do
    [ -f "$rec" ] || continue
    grep -Eq '"terminal": *false' "$rec" || continue
    e=${rec%/*} id=${rec%/*}; id=${id##*/}
    pl=${e%/executions/*}; pl=${pl##*/}
    named=
    for pat in "\"$jr\"" "\"$r\"" "\"$rr\"" "$@"; do
      grep -sqF -- "$pat" "$e"/*.json "$e"/psij/*.json "$e"/psij/*/*.json || continue
      named=1
      break
    done
    # A description naming another install is that one's; with none it may be this one's.
    if [ -z "$named" ] && grep -sqF -- '"executable"' "$e"/*.json; then continue; fi
    out=$(JARVIS_ROOT="$jr" JARVIS_NO_BUILTIN=1 $T "$p" execution get "$id" --pipeline-id "$pl" \
      +json </dev/null 2>/dev/null | tail -n 1) || out=
    case $out in *'"terminal": true'*|*'"terminal":true'*) continue ;; esac
    printf '%s\n' "+ keep $d: execution $id may still run" >>"$log"
    return 1
  done
  done
  return 0
}
relay_clean() {
  keep=$(cd -P "$dir/current" 2>/dev/null && pwd) || return 0
  for d in "$dir/installs"/*; do
    [ -d "$d" ] || continue
    d=$(cd -P "$d" && pwd)
    [ "$d" != "$keep" ] || continue
    relay_unused "$d" "$d/root" "${jarvis:-$d/bin/jarvis}" "$d/" || continue
    printf '%s\n' "+ remove $d" >>"$log"
    rm -rf "$d"
  done
  l="$home/jarvis"
  [ -f "$l/relay.pin" ] || return 0
  relay_unused "$l" "$l" "${jarvis:-$home/bin/jarvis}" "$home/uv-tools/jarvis-cd/" \
    "$home/bin/jarvis" "$l/repos/" || return 0
  printf '%s\n' "+ remove the root and jarvis-cd set up before installs had directories" >>"$log"
  rm -rf "$home/uv-tools/jarvis-cd" "$l/repos/clio_jarvis"
  rm -f "$home/bin/jarvis" "$home/bin/jarvis_resource_graph" "$l/relay.pin" "$l/relay.retired"
}
"""
"""Setup's removal of installs nothing can use any more, checked again on every setup.

An install other than ``current`` is removed when all hold: it was retired at
least :data:`KEEP_RETIRED_S` ago (a call between two JARVIS steps, such as a
plan and its submit, finishes on it); no process on this host names it (a
JARVIS call, a build on the login host, a local job); and every non-terminal
execution in its shared directory whose job description names its root or
venv, or that has no description, is terminal once its own ``jarvis execution
get`` reconciles it with the scheduler, in the install's root and in each of its
``roots/`` (one per outputs directory). A failed ``get`` keeps it. The root
and program set up before installs had directories go the same way, leaving
the site's JARVIS state (config, private, shared) in place.
"""

SETUP_SCRIPT = (
    r"""set -eu
home=$1 pin=$2 source=$3 url=$4 ref=$5 jarvis=${6:-}
want="${jarvis:-$pin} $ref"
"""
    + HOME_LINES
    + DIGEST_FUNCTIONS
    + REQUIREMENTS_FUNCTIONS
    + CLEAN_FUNCTIONS
    + r"""case $jarvis in "~/"*) jarvis="$HOME/${jarvis#??}" ;; esac
state="$home/jarvis"
# The install root's own shared directory. Runs write to their outputs directory, each
# through a root of its own for it (the site script), so the install serves every one.
outputs="$state/shared"
mkdir -p "$outputs"
outputs=$(cd "$outputs" && pwd -P)
dir="$home/jarvis-cd"
mkdir -p "$home/bin" "$dir/installs"
# One setup at a time per site home, across relay instances and operations: the lock
# is held until this script exits. Whoever waited reuses the setup it waited for.
lock="$dir/.relay.lock"
if command -v flock >/dev/null 2>&1; then
  exec 9>>"$lock"
  flock 9
else
  waited=0
  until mkdir "$lock.d" 2>/dev/null; do
    waited=$((waited + 2))
    [ "$waited" -lt 3600 ] || {
      printf '%s\n' "another setup holds $lock.d; remove it if none is running" >&2
      exit 1
    }
    sleep 2
  done
  trap 'rmdir "$lock.d" 2>/dev/null || true' EXIT
fi
relay_resolve
program=${jarvis:-$own}
log="$dir/setup.log"
said() {
  printf '{"jarvis":"%s","root":"%s","pin":"%s","log":"%s","from":"%s"}\n' \
    "$program" "$root" "$want" "$log" "$1"
}
if [ "$(cat "$root/relay.pin" 2>/dev/null)" = "$want" ] && [ -x "$program" ]; then
  relay_clean
  said reused
  exit 0
fi
: > "$log"
fail() { tail -n 40 "$log" >&2; printf '%s\n' "clio-relay setup: $1" >&2; exit 1; }
step() { printf '%s\n' "+ $*" >>"$log"; "$@" >>"$log" 2>&1 </dev/null || fail "$* failed"; }
# The install this setup replaces: its directory (the state for the layout before
# installs had directories) and root, whose person's repositories carry over.
was=$cur was_root=$root
[ -n "$was" ] || { was=$state; [ -f "$state/relay.pin" ] || was=; }
key=$(printf '%s\n' "$want" | relay_hash | cut -c1-12)
new="$dir/installs/$key"
if [ "$(cat "$new/root/relay.pin" 2>/dev/null)" = "$want" ] \
  && [ -x "${jarvis:-$new/bin/jarvis}" ]; then
  printf '%s\n' "+ $new is set up at $want" >>"$log"
  new=$(cd -P "$new" && pwd)
else
  rm -rf "$new"
  mkdir -p "$new/root"
  new=$(cd -P "$new" && pwd)
  # 1. jarvis-cd at the pin, as a uv tool with uv's own Python, in the install's own venv.
  if [ -z "$jarvis" ]; then
    uv=$(command -v uv 2>/dev/null) || uv="$home/bin/uv"
    if [ ! -x "$uv" ]; then
      printf '%s\n' "+ install uv into $home/bin" >>"$log"
      curl -LsSf https://astral.sh/uv/install.sh 2>>"$log" \
        | env UV_INSTALL_DIR="$home/bin" UV_NO_MODIFY_PATH=1 sh >>"$log" 2>&1 \
        || fail "installing uv failed"
      uv="$home/bin/uv"
    fi
    step env UV_TOOL_DIR="$new/tools" UV_TOOL_BIN_DIR="$new/bin" \
      UV_PYTHON_INSTALL_DIR="$home/uv-python" "$uv" tool install -p 3.12 "$source"
  fi
  program=${jarvis:-$new/bin/jarvis}
  [ -x "$program" ] || fail "there is no jarvis program at $program"
  # 2. The install's root, on the site's JARVIS state, without jarvis-cd's builtin.
  root="$new/root"
  export JARVIS_ROOT="$root" JARVIS_NO_BUILTIN=1
  step "$program" init "$state/config" "$state/private" "$outputs"
  [ "$(root_shared)" = "$outputs" ] || fail "jarvis init did not set up $root with $outputs"
  step "$program" repo rm builtin
  # 3. clio-jarvis at the ref. JARVIS may print an error and exit 0, so the clone is checked.
  clone="$root/repos/clio_jarvis"
  step "$program" repo add "$url" --ref "$ref"
  [ -d "$clone/clio_jarvis" ] || fail "jarvis did not clone clio-jarvis into $clone"
  case $ref in
    *[!0-9a-f]*) ;;
    ????????????????????????????????????????)
      [ "$(git -C "$clone" rev-parse HEAD)" = "$ref" ] || fail "clio-jarvis is not at $ref" ;;
  esac
  repo_paths | grep -q "clio_jarvis" || fail "jarvis did not register clio-jarvis"
  # The person's repositories the replaced root registered, by their own paths.
  if [ -n "$was" ]; then
    real=$(cd -P "$was_root" 2>/dev/null && pwd) || real=$was_root
    root=$was_root repo_paths | while IFS= read -r path; do
      case $path in "$was_root"/repos/*|"$real"/repos/*) continue ;; esac
      case ${path##*/} in builtin|clio_jarvis) continue ;; esac
      [ -d "$path" ] || continue
      printf '%s\n' "+ $program repo add $path" >>"$log"
      "$program" repo add "$path" >>"$log" 2>&1 </dev/null \
        || printf '%s\n' "+ $path did not carry over" >>"$log"
    done
  fi
  # 4. clio-jarvis's Python requirements, in the Python JARVIS runs. A person's repository
  # gets its own once a run's review approves it (the site script), never here.
  step relay_requirements "$home" "$clone" "$program" "$jarvis"
  printf '%s\n' "$want" > "$root/relay.pin"
fi
root="$new/root" program=${jarvis:-$new/bin/jarvis}
rm -f "$new/relay.retired"
ln -sfn "$new" "$dir/.current.$$"
mv -Tf "$dir/.current.$$" "$dir/current" 2>/dev/null \
  || { rm -f "$dir/.current.$$"; ln -sfn "$new" "$dir/current"; }
printf '%s\n' "+ current is $new" >>"$log"
[ -z "$was" ] || [ "$was" = "$new" ] || relay_retire "$was"
relay_clean
said installed
"""
)
"""Set up relay's JARVIS on a site. ``bash -c SETUP_SCRIPT <$0> <home> <pin> <source> <url>
<ref> [jarvis]`` (:func:`clio_relay.jarvis_submit.setup_command`).

When ``current`` (or the layout before installs had directories) is already at
the pin, it is reused under the lock (``"from": "reused"``), whatever outputs
directory it was set up with. Else the install for this pin, ``installs/<key>``, is used when it
is complete, or set up afresh in four steps:

1. jarvis-cd: ``uv`` on ``PATH``, else ``<home>/bin/uv``, else uv's installer
   puts it there; then ``uv tool install`` of jarvis-cd at the pin into the
   install's ``tools`` and ``bin``, with uv's Python under ``<home>/uv-python``.
   The site's ``jarvis`` setting names another program instead, and this step
   is skipped.
2. The install's ``root``: ``jarvis init`` on the site's JARVIS state
   (``<home>/jarvis/config``, ``private`` and ``shared``), then
   ``jarvis repo rm builtin``. Runs write to their own outputs directory
   through the install's ``roots/`` (the site script).
3. clio-jarvis: ``jarvis repo add <url> --ref <ref>`` into the root, then each
   repository of the person's the replaced root registered, by its own path.
4. clio-jarvis's Python requirements (:data:`~clio_relay.jarvis_site.REQUIREMENTS_FUNCTIONS`):
   installed into the install's venv, or checked in the one the site's ``jarvis``
   setting names.

The pin file is written only after all four. Then ``current`` is swapped to the
install, the one it replaces is marked retired, and every install nothing can
use any more is removed (:data:`CLEAN_FUNCTIONS`), on every setup. It prints
``{"jarvis", "root", "pin", "log", "from"}`` with real paths, and exits 1 with
the log's tail when a step fails.
"""
