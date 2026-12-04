"""JARVIS on a site: its one JARVIS root, how relay sets it up, and its packages (RL24, RL42).

Every site has one JARVIS root of relay's, ``<CLIO site home>/jarvis``
(:data:`SITE_ROOT_DIR`), and every JARVIS call relay makes there exports it as
``JARVIS_ROOT``. The person's own ``~/.ppi-jarvis`` is never touched.
:data:`SETUP_SCRIPT` sets it up in four steps: jarvis-cd at :data:`JARVIS_PIN`
as a uv tool, the root (without jarvis-cd's builtin), clio-jarvis at
:data:`CLIO_JARVIS_REF`, and clio-jarvis's Python requirements
(:data:`REQUIREMENTS_FUNCTIONS`). A person's own repository joins it with ``jarvis
repo add <path>`` (:data:`PACKAGES_SCRIPT`'s ``add``), which installs nothing.

A package's review identity is its digest (:data:`DIGEST_FUNCTIONS`), computed
on the site from the package as it sits in the root, however it got there, and
covering its repository's ``pyproject.toml``.
:data:`PACKAGES_SCRIPT` lists every package of the root with its digest, files
and declared Python requirements, and with its menu and contract from ``jarvis
repo list +json``; the site script recomputes the digest of each step before
JARVIS runs it, refuses one that changed since its review, and only then
provides the step's repository's requirements in the Python JARVIS runs.
"""

from __future__ import annotations

import json
import re
from typing import Any, NamedTuple, cast

from clio_relay.jobs.refusals import Refusal, RefusalReason

JARVIS_PIN = "55d534d90b4a64c1c79fc87f84ecd0919d3951fb"
"""The jarvis-cd commit relay installs on a site (jarvis-cd ``main``: one graph per site)."""
JARVIS_SOURCE = f"git+https://github.com/grc-iit/jarvis-cd@{JARVIS_PIN}"
CLIO_JARVIS_URL = "https://github.com/iowarp/clio-jarvis"
CLIO_JARVIS_REF = "6f00b0c96e3cad3aebd5ba9e97d00b051098f35e"
"""The clio-jarvis ref relay registers in a site's root (clio-jarvis ``develop``: the
pvserver supervisor's front socket)."""
CLIO_JARVIS = "clio_jarvis"
SITE_ROOT_DIR = "jarvis"
"""The site's JARVIS root, under the CLIO site home."""
SETUP_DIRS = (SITE_ROOT_DIR, "bin", "uv-tools", "uv-python")
"""What setup writes under the CLIO site home: the root, uv and jarvis, and uv's Python."""
PIN_FILE = "relay.pin"
"""In the root: what relay set it up with, ``<jarvis-cd pin or program> <clio-jarvis ref>``."""
GRAPH_REPO = "clio_relay_site"
"""Relay's own network-collection repository (:mod:`clio_relay.jarvis_graph`), never listed."""

_NAME_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def split_name(name: str) -> tuple[str, str]:
    """Split ``repo.package`` into its repository and package."""
    repo, dot, package = name.partition(".")
    if not dot or not _NAME_PART.fullmatch(repo) or not _NAME_PART.fullmatch(package):
        raise Refusal(
            RefusalReason.INVALID_SPEC,
            f"a JARVIS package is named <repository>.<package>, not {name!r}",
            package=name,
        )
    return repo, package


JARVIS_BUILTIN = "builtin"
"""jarvis-cd's own repository, which relay never registers, lists or runs.

They hardcode a case or a site's setup and are meant for a person to drive, so
they are a reference for writing a generic package, not packages to run. Setup
runs ``jarvis repo rm builtin`` in the root, and relay runs every JARVIS call
with ``JARVIS_NO_BUILTIN=1`` too (:data:`clio_relay.jarvis_graph.NO_BUILTIN_ENV`).
"""


def refuse_builtin(name: str) -> None:
    """Refuse ``name`` when it is one of jarvis-cd's builtin packages (:data:`JARVIS_BUILTIN`)."""
    if name.partition(".")[0] == JARVIS_BUILTIN:
        raise Refusal(
            RefusalReason.POLICY_REFUSED,
            f"{name} is one of jarvis-cd's builtin packages, which relay does not run. Read "
            "it only as a reference, and use a clio-jarvis package for the application or "
            "write a generic one with the jarvis-package skill",
            package=name,
            next_step="write_package",
        )


def site_pin(jarvis: str = "") -> str:
    """What the root's :data:`PIN_FILE` holds once set up, for the site's ``jarvis`` setting."""
    return f"{jarvis or JARVIS_PIN} {CLIO_JARVIS_REF}"


class Unset(NamedTuple):
    """A root not at relay's pin: ``want`` is relay's, ``at`` what its :data:`PIN_FILE` holds.

    ``at`` is empty when the root has no finished setup.
    """

    want: str
    at: str


def pin_parts(pin: str) -> dict[str, str]:
    """A :data:`PIN_FILE` pin as ``{"jarvis_cd": ..., "clio_jarvis": ...}``."""
    jarvis, _space, ref = pin.strip().partition(" ")
    return {"jarvis_cd": jarvis, "clio_jarvis": ref}


def pin_words(pin: str) -> str:
    """Say a pin: jarvis-cd, or the program the site's setting names, and clio-jarvis."""
    parts = pin_parts(pin)
    jarvis, ref = parts["jarvis_cd"], parts["clio_jarvis"]
    said = (
        f"jarvis-cd {jarvis[:8]}"
        if re.fullmatch(r"[0-9a-f]{40}", jarvis)
        else f"the jarvis program {jarvis}"
    )
    return f"{said} with clio-jarvis {ref[:12]}" if ref else said


def _said_ref(value: str, width: int) -> str:
    return value[:width] if re.fullmatch(r"[0-9a-f]{40}", value) else value


def pin_change(unset: Unset) -> str:
    """What moving the root from ``unset.at`` to ``unset.want`` changes, part by part."""
    want = pin_parts(unset.want)
    at = pin_parts(unset.at) if unset.at else {"jarvis_cd": "", "clio_jarvis": ""}
    said: list[str] = []
    for name, key, width in (("jarvis-cd", "jarvis_cd", 8), ("clio-jarvis", "clio_jarvis", 12)):
        old, new = at[key], want[key]
        if not new:
            continue
        if old == new:
            said.append(f"{name} {_said_ref(old, width)} unchanged")
        elif old:
            said.append(f"{name} {_said_ref(old, width)} → {_said_ref(new, width)}")
        else:
            said.append(f"{name} {_said_ref(new, width)} (new)")
    return ", ".join(said)


def root_sentence(site: str, unset: Unset) -> str:
    """The true sentence about ``site``'s JARVIS root: where it is, and what setup makes it."""
    if unset.at:
        return (
            f"JARVIS is on {site} at {pin_words(unset.at)}; relay updates it to "
            f"{pin_words(unset.want)}"
        )
    want = pin_words(unset.want)
    return f"{site} has no JARVIS root that relay set up; relay sets one up at {want}"


HOME_LINES = r"""case $home in
  "~") home=$HOME ;;
  "~/"*) home="$HOME/${home#??}" ;;
  /*) ;;
  *) home="$HOME/$home" ;;
esac
root="$home/jarvis"
"""
"""Shell lines that make ``$home`` absolute (relative is from the home directory) and set
``$root``, the site's JARVIS root."""

DIGEST_FUNCTIONS = r"""relay_hash() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum | cut -c1-64
  else shasum -a 256 | cut -c1-64; fi
}
relay_files() (
  cd "$1" || exit 66
  pkg=$2
  set -- "$pkg"
  for f in _*; do if [ -e "$f" ] || [ -L "$f" ]; then set -- "$@" "$f"; fi; done
  f=../pyproject.toml
  if [ -e "$f" ] || [ -L "$f" ]; then set -- "$@" "$f"; fi
  links=$(find "$@" \( -name __pycache__ -o -name .git \) -prune -o -type l -print)
  [ -z "$links" ] || { printf '%s\n' "$pkg has symbolic links: $links" >&2; exit 65; }
  find "$@" \( -name __pycache__ -o -name .git \) -prune -o -type f \
    ! -name '*.pyc' ! -name '*.pyo' -print | while IFS= read -r f; do
    case $(ls -ld -- "$f" | cut -c4) in x|s) m=x ;; *) m=- ;; esac
    printf '%s %s %s %s\n' "$(relay_hash < "$f")" "$m" "$(wc -c < "$f" | tr -d ' ')" "$f"
  done
)
relay_digest() {
  printf '%s\n' "$1" | sed 's/^\([^ ]* [^ ]*\) [0-9]* /\1 /' | LC_ALL=C sort | relay_hash
}
repo_paths() {
  sed -n 's/^ *- *//p' "$root/repos.yaml" 2>/dev/null | sed "s/^['\"]//; s/['\"]\$//"
}
root_shared() {
  sed -n 's/^shared_dir:[[:space:]]*//p' "$root/jarvis_config.yaml" 2>/dev/null \
    | sed "s/^['\"]//; s/['\"]\$//" | head -n 1
}
"""
"""The review digest of a package, one way for every package on every site.

``relay_files R PKG`` prints ``<sha256> <x|-> <size> <path>`` for every regular
file under ``R/PKG/``, every file at R's top level whose name starts with ``_``
and every file under such a top-level directory, skipping ``__pycache__``,
``.git``, ``*.pyc`` and ``*.pyo``, and the repository's ``pyproject.toml``
(``../pyproject.toml``), which declares the Python requirements relay provides
once the package is approved (:data:`REQUIREMENTS_FUNCTIONS`). R is
``<repo dir>/<repo name>``, the path is relative to it, and ``x`` is the owner's
execute bit. A symbolic link refuses
(exit 65). ``relay_digest`` takes that listing and returns the SHA-256 of its
``<sha256> <x|-> <path>`` lines, sorted bytewise, each ending in a newline:
clio-jarvis's ``package_sha256`` computes the same value. ``repo_paths`` prints
the repositories the root's ``repos.yaml`` registers, and ``root_shared`` the
root's JARVIS shared directory.
"""

REQUIREMENTS_FUNCTIONS = r"""relay_requires_py='
import re, sys
path, mode = sys.argv[1], sys.argv[2]
try:
    import tomllib
except ImportError:
    try:
        import tomli as tomllib
    except ImportError:
        print("this Python has no tomllib, so relay checks no requirements of " + path,
              file=sys.stderr)
        sys.exit(0)
with open(path, "rb") as f:
    deps = tomllib.load(f).get("project", {}).get("dependencies", []) or []
wanted = []
for dep in deps:
    dep = str(dep).strip()
    name = re.match(r"[A-Za-z0-9][A-Za-z0-9._-]*", dep)
    if name and re.sub(r"[-_.]+", "-", name.group(0)).lower() != "jarvis-cd":
        wanted.append((name.group(0), dep))
if mode == "all":
    for _name, dep in wanted:
        print(dep)
    sys.exit(0)
from importlib import metadata
try:
    from packaging.requirements import Requirement
except ImportError:
    Requirement = None
for name, dep in wanted:
    try:
        have = metadata.version(name)
    except metadata.PackageNotFoundError:
        have = None
    if Requirement is not None:
        req = Requirement(dep)
        if req.marker is not None and not req.marker.evaluate():
            continue
        if have is None or not req.specifier.contains(have, prereleases=True):
            print(dep)
    elif have is None and ";" not in dep:
        print(dep)
'
relay_python() {
  if [ -z "$3" ]; then
    for py in "$1/uv-tools/jarvis-cd/bin/python" "$1/uv-tools/jarvis-cd/Scripts/python.exe"; do
      if [ -x "$py" ]; then printf '%s\n' "$py"; return 0; fi
    done
  fi
  py=$(head -n 1 "$2" 2>/dev/null | sed -n 's/^#![[:space:]]*\([^[:space:]]*\).*/\1/p')
  case ${py##*/} in python*) if [ -x "$py" ]; then printf '%s\n' "$py"; return 0; fi ;; esac
  return 1
}
relay_requires() (
  home=$1 dir=$2 mode=$3 program=$4 named=$5
  [ -f "$dir/pyproject.toml" ] || exit 0
  py=$(relay_python "$home" "$program" "$named") || {
    printf '%s\n' "relay finds no Python for $program, so it reads no requirements of $dir" >&2
    exit 0
  }
  "$py" -c "$relay_requires_py" "$dir/pyproject.toml" "$mode"
)
relay_requirements() (
  home=$1 dir=$2 program=$3 named=$4
  missing=$(relay_requires "$home" "$dir" missing "$program" "$named") || exit 1
  [ -n "$missing" ] || exit 0
  if [ -n "$named" ]; then
    printf '%s %s %s\n' "the site's JARVIS $program lacks the Python requirements of" \
      "${dir##*/}: $(printf '%s' "$missing" | tr '\n' ' ')" \
      "Install them there, or remove the site's jarvis setting so relay uses its own." >&2
    exit 1
  fi
  py=$(relay_python "$home" "$program" "$named")
  wanted=$(relay_requires "$home" "$dir" all "$program" "$named") || exit 1
  uv=$(command -v uv 2>/dev/null) || uv="$home/bin/uv"
  [ -x "$uv" ] || {
    printf '%s\n' "relay has no uv to install ${dir##*/}'s requirements" >&2
    exit 1
  }
  old=$IFS
  IFS='
'
  set -f
  set -- $wanted
  set +f
  IFS=$old
  printf '%s\n' "+ ${dir##*/} requires: $*" >&2
  env UV_PYTHON_INSTALL_DIR="$home/uv-python" "$uv" pip install --python "$py" --no-build \
    "$@" </dev/null >&2
)
relay_provide() (
  steps=$1 home=$2 program=$3 named=$4
  for step in $(printf '%s' "$steps" | tr , ' '); do
    repo=${step%%.*}
    repo_paths | grep -E "/$repo\$" | tail -n 1
  done | sort -u | while IFS= read -r dir; do
    relay_requirements "$home" "$dir" "$program" "$named" || exit 1
  done
)
"""
"""A repository's Python requirements, in the Python JARVIS runs (``ppl check`` and START alike).

``relay_requires HOME DIR all|missing PROGRAM NAMED`` prints the
``[project].dependencies`` of ``DIR/pyproject.toml`` (none without one), less
jarvis-cd itself so a repository cannot replace relay's pinned JARVIS, or only
those that JARVIS's Python lacks (``importlib.metadata``, and the version and
markers with ``packaging`` when present). ``relay_requirements HOME DIR PROGRAM
NAMED`` provides them: with relay's own JARVIS (``NAMED`` empty), when any is
missing, it installs them into jarvis-cd's uv tool venv under ``HOME``
(``uv pip install --no-build``: wheels, so no build runs). With a JARVIS the
site's ``jarvis`` setting names, it installs nothing and exits 1 naming what is
missing. ``relay_python`` finds that Python: the venv, else the program's shebang.

The site script runs ``relay_provide STEPS HOME PROGRAM NAMED``, ``relay_requirements``
for each step's repository (``repo_paths``), once the steps' reviewed digests, which
cover their ``pyproject.toml``, hold; setup runs ``relay_requirements`` only for
clio-jarvis at its pinned ref. Adding a repository installs nothing.
"""

SETUP_SCRIPT = (
    r"""set -eu
home=$1 pin=$2 source=$3 url=$4 ref=$5 jarvis=${6:-} outputs=${7:-}
want="${jarvis:-$pin} $ref"
"""
    + HOME_LINES
    + DIGEST_FUNCTIONS
    + REQUIREMENTS_FUNCTIONS
    + r"""case $jarvis in "~/"*) jarvis="$HOME/${jarvis#??}" ;; esac
# JARVIS's shared directory, where every pipeline writes: the site's outputs directory.
case $outputs in
  "") outputs="$root/shared" ;;
  "~/"*) outputs="$HOME/${outputs#??}" ;;
  /*) ;;
  *) outputs="$HOME/$outputs" ;;
esac
mkdir -p "$outputs"
outputs=$(cd "$outputs" && pwd -P)
dir="$home/jarvis-cd"
mkdir -p "$home/bin" "$dir"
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
program=${jarvis:-$home/bin/jarvis}
log="$dir/setup.log"
said() {
  printf '{"jarvis":"%s","root":"%s","pin":"%s","log":"%s","from":"%s"}\n' \
    "$program" "$root" "$want" "$log" "$1"
}
if [ "$(cat "$root/relay.pin" 2>/dev/null)" = "$want" ] && [ -x "$program" ] \
  && [ "$(root_shared)" = "$outputs" ]; then
  said reused
  exit 0
fi
: > "$log"
fail() { tail -n 40 "$log" >&2; printf '%s\n' "clio-relay setup: $1" >&2; exit 1; }
step() { printf '%s\n' "+ $*" >>"$log"; "$@" >>"$log" 2>&1 </dev/null || fail "$* failed"; }
had=$(cat "$root/relay.pin" 2>/dev/null) || had=
rm -f "$root/relay.pin"
# 1. jarvis-cd at the pin, as a uv tool with uv's own Python. A root whose last finished
# setup installed this pin keeps it: only clio-jarvis moves.
if [ -z "$jarvis" ] && [ "${had%% *}" = "$pin" ] && [ -x "$program" ]; then
  printf '%s\n' "+ jarvis-cd stays at $pin" >>"$log"
elif [ -z "$jarvis" ]; then
  uv=$(command -v uv 2>/dev/null) || uv="$home/bin/uv"
  if [ ! -x "$uv" ]; then
    printf '%s\n' "+ install uv into $home/bin" >>"$log"
    curl -LsSf https://astral.sh/uv/install.sh 2>>"$log" \
      | env UV_INSTALL_DIR="$home/bin" UV_NO_MODIFY_PATH=1 sh >>"$log" 2>&1 \
      || fail "installing uv failed"
    uv="$home/bin/uv"
  fi
  step env UV_TOOL_DIR="$home/uv-tools" UV_TOOL_BIN_DIR="$home/bin" \
    UV_PYTHON_INSTALL_DIR="$home/uv-python" "$uv" tool install --force -p 3.12 "$source"
fi
[ -x "$program" ] || fail "there is no jarvis program at $program"
# 2. The site's root, without jarvis-cd's builtin.
export JARVIS_ROOT="$root" JARVIS_NO_BUILTIN=1
[ -f "$root/jarvis_config.yaml" ] && [ "$(root_shared)" = "$outputs" ] \
  || step "$program" init "$root/config" "$root/private" "$outputs"
[ "$(root_shared)" = "$outputs" ] || fail "jarvis init did not set up $root with $outputs"
step "$program" repo rm builtin
# 3. clio-jarvis at the ref. JARVIS may print an error and exit 0, so the clone is checked.
clone="$root/repos/clio_jarvis"
if [ -d "$clone/.git" ]; then
  step "$program" repo update clio_jarvis --ref "$ref"
else
  step "$program" repo add "$url" --ref "$ref"
fi
[ -d "$clone/clio_jarvis" ] || fail "jarvis did not clone clio-jarvis into $clone"
case $ref in
  *[!0-9a-f]*) ;;
  ????????????????????????????????????????)
    [ "$(git -C "$clone" rev-parse HEAD)" = "$ref" ] || fail "clio-jarvis is not at $ref" ;;
esac
repo_paths() { sed -n 's/^ *- *//p' "$root/repos.yaml" 2>/dev/null; }
repo_paths | grep -q "clio_jarvis" || fail "jarvis did not register clio-jarvis"
# 4. clio-jarvis's Python requirements, in the Python JARVIS runs. A person's repository
# gets its own once a run's review approves it (the site script), never here.
step relay_requirements "$home" "$root/repos/clio_jarvis" "$program" "$jarvis"
printf '%s\n' "$want" > "$root/relay.pin"
said installed
"""
)
"""Set up the site's JARVIS root. ``bash -c SETUP_SCRIPT <$0> <home> <pin> <source> <url>
<ref> [jarvis] [outputs]`` (:func:`clio_relay.jarvis_submit.setup_command`).

1. jarvis-cd: ``uv`` on ``PATH``, else ``<home>/bin/uv``, else uv's installer
   puts it there; then ``uv tool install`` of jarvis-cd at the pin, with uv's
   tools, Python and the ``jarvis`` program under the home
   (``<home>/bin/jarvis``). The site's ``jarvis`` setting names another
   program instead, and this step is skipped. It is skipped too when the root's
   last finished setup (its :data:`PIN_FILE`) installed the same jarvis-cd pin,
   so a new clio-jarvis ref moves only the clone.
2. The root ``<home>/jarvis``: ``jarvis init`` with the site's outputs
   directory (``<outputs>``, else ``<home>/jarvis/shared``) as JARVIS's shared
   directory, when it has none or another one, then ``jarvis repo rm builtin``.
3. clio-jarvis: ``jarvis repo add <url> --ref <ref>``, or ``jarvis repo update
   clio_jarvis --ref <ref>`` when the clone exists.
4. clio-jarvis's Python requirements (:data:`REQUIREMENTS_FUNCTIONS`): installed
   into relay's own JARVIS, or checked in the one the site's ``jarvis`` setting
   names. A person's repository gets its requirements only when a run of one of
   its packages is approved (the site script).

The pin file is written only after all four, and a root already at the pin is
reused under the lock (``"from": "reused"``). It prints ``{"jarvis", "root",
"pin", "log", "from"}``, and exits 1 with the log's tail when a step fails.
"""

PACKAGES_SCRIPT = (
    r"""set -u
mode=$1 home=$2 want=$3 jarvis=${4:-} path=${5:-} force=${6:-}
"""
    + HOME_LINES
    + DIGEST_FUNCTIONS
    + REQUIREMENTS_FUNCTIONS
    + r"""got=$(head -n 1 "$root/relay.pin" 2>/dev/null) || got=
if [ "$got" != "$want" ]; then printf '%s\n' "@@unset" "@@want $want" "@@at $got"; exit 0; fi
named=$jarvis
case $jarvis in "") jarvis="$home/bin/jarvis" ;; "~/"*) jarvis="$HOME/${jarvis#??}" ;; esac
if [ "$mode" = add ]; then
  case $path in "~/"*) path="$HOME/${path#??}" ;; /*) ;; *) path="$HOME/$path" ;; esac
  path=$(cd "$path" 2>/dev/null && pwd -P) \
    || { printf '%s\n' "no directory $5 on the site" >&2; exit 66; }
  JARVIS_ROOT="$root" JARVIS_NO_BUILTIN=1 "$jarvis" repo add "$path" $force </dev/null >&2
  repo_paths | grep -qxF -- "$path" \
    || { printf '%s\n' "jarvis did not register $path" >&2; exit 65; }
fi
listed=$(JARVIS_ROOT="$root" JARVIS_NO_BUILTIN=1 "$jarvis" repo list +json </dev/null) \
  || { echo "jarvis repo list +json failed" >&2; exit 1; }
printf '%s\n' "@@repos $(printf '%s\n' "$listed" | tail -n 1)"
repo_paths | while IFS= read -r dir; do
  name=${dir##*/}
  case $name in builtin|clio_relay_site) continue ;; esac
  requires=$(relay_requires "$home" "$dir" all "$jarvis" "$named") || requires=
  for p in "$dir/$name"/*/pkg.py; do
    [ -f "$p" ] || continue
    pkg=${p%/pkg.py}; pkg=${pkg##*/}
    files=$(relay_files "$dir/$name" "$pkg") || { printf '%s\n' "@@refused $name.$pkg"; continue; }
    printf '%s\n' "@@package $name.$pkg $(relay_digest "$files")"
    printf '%s\n' "$files" | sed 's/^/@@file /'
    [ -z "$requires" ] || printf '%s\n' "$requires" | sed 's/^/@@requires /'
  done
done
"""
)
"""List the packages of the site's root; with ``add``, register a repository first.

``sh -c PACKAGES_SCRIPT <$0> list|add <home> <pin> [jarvis] [path] [+force]``
(:func:`clio_relay.jarvis_submit.packages_command`). ``add`` runs ``jarvis repo
add <path>`` in the root and installs nothing: a repository's Python requirements
are provided only once a run of its package is approved.
When the root is not at the pin it prints ``@@unset``, then
``@@want`` with the pin and ``@@at`` with what the root's pin file holds. Else it
prints ``@@repos`` and JARVIS's ``jarvis repo list +json`` document
(each package's menu, contract and git source, as JARVIS reads them), then each
package's review digest as ``@@package <name> <digest>``, an ``@@file`` line
per reviewed file and an ``@@requires`` line per Python requirement its
repository declares (:data:`REQUIREMENTS_FUNCTIONS`, :func:`parse_packages`).
"""


def parse_packages(text: str) -> list[dict[str, Any]] | Unset:
    """Return the packages :data:`PACKAGES_SCRIPT` printed, or :class:`Unset` for ``@@unset``.

    Each is its digest, files and declared Python requirements (``requires``), with
    ``repo_dir``, ``git``, ``menu`` and
    ``contract`` from JARVIS's ``jarvis.repos.v1`` document.
    """
    lines = text.splitlines()
    if "@@unset" in lines:
        said = {tag: rest for tag, _space, rest in (line.partition(" ") for line in lines)}
        return Unset(want=said.get("@@want", "").strip(), at=said.get("@@at", "").strip())
    found: list[dict[str, Any]] = []
    listing: str | None = None
    item: dict[str, Any] | None = None
    for line in lines:
        tag, _space, rest = line.partition(" ")
        if tag == "@@repos":
            listing = rest
        elif tag == "@@package":
            name, _space, digest = rest.partition(" ")
            item = None
            if re.fullmatch(r"[0-9a-f]{64}", digest) and _NAME_PART.fullmatch(
                name.partition(".")[2] or "-"
            ):
                item = {"name": name, "digest": digest, "files": [], "requires": []}
                found.append(item)
        elif item is None:
            continue
        elif tag == "@@requires":
            if rest.strip():
                item["requires"].append(rest.strip())
        elif tag == "@@file":
            parts = rest.split(" ", 3)
            if len(parts) == 4 and parts[2].isdigit():
                item["files"].append(
                    {
                        "path": parts[3],
                        "sha256": parts[0],
                        "size": int(parts[2]),
                        "executable": parts[1] == "x",
                    }
                )
    if listing is None:
        raise Refusal(
            RefusalReason.UNREACHABLE,
            "the site's jarvis printed no document for `jarvis repo list +json`; "
            "set the site up again so its jarvis-cd is at relay's pin",
        )
    described = _described(listing)
    for each in found:
        each.update(described.get(each["name"], {}))
    return found


def _described(text: str) -> dict[str, dict[str, Any]]:
    """Each package of a ``jarvis.repos.v1`` document, by ``repo.package``.

    A document that does not parse is refused with the parse error and where it
    occurred; one of another schema is refused as a jarvis-cd at another pin.
    """
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        near = text[max(exc.pos - 40, 0) : exc.pos + 40]
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"the site's `jarvis repo list +json` document did not parse: {exc.msg} at "
            f"character {exc.pos} of {len(text)}, near {near!r}",
            parse_error=exc.msg,
            position=exc.pos,
            length=len(text),
        ) from exc
    schema = (
        cast(dict[str, Any], document).get("schema_version") if isinstance(document, dict) else None
    )
    if schema != "jarvis.repos.v1":
        raise Refusal(
            RefusalReason.UNREACHABLE,
            f"the site's `jarvis repo list +json` document is {schema or 'not an object'!s}, "
            "not jarvis.repos.v1; set the site up again so its jarvis-cd is at relay's pin",
        )
    document = cast(dict[str, Any], document)
    found: dict[str, dict[str, Any]] = {}
    for repo in cast(list[Any], document.get("repos") or []):
        if not isinstance(repo, dict):
            continue
        repo = cast(dict[str, Any], repo)
        for package in cast(list[Any], repo.get("packages") or []):
            if not isinstance(package, dict):
                continue
            package = cast(dict[str, Any], package)
            found[f"{repo.get('name')}.{package.get('name')}"] = {
                "repo_dir": str(repo.get("path") or ""),
                "git": repo.get("git") if isinstance(repo.get("git"), dict) else None,
                "menu": package.get("menu") if isinstance(package.get("menu"), list) else None,
                "contract": package.get("contract")
                if isinstance(package.get("contract"), dict)
                else None,
                "contract_error": str(package.get("contract_error") or ""),
            }
    return found
