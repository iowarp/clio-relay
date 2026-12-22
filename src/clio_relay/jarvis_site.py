"""JARVIS on a site: its JARVIS root, what relay sets it up with, and its packages (RL24, RL42).

Every site has one current JARVIS install of relay's, and every JARVIS call relay
makes there exports its root as ``JARVIS_ROOT`` (:data:`HOME_LINES`). The person's
own ``~/.ppi-jarvis`` is never touched. :data:`clio_relay.jarvis_installs.SETUP_SCRIPT`
sets each install up in its own directory, so an update never changes what a
submitted job runs: jarvis-cd at :data:`JARVIS_PIN` as a uv tool, the root
(without jarvis-cd's builtin) on the site's JARVIS state, ``<CLIO site home>/jarvis``
(:data:`SITE_ROOT_DIR`), clio-jarvis at :data:`CLIO_JARVIS_REF`, and clio-jarvis's
Python requirements (:data:`REQUIREMENTS_FUNCTIONS`). A person's own repository
joins it with ``jarvis repo add <path>`` (:data:`PACKAGES_SCRIPT`'s ``add``), which
installs nothing.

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

JARVIS_PIN = "ca160d4f6615aede4c8051fe048f3eef1b6d5c5b"
"""The jarvis-cd commit relay installs on a site (jarvis-cd ``main``: ``install_query`` reads
every valid Spack spec form, including virtual edge attributes like ``^[virtuals=gl] osmesa``;
pip unpacks beside the environment it fills, not in the node's own temp)."""
JARVIS_SOURCE = f"git+https://github.com/grc-iit/jarvis-cd@{JARVIS_PIN}"
CLIO_JARVIS_URL = "https://github.com/iowarp/clio-jarvis"
CLIO_JARVIS_REF = "14b4cc2beb6260bace6a6f3abda02cd9cdb31470"
"""The clio-jarvis ref relay registers in a site's root (clio-jarvis develop: slicer3d supports
offscreen EGL and OSMesa and discovers Mesa prefixes from JARVIS's site catalog, gray_scott emits
a structured completion line, and flushwrap checks the parent directory to avoid NFS negative
dentries on multi-node BP5 startup)."""
CLIO_JARVIS = "clio_jarvis"
SITE_ROOT_DIR = "jarvis"
"""The site's JARVIS state under the CLIO site home: config (pipelines), private and the
default shared directory. Before each install had its own directory, it was the root too."""
SETUP_DIRS = (SITE_ROOT_DIR, "bin", "uv-tools", "uv-python", "jarvis-cd")
"""What setup writes under the CLIO site home: the state, uv (and the jarvis and venv of
the layout before installs had directories), uv's Python, and the installs."""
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
            f"{name} is one of jarvis-cd's builtin packages, which are not run here. Read "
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


def root_sentence(site: str, unset: Unset) -> str:
    """The true sentence about ``site``'s JARVIS: what is there, and what setup adds.

    Each pin is an install of its own (:mod:`clio_relay.jarvis_installs`): setting this
    relay's up leaves another pin's install as it is for the relays and jobs using it.
    """
    want = pin_words(unset.want)
    if unset.at:
        return (
            f"{site} has JARVIS at {pin_words(unset.at)}, not at the pinned {want}; one "
            "is set up beside it and that one is left as it is"
        )
    return f"{site} has no JARVIS root set up for these jobs; one is set up at {want}"


INSTALL_FUNCTIONS = r"""relay_install() (
  [ -n "$2" ] || exit 1
  for d in "$1/jarvis-cd/current" "$1/jarvis-cd/installs"/*; do
    [ "$(head -n 1 "$d/root/relay.pin" 2>/dev/null)" = "$2" ] || continue
    d=$(cd -P "$d" 2>/dev/null && pwd) || continue
    date +%s > "$d/relay.used" 2>/dev/null || :
    printf '%s\n' "$d"
    exit 0
  done
  exit 1
)
relay_pick() {
  if cur=$(relay_install "$1" "$2"); then return 0; fi
  cur=
  if [ -n "$2" ] && [ "$(head -n 1 "$1/jarvis/relay.pin" 2>/dev/null)" = "$2" ]; then
    date +%s > "$1/jarvis/relay.used" 2>/dev/null || :
    return 0
  fi
  cur=$(cd -P "$1/jarvis-cd/current" 2>/dev/null && pwd) || cur=
}
"""
"""How every relay finds its own JARVIS install on a site, by its pin, never by a shared link.

``relay_install HOME WANT`` prints the real path of the install under
``HOME/jarvis-cd`` whose root's ``relay.pin`` says ``WANT``
(:func:`site_pin`), and stamps it ``relay.used`` (epoch seconds), so setup's clean keeps an
install a relay still uses (:data:`clio_relay.jarvis_installs.CLEAN_FUNCTIONS`); it exits 1
when there is none. ``relay_pick HOME WANT`` sets ``$cur`` to that install; to empty when the
root set up before installs had directories (``HOME/jarvis``) is at ``WANT``; else, with
nothing at ``WANT``, to the install ``jarvis-cd/current`` names, or empty, so the caller
reads the pin the site does have there and refuses (``current`` is the link relays before
2.0.0a119 resolve; no relay moves it any more once it exists).
"""

HOME_LINES = (
    r"""case $home in
  "~") home=$HOME ;;
  "~/"*) home="$HOME/${home#??}" ;;
  /*) ;;
  *) home="$HOME/$home" ;;
esac
"""
    + INSTALL_FUNCTIONS
    + r"""relay_resolve() {
  relay_pick "$home" "$want"
  if [ -n "$cur" ]; then
    root="$cur/root" own="$cur/bin/jarvis"
  else
    root="$home/jarvis" own="$home/bin/jarvis"
  fi
}
relay_resolve
"""
)
"""Shell lines that make ``$home`` absolute (relative is from the home directory) and set
``$root`` and ``$own`` to the JARVIS root and ``jarvis`` program of the install at relay's
pin ``$want``, by their real paths (:data:`INSTALL_FUNCTIONS`), and ``$cur`` to the install.
A site set up before installs had their own directories has them at ``<home>/jarvis`` and
``<home>/bin/jarvis``, and ``$cur`` is empty. With no install at ``$want`` they name what
the site has, whose pin is not ``$want``, so the caller refuses or sets ``$want`` up."""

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
root_field() {
  sed -n "s/^$1:[[:space:]]*//p" "$root/jarvis_config.yaml" 2>/dev/null \
    | sed "s/^['\"]//; s/['\"]\$//" | head -n 1
}
root_shared() { root_field shared_dir; }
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
        print("this Python has no tomllib, so no requirements are checked of " + path,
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
relay_check_repo_py='
import os, re, sys
root = sys.argv[1]
ver = ".".join(map(str, sys.version_info[:3]))
pyproject = os.path.join(root, "pyproject.toml")
if os.path.isfile(pyproject):
    try:
        import tomllib
    except ImportError:
        try:
            import tomli as tomllib
        except ImportError:
            tomllib = None
    if tomllib is not None:
        with open(pyproject, "rb") as f:
            req_py = str(tomllib.load(f).get("project", {}).get("requires-python") or "").strip()
        if req_py:
            ok = True
            try:
                from packaging.specifiers import SpecifierSet
                ok = SpecifierSet(req_py).contains(ver, prereleases=True)
            except Exception:
                pat = r"(>=|==|~=|>|<|<=)\s*([0-9]+(?:\.[0-9]+)*)"
                for op, target in re.findall(pat, req_py):
                    want = tuple(int(x) for x in target.split("."))
                    have = sys.version_info[: len(want)]
                    bad = (
                        (op == ">=" and have < want)
                        or (op == ">" and have <= want)
                        or (op == "==" and have != want)
                        or (op == "<=" and have > want)
                        or (op == "<" and have >= want)
                        or (op == "~=" and (have < want or have[:1] != want[:1]))
                    )
                    if bad:
                        ok = False
            if not ok:
                msg = (
                    f"pyproject.toml requires-python {req_py!r} does not match "
                    f"the site\x27s JARVIS Python {ver}"
                )
                print(msg, file=sys.stderr)
                sys.exit(65)
skip = {"__pycache__", ".git", ".venv", "venv"}
for cur, dirs, files in os.walk(root):
    dirs[:] = sorted(d for d in dirs if d not in skip)
    for name in sorted(files):
        if not name.endswith(".py"):
            continue
        full = os.path.join(cur, name)
        rel = os.path.relpath(full, root)
        try:
            with open(full, "rb") as f:
                src = f.read()
            compile(src, rel, "exec")
        except SyntaxError as exc:
            loc = f"{rel}:{exc.lineno}" if exc.lineno else rel
            print(
                f"{loc}: SyntaxError under the site\x27s JARVIS Python {ver}: {exc.msg}",
                file=sys.stderr,
            )
            sys.exit(65)
'
relay_python() {
  if [ -z "$3" ]; then
    base=${2%/bin/jarvis}
    for py in "$base/tools/jarvis-cd/bin/python" "$base/tools/jarvis-cd/Scripts/python.exe" \
      "$base/uv-tools/jarvis-cd/bin/python" "$base/uv-tools/jarvis-cd/Scripts/python.exe"; do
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
    printf '%s\n' "no Python found for $program, so no requirements of $dir are read" >&2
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
      "Install them there, or remove the site's jarvis setting to use the pinned one." >&2
    exit 1
  fi
  py=$(relay_python "$home" "$program" "$named")
  wanted=$(relay_requires "$home" "$dir" all "$program" "$named") || exit 1
  uv=$(command -v uv 2>/dev/null) || uv="$home/bin/uv"
  [ -x "$uv" ] || {
    printf '%s\n' "no uv to install ${dir##*/}'s requirements" >&2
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
missing, it installs them into the venv beside ``PROGRAM`` (the install's
jarvis-cd tool, ``uv pip install --no-build``: wheels, so no build runs). With a JARVIS the
site's ``jarvis`` setting names, it installs nothing and exits 1 naming what is
missing. ``relay_python`` finds that Python: the venv, else the program's shebang.

The site script runs ``relay_provide STEPS HOME PROGRAM NAMED``, ``relay_requirements``
for each step's repository (``repo_paths``), once the steps' reviewed digests, which
cover their ``pyproject.toml``, hold; setup runs ``relay_requirements`` only for
clio-jarvis at its pinned ref. Adding a repository installs nothing.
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
case $jarvis in "") jarvis=$own ;; "~/"*) jarvis="$HOME/${jarvis#??}" ;; esac
py=$(relay_python "$home" "$jarvis" "$named") || py=
if [ "$mode" = add ]; then
  case $path in "~/"*) path="$HOME/${path#??}" ;; /*) ;; *) path="$HOME/$path" ;; esac
  path=$(cd "$path" 2>/dev/null && pwd -P) \
    || { printf '%s\n' "no directory $5 on the site" >&2; exit 66; }
  if [ -n "$py" ]; then
    "$py" -c "$relay_check_repo_py" "$path" </dev/null || exit $?
  fi
  JARVIS_ROOT="$root" JARVIS_NO_BUILTIN=1 "$jarvis" repo add "$path" $force </dev/null >&2
  repo_paths | grep -qxF -- "$path" \
    || { printf '%s\n' "jarvis did not register $path" >&2; exit 65; }
fi
if [ -n "$py" ]; then
  pyver=$("$py" -c 'import sys; print(".".join(map(str, sys.version_info[:3])))' \
    </dev/null 2>/dev/null) || pyver=
  [ -z "$pyver" ] || printf '%s\n' "@@python $pyver"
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


def parse_site_python(text: str) -> str | None:
    """Return the site's JARVIS Python version ``PACKAGES_SCRIPT`` printed, if any."""
    for line in text.splitlines():
        tag, _space, rest = line.partition(" ")
        if tag == "@@python" and rest.strip():
            return rest.strip()
    return None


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
            "set the site up again so its jarvis-cd is at the pinned version",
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
            "not jarvis.repos.v1; set the site up again so its jarvis-cd is at the "
            "pinned version",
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
