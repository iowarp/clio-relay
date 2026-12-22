"""``packages(op="new")``: a package made around one script, on the site, in one call.

Work on a site runs as a JARVIS package, and writing a package by hand (a repository, the
shared contract helpers, ``pkg.py``, ``contract.yaml``) is a lot for a script that converts,
segments or measures something. clio-jarvis writes all of that from the script
(``python -m clio_jarvis new``); the site's JARVIS root already holds clio-jarvis and the
Python it needs, so the repository is made there, beside the root, and then registered
with the same ``jarvis repo add`` as ``op="add"``.

:data:`SCAFFOLD_SCRIPT` is what runs on the site; :func:`new_package` is the operation.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Annotated, Any, Literal

import mcp_types
from fastmcp import FastMCP
from fastmcp.tools import ToolResult
from pydantic import Field

from clio_relay.jarvis_site import HOME_LINES, REQUIREMENTS_FUNCTIONS, Unset, site_pin
from clio_relay.jarvis_submit import not_at_pin, not_run_here
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.quoting import quoted
from clio_relay.surface.elicit import refusal_result
from clio_relay.surface.package_tool import packages as packages_op
from clio_relay.surface.results import CHANGE, text

if TYPE_CHECKING:
    from clio_relay.surface.server import RelayServer
    from clio_relay.surface.service import RelayService

NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
PARAMETER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
MADE_DIR = "script-packages"
"""Where the made repositories live, under relay's home on the site."""

SCAFFOLD_SCRIPT = (
    r"""set -u
home=$1 want=$2 jarvis=${3:-} force=${4:-} script=$5 repo=$6 package=$7
shift 7
"""
    + HOME_LINES
    + REQUIREMENTS_FUNCTIONS
    + r"""got=$(head -n 1 "$root/relay.pin" 2>/dev/null) || got=
if [ "$got" != "$want" ]; then printf '%s\n' "@@unset" "@@want $want" "@@at $got"; exit 0; fi
named=$jarvis
case $jarvis in "") jarvis=$own ;; "~/"*) jarvis="$HOME/${jarvis#??}" ;; esac
case $repo in ""|*[!a-z0-9_]*) printf '%s\n' "bad repository name" >&2; exit 64 ;; esac
given=$script
case $script in "~/"*) script="$HOME/${script#??}" ;; /*) ;; *) script="$HOME/$script" ;; esac
[ -f "$script" ] || { printf '%s\n' "no file $given on the site" >&2; exit 66; }
py=$(relay_python "$home" "$jarvis" "$named") \
  || { printf '%s\n' "the site's JARVIS has no Python relay can find" >&2; exit 69; }
"$py" -c '
import sys
ver = ".".join(map(str, sys.version_info[:3]))
path, label = sys.argv[1], sys.argv[2]
try:
    with open(path, "rb") as f:
        src = f.read()
    compile(src, label, "exec")
except SyntaxError as exc:
    loc = f"{label}:{exc.lineno}" if exc.lineno else label
    msg = f"{loc}: SyntaxError under the site\x27s JARVIS Python {ver}: {exc.msg}"
    print(msg, file=sys.stderr)
    sys.exit(65)
' "$script" "$given" </dev/null || exit $?
clone="$root/repos/clio_jarvis"
[ -f "$clone/clio_jarvis/scaffold.py" ] \
  || { printf '%s\n' "the site's clio-jarvis cannot make a package from a script" >&2; exit 69; }
dest="$home/"""
    + MADE_DIR
    + r""""
mkdir -p "$dest" || exit 73
case $package in ""|*[!a-z0-9_]*) printf '%s\n' "bad package name" >&2; exit 64 ;; esac
if [ -e "$dest/$repo/$repo/$package" ]; then
  [ "$force" = +force ] \
    || { printf '%s\n' "$repo already has a package named $package" >&2; exit 65; }
  rm -rf "${dest:?}/$repo/$repo/$package"
fi
( cd "$clone" && "$py" -m clio_jarvis new "$repo" "$package" \
    --script "$script" --dest "$dest" "$@" ) >&2 </dev/null || exit 64
printf '%s\n' "@@made $dest/$repo"
"""
)
"""Make a package around a script with the site's clio-jarvis, in
``<home>/script-packages/<repo>``: a new repository, or one made here before, which then
holds the package beside its others.

``sh -c SCAFFOLD_SCRIPT <$0> <home> <pin> <jarvis> <+force|''> <script> <repo> <package>
[--param name=default ...] [--output PATTERN ...] [--needs REQ ...] [--summary TEXT]``.
It prints ``@@made <path>``; ``@@unset`` with the pins when the root is not at relay's pin,
as :data:`~clio_relay.jarvis_site.PACKAGES_SCRIPT` does. Exit 65: the repository already
has that package and ``force`` was not given (``force`` replaces that package only);
66: no such script; 64: clio-jarvis refused the request (its reason is on stderr); 69: the
site cannot do it.
"""


def split_name(name: str) -> tuple[str, str]:
    """``repo.package`` as its two names, each lower_snake_case."""
    repo, dot, package = name.partition(".")
    if not dot or not NAME.match(repo) or not NAME.match(package):
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            f"name {name!r}: give it as <repo>.<package>, each lower_snake_case and starting "
            "with a letter, for example ct_tools.porosity_sweep",
        )
    return repo, package


def scaffold_arguments(
    parameters: dict[str, Any] | None,
    outputs: list[str] | None,
    needs: list[str] | None,
    summary: str,
) -> list[str]:
    """The options of ``clio_jarvis new`` for what the caller declared."""
    arguments: list[str] = []
    for key, default in (parameters or {}).items():
        if not PARAMETER.match(str(key)):
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                f"parameter {key!r}: lower_snake_case, starting with a letter",
            )
        if isinstance(default, bool) or not isinstance(default, str | int | float):
            raise Refusal(
                RefusalReason.INVALID_ARGUMENTS,
                f"parameter {key!r}: its default is text or a number (it sets the type)",
            )
        arguments += ["--param", f"{key}={default}"]
    for pattern in outputs or []:
        arguments += ["--output", str(pattern)]
    for requirement in needs or []:
        arguments += ["--needs", str(requirement)]
    if summary.strip():
        arguments += ["--summary", summary.strip()]
    return arguments


def scaffold_command(
    home: str,
    jarvis: str,
    *,
    script: str,
    repo: str,
    package: str,
    arguments: list[str],
    force: bool,
) -> list[str]:
    """The argv that runs :data:`SCAFFOLD_SCRIPT` for the site home."""
    return [
        "sh",
        "-c",
        SCAFFOLD_SCRIPT,
        "clio-relay-package-new",
        home,
        site_pin(jarvis),
        jarvis,
        "+force" if force else "",
        script,
        repo,
        package,
        *arguments,
    ]


def parse_made(text: str) -> str | Unset:
    """The repository path :data:`SCAFFOLD_SCRIPT` printed, or :class:`Unset`."""
    lines = text.splitlines()
    if "@@unset" in lines:
        said = {tag: rest for tag, _space, rest in (line.partition(" ") for line in lines)}
        return Unset(want=said.get("@@want", "").strip(), at=said.get("@@at", "").strip())
    for line in lines:
        if line.startswith("@@made "):
            return line[len("@@made ") :].strip()
    raise Refusal(RefusalReason.UNREACHABLE, "the site made no repository and gave no reason")


async def new_package(
    service: RelayService,
    site_id: str,
    *,
    name: str,
    script: str,
    parameters: dict[str, Any] | None = None,
    outputs: list[str] | None = None,
    needs: list[str] | None = None,
    summary: str = "",
    force: bool = False,
) -> dict[str, Any]:
    """Make ``name`` around ``script`` on the site, register it, and list the site's packages.

    ``script`` is a file already on the site (from ``files``). The package runs it on one
    node as ``python <script> --<parameter> <value> ... --out <run directory>``, keeps its
    output in ``run.log`` and records the run in ``clio-run-result.json``.
    """
    repo, package = split_name(name)
    if not script.strip():
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, "script: the script's path on the site")
    arguments = scaffold_arguments(parameters, outputs, needs, summary)
    site = service.site(site_id)
    adapter = service.adapter_for(site, "run")
    if not adapter.runs_packages:
        raise not_run_here(adapter.name)
    home = await adapter.jarvis_home()
    if home is None:
        raise not_run_here(adapter.name)
    jarvis = str(getattr(adapter.config, "jarvis", "") or "")
    argv = scaffold_command(
        home, jarvis, script=script, repo=repo, package=package, arguments=arguments, force=force
    )
    result = await adapter.exec(argv, timeout_s=None, max_output_bytes=1 << 20)
    if result.exit_code != 0:
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            f"making {name} on {site.title} failed: {quoted(result.stderr, 'no output')}"
            + (" Pass force=true to replace that package." if result.exit_code == 65 else ""),
            exit_code=result.exit_code,
        )
    made = parse_made(result.stdout)
    if isinstance(made, Unset):
        raise not_at_pin(site.title, made)
    # The repository is relay's own folder: registering it again after it grew is a replace.
    listed = await packages_op(service, site_id, add=made, force=True)
    listed["made"] = {
        "name": name,
        "repository": made,
        "runs": f"python {script.rsplit('/', 1)[-1]} --<parameter> <value> ... --out <run dir>",
        "next": (
            f"run(site={site_id!r}, spec={{'package': {{'name': {name!r}, "
            "'parameters': {...}}})"
        ),
    }
    return listed


def install(server: FastMCP[Any], relay: RelayServer) -> None:
    """Register the ``packages`` tool: ``add`` a repository, or make a ``new`` package."""

    @server.tool(
        name="packages",
        title="Add a package to a site's JARVIS root, or make one from a script",
        annotations=CHANGE,
    )
    async def packages(  # pyright: ignore[reportUnusedFunction]
        op: Literal["add", "new"],
        site: Annotated[str, Field(description="The site id")],
        path: Annotated[
            str,
            Field(description="add: the repository directory on the site, from files"),
        ] = "",
        name: Annotated[
            str,
            Field(description="new: the package's name, <repo>.<package>, lower_snake_case"),
        ] = "",
        script: Annotated[
            str,
            Field(description="new: the script's path on the site, from files"),
        ] = "",
        parameters: Annotated[
            dict[str, Any] | None,
            Field(
                description=(
                    "new: each parameter with its default; the script receives every "
                    "one as --name value. The default's form sets the type"
                )
            ),
        ] = None,
        outputs: Annotated[
            list[str] | None,
            Field(
                description=(
                    "new: files the script writes, relative to the run directory it "
                    "receives as --out (a name or a pattern such as overlays/*.png)"
                )
            ),
        ] = None,
        needs: Annotated[
            list[str] | None,
            Field(description="new: pip requirements the script imports"),
        ] = None,
        summary: Annotated[
            str, Field(description="new: one or two sentences on what the package does")
        ] = "",
        force: Annotated[
            bool, Field(description="add: replace the repository; new: replace that package")
        ] = False,
    ) -> ToolResult:
        """Give a site a JARVIS package to run, then list the site's packages.

        new makes a package around one script of your own, on the site, in this one
        call: upload the script with files, then name it, declare its parameters, the
        files it writes and what it imports. The package runs the script on a compute
        node as `python <script> --<parameter> <value> ... --out <run directory>`,
        keeps what it prints in run.log and records the run. This is how a conversion,
        a segmentation, an analysis or a mesh you wrote runs as a job: run then starts
        it with `package: {name, parameters}`, with a job card, its inputs and outputs
        on record, and a name the next run or another person can use.

        add registers a JARVIS repository written by hand: copy its directory, laid out
        <name>/<name>/<package>/pkg.py, into the site's user space with files first and
        give that site path. It runs jarvis repo add there and installs nothing.

        Several scripts of one piece of work share a repository: new with the same <repo>
        and another <package> adds to it. force replaces that package (for add, the
        repository). The Python requirements a
        repository declares are part of each package's review digest and card; relay
        installs them into the site's JARVIS (wheels only) once a run is approved. A
        guarded site reviews each package by its digest before its first run there. To
        list what a site's root holds, use packages_read, which only reads."""
        try:
            if op == "new":
                result = await new_package(
                    relay.service,
                    site,
                    name=name,
                    script=script,
                    parameters=parameters,
                    outputs=outputs,
                    needs=needs,
                    summary=summary,
                    force=force,
                )
            else:
                if not path:
                    raise Refusal(
                        RefusalReason.INVALID_ARGUMENTS,
                        "add needs path: the repository directory on the site",
                    )
                result = await packages_op(relay.service, site, add=path, force=force)
        except Refusal as refusal:
            return refusal_result(refusal)
        return ToolResult(
            content=[mcp_types.TextContent(type="text", text=text(result))],
            structured_content=result,
        )
