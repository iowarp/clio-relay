"""The read-only ``exec`` list of a guarded site (RL24).

``exec`` on a guarded site takes an argument list, never a shell string, and
runs only commands that read: file listing and reading, scheduler queries,
a node's own state (memory, CPUs, NUMA, sockets, interfaces), module queries,
quota queries, Spack queries (find, info, spec) and JARVIS
read commands. A command is checked
argument by argument; relay quotes each argument, so no character in one can
start a second command.

The program must be named bare (found on the site's ``PATH``) or exactly as
the site's ``guard.yaml`` lists it, so a file someone wrote cannot pass as
``ls`` by being called ``/tmp/x/ls``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Sequence

_PLAIN_TOOLS = frozenset(
    {
        "cat",
        "df",
        "du",
        "free",
        "grep",
        "head",
        "hostname",
        "id",
        "ls",
        "lscpu",
        "md5sum",
        "nproc",
        "numastat",
        "pwd",
        "quota",
        "readlink",
        "realpath",
        "sha256sum",
        "stat",
        "tail",
        "uname",
        "uptime",
        "wc",
        "whoami",
    }
)
"""Programs that only read whatever their arguments: files, and a node's own
state (``free``, ``lscpu``, ``numastat``, ``uptime``; ``cat`` reads ``/proc``
and ``/sys``)."""

_FIND_ACTIONS = frozenset(
    {"-exec", "-execdir", "-ok", "-okdir", "-delete", "-fprint", "-fprint0", "-fprintf", "-fls"}
)
_PBSNODES_CHANGES = frozenset({"-o", "-r", "-c", "-N", "-C", "-A"})
_JARVIS_READS = {
    "ppl": frozenset({"list", "status", "print", "path"}),
    "repo": frozenset({"list"}),
    "pkg": frozenset({"readme", "help", "path"}),
    "execution": frozenset({"get", "list", "progress", "artifacts"}),
}
JARVIS_SITE_READS: dict[tuple[str, ...], int] = {
    ("sched", "info"): 0,
    ("rg", "facts", "show"): 0,
    ("rg", "nodefacts", "show"): 0,
    ("rg", "skill", "list"): 0,
    ("rg", "skill", "show"): 1,
}
"""JARVIS's reads of the site record: these words, this many names, then ``+json``
and nothing else, so no option can point JARVIS at another file or turn a read
into a write."""
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_MODULE_READS = frozenset(
    {"avail", "list", "spider", "show", "display", "help", "whatis", "keyword", "overview"}
)
_SRUN_OPTIONS = frozenset(
    {"--overlap", "-N", "--nodes", "-n", "--ntasks", "-w", "--nodelist", "-l", "--label"}
)
_SRUN_VALUED = frozenset({"-N", "--nodes", "-n", "--ntasks", "-w", "--nodelist", "--jobid"})


def _positionals(arguments: Sequence[str]) -> list[str]:
    return [item for item in arguments if not item.startswith("-")]


def _first_positional_in(arguments: Sequence[str], allowed: Collection[str]) -> bool:
    found = _positionals(arguments)
    return bool(found) and found[0] in allowed


def _find(arguments: Sequence[str]) -> str | None:
    bad = [item for item in arguments if item in _FIND_ACTIONS]
    return f"find {bad[0]} changes or runs things" if bad else None


def _file(arguments: Sequence[str]) -> str | None:
    if any(item in ("-C", "--compile") for item in arguments):
        return "file --compile writes a magic file"
    return None


_SCONTROL_READS = frozenset({"show", "listpids", "listjobs", "liststeps", "ping", "version"})


def _scontrol(arguments: Sequence[str]) -> str | None:
    options = {item for item in arguments if item.startswith("-")}
    if options - {"-d", "-o", "--details", "--oneliner"}:
        return "scontrol takes only -d and -o here"
    if not _first_positional_in(arguments, _SCONTROL_READS):
        return "only scontrol's queries (show, listpids, listjobs, liststeps, ping, version) read"
    return None


_FLUX_READS: dict[str, frozenset[str] | None] = {
    "jobs": None,
    "pstree": None,
    "uptime": None,
    "job": frozenset({"info", "eventlog", "status", "last", "id"}),
    "resource": frozenset({"list", "status", "info"}),
    "queue": frozenset({"list", "status"}),
    "overlay": frozenset({"status"}),
}


def _flux(arguments: Sequence[str]) -> str | None:
    if arguments and arguments[0] in _FLUX_READS:
        words = _FLUX_READS[arguments[0]]
        if words is None or _first_positional_in(arguments[1:], words):
            return None
    return (
        "only Flux's queries (jobs, job info|eventlog|status, resource list, queue list, ...) read"
    )


def _sacctmgr(arguments: Sequence[str]) -> str | None:
    options = {item for item in arguments if item.startswith("-")}
    if options - {"-n", "-p", "-P", "--noheader", "--parsable", "--parsable2"}:
        return "sacctmgr takes only output options here"
    if not _first_positional_in(arguments, ("show", "list")):
        return "only `sacctmgr show` and `sacctmgr list` read"
    return None


def _pbsnodes(arguments: Sequence[str]) -> str | None:
    bad = [item for item in arguments if item in _PBSNODES_CHANGES]
    return f"pbsnodes {bad[0]} changes a node" if bad else None


def _ss(arguments: Sequence[str]) -> str | None:
    for item in arguments:
        if item.startswith("--"):
            if item.partition("=")[0] in ("--kill", "--diag"):
                return f"ss {item.partition('=')[0]} closes sockets or writes a file"
        elif item.startswith("-") and ("K" in item or "D" in item):
            return "ss -K closes sockets and -D writes a file"
    return None


_IP_OBJECTS = frozenset(
    {"address", "addr", "a", "link", "l", "route", "r", "ro", "neighbour", "neighbor", "neigh"}
)
_IP_SHOWS = frozenset({"show", "sh", "list", "ls", "lst"})
_IP_OPTIONS = frozenset(
    {
        *("s", "stats", "statistics", "d", "details", "br", "brief", "j", "json"),
        *("p", "pretty", "o", "oneline", "c", "color", "h", "human", "r", "resolve"),
        *("4", "6", "0"),
    }
)


def _ip(arguments: Sequence[str]) -> str | None:
    index = 0
    while index < len(arguments) and arguments[index].startswith("-"):
        if arguments[index].lstrip("-").partition("=")[0] not in _IP_OPTIONS:
            return f"ip {arguments[index]} is not allowed here"
        index += 1
    rest = arguments[index:]
    if not rest or rest[0] not in _IP_OBJECTS or (len(rest) > 1 and rest[1] not in _IP_SHOWS):
        return "only `ip addr|link|route|neigh [show]` reads"
    return None


_NUMACTL_READS = frozenset({"-H", "--hardware", "-s", "--show"})


def _numactl(arguments: Sequence[str]) -> str | None:
    if not arguments or set(arguments) - _NUMACTL_READS:
        return "only `numactl -H` and `numactl -s` read; numactl otherwise runs a program"
    return None


def _lfs(arguments: Sequence[str]) -> str | None:
    if not arguments or arguments[0] not in ("quota", "df", "getstripe"):
        return "only `lfs quota`, `lfs df` and `lfs getstripe` read"
    return None


def _module(arguments: Sequence[str]) -> str | None:
    if not _first_positional_in(arguments, _MODULE_READS):
        return "only module queries (avail, list, spider, show, ...) read"
    return None


def _jarvis(arguments: Sequence[str]) -> str | None:
    if len(arguments) >= 2 and arguments[1] in _JARVIS_READS.get(arguments[0], ()):
        return None
    for words, names in JARVIS_SITE_READS.items():
        if tuple(arguments[: len(words)]) != words:
            continue
        rest = arguments[len(words) :]
        if (
            len(rest) == names + 1
            and rest[-1] == "+json"
            and all(_NAME.fullmatch(item) for item in rest[:-1])
        ):
            return None
        shape = " ".join([*words, *["NAME"] * names, "+json"])
        return f"jarvis {' '.join(words)} reads here only as `jarvis {shape}`"
    return (
        "only JARVIS read commands (ppl list/status/print/path, repo list, sched info +json, "
        "rg facts show +json, rg skill list|show +json, ...) read"
    )


SPACK_READS = frozenset({"find", "info", "spec"})
"""Spack's read-only queries. None installs, builds or changes a config."""
_SPACK_GLOBAL_FLAGS = frozenset({"-E", "--no-env", "--color=never", "--color=auto"})


def spack_refusal(arguments: Sequence[str]) -> str | None:
    """Return why a Spack command does not only read, or None for find, info and spec.

    No option may name another config scope or environment (``-C``, ``-e``,
    ``-D``): a config there could add a package repository, and ``spack info``
    imports a repository's package files, which is running code.
    """
    index = 0
    while index < len(arguments) and arguments[index].startswith("-"):
        if arguments[index] not in _SPACK_GLOBAL_FLAGS:
            return f"spack {arguments[index]} is not allowed here"
        index += 1
    if index >= len(arguments) or arguments[index] not in SPACK_READS:
        return "only `spack find`, `spack info` and `spack spec` read"
    return None


Check = Callable[[Sequence[str]], str | None]

SCHEDULER_READS: dict[str, dict[str, Check | None]] = {
    "slurm": {
        "squeue": None,
        "sinfo": None,
        "sacct": None,
        "sstat": None,
        "sprio": None,
        "sshare": None,
        "scontrol": _scontrol,
        "sacctmgr": _sacctmgr,
    },
    "pbs": {"qstat": None, "tracejob": None, "pbs_rstat": None, "pbsnodes": _pbsnodes},
    "lsf": {
        "bjobs": None,
        "bhist": None,
        "bacct": None,
        "bpeek": None,
        "bhosts": None,
        "bqueues": None,
        "busers": None,
        "lshosts": None,
        "lsload": None,
    },
    "flux": {"flux": _flux},
}
"""Every scheduler's read-only queries, in one place: a program that only reads
maps to None, one that reads only with some arguments to its check. A query
that reads on one scheduler reads on all of them, so a job's own facts
(per-step usage, its processes, its nodes) are as readable on PBS, LSF or Flux
as on Slurm."""

PLAIN = _PLAIN_TOOLS | frozenset(
    program
    for queries in SCHEDULER_READS.values()
    for program, check in queries.items()
    if check is None
)
"""Programs that only read, whatever their arguments."""

RESTRICTED: dict[str, Check] = {
    "file": _file,
    "find": _find,
    "ip": _ip,
    "lfs": _lfs,
    "module": _module,
    "numactl": _numactl,
    "ss": _ss,
    **{
        program: check
        for queries in SCHEDULER_READS.values()
        for program, check in queries.items()
        if check is not None
    },
}
"""Programs that read only with some arguments."""


def _srun(arguments: Sequence[str], held_jobs: Collection[str]) -> tuple[str | None, list[str]]:
    """Split ``srun --jobid=N --overlap ...`` into a refusal or the inner command.

    N must be a job relay holds live on this site (a run, a serve or a warm
    allocation), so a read reaches only that job's own nodes.
    """
    job: str | None = None
    overlap = False
    index = 0
    while index < len(arguments) and arguments[index].startswith("-"):
        option, eq, value = arguments[index].partition("=")
        if option not in _SRUN_OPTIONS and option != "--jobid":
            return f"srun {option} is not allowed here", []
        if option in _SRUN_VALUED and not eq:
            index += 1
            if index >= len(arguments):
                return f"srun {option} needs a value", []
            value = arguments[index]
        if option == "--jobid":
            job = value
        overlap = overlap or option == "--overlap"
        index += 1
    if job is None or not overlap:
        return "srun runs here only as `srun --jobid=<job relay holds> --overlap <command>`", []
    if job not in held_jobs:
        holds = ", ".join(sorted(held_jobs)) or "none"
        return (
            f"job {job} is not a live allocation relay holds on this site (it holds: {holds})",
            [],
        )
    inner = list(arguments[index:])
    if not inner:
        return "srun needs a command to run in the allocation", []
    return None, inner


def is_spack(program: str, spack: Collection[str] = ()) -> bool:
    """Return whether ``program`` is Spack: bare, or a Spack the site's guard lists."""
    return program == "spack" or program in spack


def runs_spack(command: Sequence[str], spack: Collection[str] = ()) -> bool:
    """Return whether ``command`` runs Spack on the login node, directly or after ``env``."""
    if not command:
        return False
    if command[0] == "env":
        _reason, inner = _env(command[1:])
        return bool(inner) and is_spack(inner[0], spack)
    return is_spack(command[0], spack)


SPACK_ENV = {"SPACK_DISABLE_LOCAL_CONFIG": frozenset({"1", "true"})}
"""What ``env NAME=VALUE spack ...`` may set before a Spack query: only dropping
the user scope, never pointing Spack at another config."""


def _env(arguments: Sequence[str]) -> tuple[str | None, list[str]]:
    """Split ``env NAME=VALUE ... spack ...`` into a refusal or the Spack command."""
    index = 0
    while index < len(arguments) and "=" in arguments[index]:
        name, _eq, value = arguments[index].partition("=")
        if value not in SPACK_ENV.get(name, ()):
            return "env may set only SPACK_DISABLE_LOCAL_CONFIG=1 here", []
        index += 1
    inner = list(arguments[index:])
    if not inner or inner[0].startswith("-"):
        return "env runs here only as `env NAME=VALUE ... spack <query>`", []
    return None, inner


def refusal(
    command: Sequence[str],
    *,
    extra: Collection[str] = (),
    jarvis: str = "jarvis",
    held_jobs: Collection[str] = (),
    spack: Collection[str] = (),
) -> str | None:
    """Return why ``command`` may not run on a guarded site, or None when it only reads."""
    if not command:
        return "exec needs a command"
    if any("\x00" in item for item in command):
        return "an argument holds a NUL byte"
    program, arguments = command[0], list(command[1:])
    if program in extra:
        return None
    if program in ("jarvis", jarvis):
        return _jarvis(arguments)
    if is_spack(program, spack):
        return spack_refusal(arguments)
    if program == "env":
        reason, inner = _env(arguments)
        if reason is not None:
            return reason
        if not is_spack(inner[0], spack):
            return "env runs here only before a Spack query"
        return spack_refusal(inner[1:])
    if "/" in program:
        return f"name the program bare, not as {program!r}"
    if program == "srun":
        reason, inner = _srun(arguments, held_jobs)
        if reason is not None:
            return reason
        if inner[0] == "srun":
            return "srun inside srun is not allowed"
        return refusal(inner, extra=extra, jarvis=jarvis, held_jobs=(), spack=spack)
    if program in PLAIN:
        return None
    check = RESTRICTED.get(program)
    if check is not None:
        return check(arguments)
    return f"{program} is not on the read-only list"


def listed(extra: Collection[str] = ()) -> list[str]:
    """Return the programs the read-only list names, for a refusal's guidance."""
    return sorted({*PLAIN, *RESTRICTED, "jarvis", "spack", "srun", *extra})
