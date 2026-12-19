"""Work on a site is a package run: what ``exec`` and a bare ``run`` may not start.

A job a scheduler command starts from the login side (``sbatch job.sh``), or a bare
executable handed to ``run``, is outside what relay keeps of a run: there is no
package, so no declared parameters or outputs, no review digest, no record of what
ran with which inputs that the next conversation or another person can name and
rerun. This module finds those two cases in a request and words the refusal, which
says what is lost and how the same work runs as a package.

It reads the argument list only. A scheduler command hidden inside a script file,
or built by a program at run time, is not seen here; the login allowance
(:mod:`clio_relay.login_load`) is what bounds such a command.
"""

from __future__ import annotations

import shlex
from collections.abc import Mapping, Sequence

from clio_relay.adapters.hooks import GuardDecision
from clio_relay.jobs.refusals import RefusalReason

SUBMITTERS = frozenset(
    {
        "sbatch",
        "srun",
        "salloc",
        "qsub",
        "qrsh",
        "qlogin",
        "bsub",
        "jsrun",
        "aprun",
        "msub",
        "oarsub",
        "condor_submit",
        "cqsub",
    }
)
"""Programs that hand work to a batch scheduler."""
FLUX_SUBMITS = frozenset({"submit", "run", "batch", "alloc", "bulksubmit"})
"""``flux`` subcommands that start a job; its other subcommands only read."""
SHELLS = frozenset({"sh", "bash", "dash", "zsh", "ksh", "csh", "tcsh", "fish"})
PREFIXES = frozenset(
    {"env", "nohup", "nice", "ionice", "time", "setsid", "stdbuf", "exec", "command"}
)
"""Programs that run the command that follows them."""
SEPARATORS = frozenset({";", "&&", "||", "|", "&", "(", ")", "{", "}", "then", "do", "else"})

PACKAGE_ROUTE = (
    "Run it as a JARVIS package instead. For a script of your own, "
    "packages(op='new', site=..., name='<repo>.<package>', script=<its path on the site>, "
    "parameters={...}, outputs=[...], needs=[...]) writes the package around the script "
    "and registers it in one call; then run(site=..., spec={'package': {'name': "
    "'<repo>.<package>', 'parameters': {...}}}) starts it on a compute node, with a job "
    "card, its parameters and outputs on record, and a name the next run can use. The "
    "jarvis-package skill covers a package that needs more than one script."
)
"""How the refused work is done properly; every refusal here ends with it."""
WHAT_IS_LOST = (
    "leaves no package behind: no declared parameters or outputs, no record of what ran "
    "with which inputs, nothing the person or the next conversation can name and rerun"
)


def _program(word: str) -> str:
    return word.rsplit("/", 1)[-1]


def _simple_commands(script: str) -> list[list[str]]:
    """The simple commands of a shell line, each as its words."""
    lexer = shlex.shlex(script, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    try:
        words = list(lexer)
    except ValueError:  # an unbalanced quote: nothing can be read from it
        return []
    commands: list[list[str]] = [[]]
    for word in words:
        if word in SEPARATORS or set(word) <= set(";&|()"):
            commands.append([])
        else:
            commands[-1].append(word)
    return [command for command in commands if command]


def _first_submitter(words: Sequence[str], depth: int = 0) -> str | None:
    index = 0
    while index < len(words):
        program = _program(words[index])
        if "=" in words[index] and not words[index].startswith("-") and index == 0:
            index += 1  # VAR=value before the command
            words = words[index:]
            index = 0
            continue
        if program in PREFIXES:
            index += 1
            while index < len(words) and (
                words[index].startswith("-")
                or "=" in words[index]
                or words[index].replace(".", "", 1).isdigit()  # an option's value: nice -n 5
            ):
                index += 1
            continue
        break
    if index >= len(words):
        return None
    program, rest = _program(words[index]), list(words[index + 1 :])
    if program in SUBMITTERS:
        return program
    if program == "flux" and rest and rest[0] in FLUX_SUBMITS:
        return f"flux {rest[0]}"
    if program in SHELLS and depth < 3:
        for position, word in enumerate(rest):
            if word.startswith("-") and not word.startswith("--") and "c" in word[1:]:
                if position + 1 < len(rest):
                    for command in _simple_commands(rest[position + 1]):
                        found = _first_submitter(command, depth + 1)
                        if found:
                            return found
                break
    return None


def submitter(command: Sequence[str], held_jobs: Mapping[str, str] | None = None) -> str | None:
    """The scheduler submission ``command`` would make, or ``None``.

    ``srun --jobid=<id> --overlap ...`` inside an allocation relay holds (``held_jobs``,
    by native job id) starts nothing new and is not a submission.
    """
    found = _first_submitter(list(command))
    if found != "srun" or not held_jobs:
        return found
    words = list(command)
    job = next(
        (
            word.split("=", 1)[1] if "=" in word else (words[i + 1] if i + 1 < len(words) else "")
            for i, word in enumerate(words)
            if word.startswith("--jobid") or word == "-j"
        ),
        "",
    )
    return None if job in held_jobs and "--overlap" in words else found


def exec_refusal(site_title: str, program: str) -> tuple[str, dict[str, str]]:
    """The message and data of a refused scheduler command through ``exec``."""
    message = (
        f"{program} would start a job on {site_title} from the login side, outside relay. "
        f"A job started that way {WHAT_IS_LOST}; relay cannot show, observe or cancel it. "
        f"{PACKAGE_ROUTE}"
    )
    return message, {"program": program, "next_step": "package", "how": PACKAGE_ROUTE}


def run_refusal(site_title: str, executable: str | None) -> tuple[str, dict[str, str]]:
    """The message and data of a refused bare executable through ``run``."""
    message = (
        f"run on {site_title} takes a JARVIS package, not a bare command like "
        f"{executable!r}. A bare job {WHAT_IS_LOST}. {PACKAGE_ROUTE} To look at the site "
        "or prepare something small, exec runs a command on the login side."
    )
    return message, {"next_step": "package", "how": PACKAGE_ROUTE}


def exec_decision(
    site_id: str, site_title: str, command: Sequence[str], held_jobs: Mapping[str, str]
) -> GuardDecision | None:
    """The refusal of ``command`` through ``exec`` when it submits a job; else ``None``."""
    program = submitter(command, held_jobs)
    if program is None:
        return None
    message, data = exec_refusal(site_title, program)
    return GuardDecision(
        allowed=False,
        reason=RefusalReason.POLICY_REFUSED,
        message=message,
        data={"site": site_id, **data},
    )


def run_decision(site_id: str, site_title: str, executable: str | None) -> GuardDecision:
    """The refusal of a bare executable through ``run`` on a site that is not guarded."""
    message, data = run_refusal(site_title, executable)
    return GuardDecision(
        allowed=False,
        reason=RefusalReason.POLICY_REFUSED,
        message=message,
        data={"site": site_id, **data},
    )
