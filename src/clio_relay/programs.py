"""Find the program relay starts, the way a shell would.

Relay starts its local tools (``ssh``, ``scp``, ``frpc``, ``git``) by argv, with
no shell. On Windows ``CreateProcess`` tries only ``<name>.exe`` for a bare
name, so it skips a ``.cmd`` or ``.bat`` that sits earlier on the PATH, such as
a host's wrapper for the tool, and starts a different program. Relay therefore
looks a bare name up with ``shutil.which`` against the PATH the child gets,
honouring ``PATHEXT``, and starts the path it found. A name with a directory in
it is the person's explicit choice and is used as given.

A ``cmd`` builtin (``echo``, ``dir``) is no program on Windows. When a command
names one and the PATH has no program by that name, :func:`cmd_builtin` gives
the ``cmd`` line that runs it, so a command that runs on POSIX runs there too.
A job's supervisor and ``exec`` both start a command through it.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Mapping, Sequence
from typing import Final

_BUILTIN_NAMES = (
    "assoc break call cd chdir cls color copy date del dir echo endlocal erase exit for ftype"
    " goto if md mkdir mklink move path pause popd prompt pushd rd rem ren rename rmdir set"
    " setlocal shift start time title type ver verify vol"
)
CMD_BUILTINS: Final = frozenset(_BUILTIN_NAMES.split())
"""Commands ``cmd.exe`` runs itself; no program by these names need exist on Windows."""
_CMD_SPECIAL: Final = '^&|<>()%!"'


def explicit(command: str) -> bool:
    """Return whether ``command`` names a path rather than a program to look up."""
    return "/" in command or os.sep in command or bool(os.altsep and os.altsep in command)


def search_path(env: Mapping[str, str] | None = None) -> str | None:
    """Return the PATH a child started with ``env`` sees (relay's own when ``env`` is None)."""
    if env is None:
        return os.environ.get("PATH")
    if os.name == "nt":
        for key, value in env.items():
            if key.upper() == "PATH":
                return value
        return None
    return env.get("PATH")


def find(command: str, env: Mapping[str, str] | None = None) -> str | None:
    """Return the program to start for ``command``, or ``None`` when the PATH has none."""
    if not command:
        return None
    expanded = os.path.expanduser(command)
    if explicit(expanded):
        return expanded
    path = search_path(env)
    return shutil.which(expanded, path=path if path is not None else os.defpath)


def resolved(argv: Sequence[str], env: Mapping[str, str] | None = None) -> list[str] | None:
    """Return ``argv`` with its program found, or ``None`` when it is not on the PATH."""
    if not argv:
        return None
    program = find(argv[0], env)
    return None if program is None else [program, *argv[1:]]


def _caret(text: str) -> str:
    return "".join(f"^{char}" if char in _CMD_SPECIAL else char for char in text)


def cmd_builtin(argv: Sequence[str], env: Mapping[str, str] | None = None) -> str | None:
    """Return the ``cmd`` line that runs ``argv`` on Windows, or ``None`` to start it as is.

    Only a ``cmd`` builtin that no program on the child's PATH shadows gets a
    line; its arguments are escaped so ``cmd`` passes them through as given.
    Elsewhere, and for any other command, this is ``None``.
    """
    if os.name == "posix" or not argv:
        return None
    executable, arguments = argv[0], list(argv[1:])
    name = executable.lower()
    if name not in CMD_BUILTINS or any(char in executable for char in "\\/:"):
        return None
    if shutil.which(executable, path=search_path(env)):
        return None
    if name == "echo":
        # ``echo(`` prints its text as is, even none, "off" or "/?".
        return "echo(" + " ".join(_caret(argument) for argument in arguments)
    words = [
        f'"{argument}"'
        if (not argument or any(char.isspace() for char in argument)) and '"' not in argument
        else _caret(argument)
        for argument in arguments
    ]
    return " ".join([executable, *words])


def cmd_command(line: str) -> str:
    """Return the Windows command line that runs ``line`` (from :func:`cmd_builtin`) in ``cmd``.

    It is a string because ``subprocess`` would quote a list for C programs, not
    for ``cmd``.
    """
    shell = os.environ.get("COMSPEC") or "cmd.exe"
    return f'"{shell}" /d /s /c "{line}"'


def missing(command: str) -> str:
    """Say that ``command`` could not be found, for a refusal or an error."""
    return f"Cannot find {command} on this computer's PATH; install it or configure its full path"


# Windows refuses to start, or deletes, a file its antivirus flags.
ANTIVIRUS_ERRORS = frozenset({225, 226})


def blocked(exc: OSError) -> bool:
    """Return whether starting a program failed because the host's antivirus blocked it."""
    return getattr(exc, "winerror", None) in ANTIVIRUS_ERRORS


def start_failed(command: str, exc: OSError) -> str:
    """Say why ``command`` would not start, naming an antivirus block plainly."""
    if blocked(exc):
        return (
            f"this machine's antivirus blocked {command} as unwanted software; allow that "
            "program in the antivirus settings, or configure the full path of a copy it permits"
        )
    return f"cannot start {command}: {exc.strerror or exc}"
