# pyright: basic
# JARVIS loads this file and its Service base is untyped, so strict checking stops here.
"""web: the service an e2e journey serves on a fixture site, as a JARVIS package.

It has nothing to install. ``start`` runs a small page with the site's ``python3``
that answers ``token``; the token in the page's command line lets a journey find
it. The page binds ``port`` on every address (0: a port the system picks) and
prints the port it bound, which ``progress.py`` reports to JARVIS as the ready
endpoint ``web``: the port relay forwards. When the page dies, ``start`` runs it
again on the same port, in the same job, until ``stop``.
"""

from __future__ import annotations

import contextlib
import os
import re
import shlex
import signal
import tempfile
import time
from pathlib import Path
from typing import Any

from jarvis_cd.core.pkg import Service
from jarvis_cd.shell import Exec, LocalExecInfo

UNSET = "none"
SERVING = re.compile(r"relay_e2e\.web serving on port (\d+)")

PAGE = """
import http.server, sys
token = sys.argv[1].encode()
class Page(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(token)))
        self.end_headers()
        self.wfile.write(token)
    def log_message(self, *args):
        pass
server = http.server.ThreadingHTTPServer(("0.0.0.0", int(sys.argv[2])), Page)
print(f"relay_e2e.web serving on port {server.server_address[1]}", flush=True)
server.serve_forever()
"""


def _text(output: Any) -> str:
    if isinstance(output, dict):
        return "\n".join(str(value) for value in output.values())
    return str(output or "")


class Web(Service):
    """Serve a page that answers its token, and keep it up until stopped."""

    def _init(self) -> None:
        pass

    def _configure_menu(self) -> list[dict[str, Any]]:
        return [
            {"name": "token", "msg": "What the page answers", "type": str, "default": UNSET},
            {"name": "port", "msg": "The port to bind, 0 for any", "type": int, "default": 0},
        ]

    def _configure(self, **kwargs: Any) -> None:
        self.update_config(kwargs, rebuild=False)

    def _token(self) -> str:
        return str(self.config.get("token") or UNSET)

    def _stopped(self) -> Path:
        """The file ``stop`` leaves so ``start`` does not run the page again."""
        base = self.config_dir or self.shared_dir or tempfile.gettempdir()
        return Path(str(base)) / f"web-{self._token()}.stopped"

    def start(self) -> None:
        token, port = self._token(), int(str(self.config.get("port") or 0))
        stopped = self._stopped()
        stopped.unlink(missing_ok=True)
        callback = self.runtime_line_callback()
        while True:
            command = f"exec python3 -c {shlex.quote(PAGE)} {shlex.quote(token)} {port}"
            info = LocalExecInfo(env=self.mod_env, line_callback=callback)
            result = Exec(command, info).run()
            if stopped.exists():
                return
            found = SERVING.findall(_text(result.stdout))
            if not found:
                raise RuntimeError(f"the page never served: {_text(result.stderr)[-2000:]}")
            port, callback = int(found[-1]), None
            print(f"relay_e2e.web: the page ended; starting it again on port {port}", flush=True)
            time.sleep(1)

    def stop(self) -> None:
        stopped = self._stopped()
        stopped.parent.mkdir(parents=True, exist_ok=True)
        stopped.touch()
        for pid in _pages(self._token()):
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)

    def clean(self) -> None:
        pass


def _pages(token: str) -> list[int]:
    """The pids of the pages that answer ``token`` on this node."""
    found: list[int] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            words = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if words[0].endswith(b"python3") and token.encode() in words:
            found.append(int(entry.name))
    return found
