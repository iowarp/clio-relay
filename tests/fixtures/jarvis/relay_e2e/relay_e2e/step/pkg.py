# pyright: basic
# JARVIS loads this file and its Application base is untyped, so strict checking stops here.
"""step: the work an e2e journey runs on a fixture site, as a JARVIS package.

It has nothing to install, so a run needs no build on any site. Each parameter
says what one run does: ``source`` and ``target`` copy a file in upper case and
print how many bytes were written, ``marker`` leaves the run's process id in a
file, ``say`` prints a line and ``sleep_s`` waits. ``none`` and 0 leave a part out.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from jarvis_cd.core.pkg import Application

UNSET = "none"


class Step(Application):
    """Copy a file, leave a process id, print a line, or wait."""

    def _init(self) -> None:
        pass

    def _configure_menu(self) -> list[dict[str, Any]]:
        texts = {
            "say": "A line to print",
            "source": "A file to copy in upper case",
            "target": "Where the copy goes",
            "marker": "A file to write the process id to",
        }
        menu: list[dict[str, Any]] = [
            {"name": name, "msg": msg, "type": str, "default": UNSET} for name, msg in texts.items()
        ]
        menu.append(
            {"name": "sleep_s", "msg": "Seconds to wait at the end", "type": int, "default": 0}
        )
        return menu

    def _configure(self, **kwargs: Any) -> None:
        self.update_config(kwargs, rebuild=False)

    def start(self) -> None:
        config = self.config
        source, target = str(config.get("source") or UNSET), str(config.get("target") or UNSET)
        if source != UNSET:
            text = Path(source).read_text(encoding="utf-8").upper()
            Path(target).write_text(text, encoding="utf-8")
            print(f"wrote {len(text.encode())} bytes", flush=True)
        marker = str(config.get("marker") or UNSET)
        if marker != UNSET:
            Path(marker).write_text(str(os.getpid()), encoding="utf-8")
            print("started", flush=True)
        say = str(config.get("say") or UNSET)
        if say != UNSET:
            print(say, flush=True)
        time.sleep(int(str(config.get("sleep_s") or 0)))

    def stop(self) -> None:
        pass

    def clean(self) -> None:
        pass
