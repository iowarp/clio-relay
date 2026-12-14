# pyright: basic
# JARVIS loads this file and its Application base is untyped, so strict checking stops here.
"""fx_marker: install the clio-fx-marker wheel shipped beside this file, then run it.

The package declares two ways to install its software (``install_methods``):
pip, from the wheel in ``wheels/`` with no index, and conda. Where both fit,
JARVIS asks the person which to use (its ``install_method`` question). Nothing
is compiled or downloaded: pip makes a venv and installs the local wheel, and
JARVIS writes its install marker there.

The run finds ``clio-fx-marker`` on the PATH JARVIS set for the pipeline (the
venv's bin) and has it write ``output``, then adds the ``grids`` list and the
``decomposition`` map it was given, as a real app's per-rank layout would be.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import Any

from jarvis_cd.core.pkg import Application

COMMAND = "clio-fx-marker"
DISTRIBUTION = "clio-fx-marker"
ENV = "clio_fx"
WHEELS = Path(__file__).resolve().parent / "wheels"


def install_methods() -> list[dict[str, Any]]:
    """pip from the local wheels (requirement first: JARVIS reads the token after
    ``--no-index`` as its value), or conda."""
    find_links = shlex.quote(f"--find-links={WHEELS}")
    return [
        {"method": "pip", "query": f"{DISTRIBUTION} {find_links} --no-index", "env": ENV},
        {"method": "conda", "query": DISTRIBUTION, "env": ENV},
    ]


class FxMarker(Application):
    """Write one JSON file from the software JARVIS installed."""

    def _init(self) -> None:
        pass

    def _configure_menu(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "output",
                "msg": "Absolute path on the site of the JSON file the run writes",
                "type": str,
                "default": "",
            },
            {
                "name": "grids",
                "msg": "The grid each rank gets, as a list of [nx, ny]",
                "type": list,
                "default": [],
            },
            {
                "name": "decomposition",
                "msg": "How the domain is split, as a map of axis to rank count",
                "type": dict,
                "default": {},
            },
            {
                "name": "install_methods",
                "msg": "pip from the wheels beside pkg.py, or conda",
                "type": list,
                "default": install_methods(),
            },
        ]

    def _configure(self, **kwargs: Any) -> None:
        self.update_config(kwargs, rebuild=False)

    def start(self) -> None:
        output = str(self.config.get("output") or "")
        if not os.path.isabs(output):
            raise ValueError(f"fx_marker needs an absolute output path, not {output!r}")
        env = {**os.environ, **self.mod_env}
        subprocess.run([self._command(env), output], env=env, check=True)
        record = json.loads(Path(output).read_text(encoding="utf-8"))
        record["grids"] = self.config.get("grids")
        record["decomposition"] = self.config.get("decomposition")
        Path(output).write_text(json.dumps(record) + "\n", encoding="utf-8")

    def stop(self) -> None:
        pass

    def clean(self) -> None:
        pass

    def _command(self, env: dict[str, str]) -> str:
        found = shutil.which(COMMAND, path=env.get("PATH"))
        if found is None:
            raise RuntimeError(
                f"{COMMAND} is not on the pipeline's PATH ({env.get('PATH')}): "
                "JARVIS has not installed it"
            )
        return found
