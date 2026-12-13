"""Relay's tests use the same jarvis-cd commit that relay installs on a site."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any, cast

from clio_relay.jarvis_site import JARVIS_PIN

PYPROJECT = Path(__file__).resolve().parents[3] / "pyproject.toml"
_PINNED = re.compile(r"^jarvis-cd\s*@\s*git\+https://github\.com/grc-iit/jarvis-cd@([0-9a-f]{40})$")


def test_dev_jarvis_cd_is_the_site_pin() -> None:
    document = cast(dict[str, Any], tomllib.loads(PYPROJECT.read_text(encoding="utf-8")))
    dev = cast(list[object], document["dependency-groups"]["dev"])
    named = [item for item in dev if isinstance(item, str) and item.startswith("jarvis-cd")]
    assert len(named) == 1, named
    found = _PINNED.match(named[0])
    assert found is not None, f"the dev group must pin jarvis-cd to a git commit: {named[0]}"
    assert found.group(1) == JARVIS_PIN
