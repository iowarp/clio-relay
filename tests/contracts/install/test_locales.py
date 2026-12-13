"""Every language the Compute page ships has every string and its placeholders."""

from __future__ import annotations

import json
import re
from importlib.resources import files

import pytest

from clio_relay.surface.a2ui import i18n


def _locale(lang: str) -> dict[str, str]:
    text = files("clio_relay.surface.a2ui").joinpath("locales", f"{lang}.json").read_text("utf-8")
    return json.loads(text)


@pytest.mark.parametrize("lang", [lang for lang in i18n.LANGUAGES if lang != "en"])
def test_every_language_has_every_string_and_its_placeholders(lang: str) -> None:
    english = list(_locale("es"))
    found = _locale(lang)
    assert list(found) == english, "every language has the same strings, in order"
    named = re.compile(r"\{[a-z_]+\}")
    for text, shown in found.items():
        assert sorted(named.findall(shown)) == sorted(named.findall(text)), text
        assert shown.strip(), text
        assert "\u00b7" not in shown and "\u0387" not in shown, text
