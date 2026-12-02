"""How relay quotes what a site, a scheduler or an app printed: whole.

A refusal, a status message or a fact that quotes another program's output
passes that output on as it was printed. Relay drops only its own document
lines (``{"schema_version":"clio-relay.…"}``), never cuts the text to a length,
and keeps no "last N lines": the cause is often far from the end. Limits that
protect a transport, or a file read the agent asked for in pieces, are the
reader's and say so; they are not here.
"""

from __future__ import annotations

OWN_LINE = '{"schema_version":"clio-relay.'
"""The start of relay's own document lines, the only lines a quote drops."""


def quoted(text: str | bytes | None, fallback: str = "") -> str:
    """``text`` whole, without relay's own document lines; ``fallback`` when nothing is left."""
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    lines = [
        line for line in (text or "").strip().splitlines() if not line.lstrip().startswith(OWN_LINE)
    ]
    return "\n".join(lines).strip() or fallback
