"""The vendored view descriptor schema and the neutral provenance block (RL43, RL45)."""

from __future__ import annotations

import hashlib

from clio_relay.serve import descriptor


def test_vendored_schema_is_the_published_bytes() -> None:
    data = descriptor.schema_bytes()
    assert hashlib.sha256(data).hexdigest() == descriptor.SOURCE["sha256"]
    assert descriptor.schema()["properties"]["schema"]["const"] == descriptor.SCHEMA_ID
