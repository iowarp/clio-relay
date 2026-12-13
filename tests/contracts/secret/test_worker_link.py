"""The worker's link checks, without a site: identity, site API and refusals.

The live conformance module covers the same paths against a placed worker.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from clio_relay.adapters.worker.site_app import SiteSettings, site_app
from clio_relay.jobs.refusals import RefusalReason
from clio_relay.session_api import (
    OWNER_SESSION_ID_HEADER,
    SESSION_GENERATION_ID_HEADER,
    SESSION_IDENTITY_SCHEMA,
    session_identity_document,
)

NONCE = "ab" * 32


def _settings(tmp_path: Path) -> SiteSettings:
    return SiteSettings(
        cluster="worker-site",
        session_id="session_1",
        generation_id="generation_1",
        api_token="api-token",
        session_owner_token="owner-token",
        state_dir=tmp_path,
        port=8765,
    )


def _headers(**overrides: str) -> dict[str, str]:
    headers = {
        "Authorization": "Bearer api-token",
        OWNER_SESSION_ID_HEADER: "session_1",
        SESSION_GENERATION_ID_HEADER: "generation_1",
    }
    headers.update(overrides)
    return headers


def test_identity_document_is_an_hmac_over_the_domain_separated_fields() -> None:
    document = session_identity_document(
        owner_token="owner-token",
        cluster="c",
        session_id="s",
        generation_id="g",
        nonce=NONCE,
    )

    message = "\n".join((SESSION_IDENTITY_SCHEMA, "c", "s", "g", NONCE)).encode()
    assert document["hmac_sha256"] == hmac.new(b"owner-token", message, hashlib.sha256).hexdigest()
    assert document["schema_version"] == SESSION_IDENTITY_SCHEMA
    assert document["nonce"] == NONCE


def test_site_status_needs_the_bearer_token(tmp_path: Path) -> None:
    client = TestClient(site_app(_settings(tmp_path)))

    assert client.get("/session-status").status_code == 401
    wrong = _headers(Authorization="Bearer not-the-token")
    assert client.get("/session-status", headers=wrong).status_code == 401


def test_site_status_refuses_another_sessions_headers(tmp_path: Path) -> None:
    client = TestClient(site_app(_settings(tmp_path)))

    other_session = _headers(**{OWNER_SESSION_ID_HEADER: "session_2"})
    other_generation = _headers(**{SESSION_GENERATION_ID_HEADER: "generation_2"})
    assert client.get("/session-status", headers=other_session).status_code == 409
    assert client.get("/session-status", headers=other_generation).status_code == 409


def _files(client: TestClient, op: str, **body: object) -> dict[str, Any]:
    response = client.post(f"/adapter/files/{op}", headers=_headers(), json=body)
    assert response.status_code == 200
    return response.json()


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def test_site_writes_a_file_in_chunks_and_refuses_a_chunk_out_of_place(tmp_path: Path) -> None:
    client = TestClient(site_app(_settings(tmp_path)))

    first = _files(client, "write-chunk", path="d/f.bin", data=_b64(b"abc"), offset=0, final=False)
    assert "ok" in first
    gap = _files(client, "write-chunk", path="d/f.bin", data=_b64(b"x"), offset=5, final=False)
    assert gap["refusal"]["reason"] == RefusalReason.INVALID_ARGUMENTS.value
    last = _files(client, "write-chunk", path="d/f.bin", data=_b64(b"def"), offset=3, final=True)
    assert last["ok"]["size"] == 6
    read = _files(client, "read", path="d/f.bin")
    assert base64.b64decode(read["ok"]) == b"abcdef"


@pytest.mark.parametrize("offset", [True, "3", 1.5])
def test_site_refuses_a_chunk_offset_that_is_not_an_integer(tmp_path: Path, offset: object) -> None:
    client = TestClient(site_app(_settings(tmp_path)))

    answer = _files(client, "write-chunk", path="f", data=_b64(b"x"), offset=offset, final=True)

    assert answer["refusal"]["reason"] == RefusalReason.INVALID_ARGUMENTS.value
    assert not (tmp_path / "f").exists()
