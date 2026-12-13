"""The Compute page's Add site dialog, for a client that renders relay's catalog.

The dialog has three tabs: Catalog (one row per site, with its protocols),
Saved (computers the person can already reach) and Your own. Each goes
site, then protocol, then Test, then Save, and Save gives a toast with Undo.
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
from importlib.resources import files
from pathlib import Path
from typing import Any

import pytest

from clio_relay import catalog
from clio_relay.adapters.base import SiteInfo
from clio_relay.adapters.ssh import hosts as ssh_hosts
from clio_relay.adapters.ssh.config import SshConfig
from clio_relay.adapters.worker.config import WorkerConfig
from clio_relay.sites.models import SiteEntry
from clio_relay.sites.store import SiteStore
from clio_relay.surface.a2ui import dialog_actions, i18n, saved, surfaces
from clio_relay.surface.a2ui.forms import form
from clio_relay.surface.a2ui.newsite import (
    build,
    own_alias,
    removed_record,
    saved_items,
    shown_fields,
)
from clio_relay.surface.a2ui.surfaces import ADD_TABS
from clio_relay.surface.settings import RelayPaths

from .a2ui_host import AD, Host, a2ui_client, said, toast

CATALOG_TAB, SAVED_TAB, OWN_TAB = ADD_TABS


def _locale(lang: str) -> dict[str, str]:
    text = files("clio_relay.surface.a2ui").joinpath("locales", f"{lang}.json").read_text("utf-8")
    return json.loads(text)


def _ssh_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Give the Saved tab a ~/.ssh/config with one host and CLIO a file with another."""
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host lab\n  HostName lab.example.org\n  User me\n"
        "Host *\n  User nobody\n"
        "Host mine\n  HostName elsewhere.example.org\n",
        encoding="utf-8",
    )
    kept = tmp_path / "clio-hosts"
    kept.write_text("Host mine\n  HostName mine.example.org\n", encoding="utf-8")
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    monkeypatch.setenv(saved.SAVED_ENV, str(kept))
    return kept


def test_the_add_dialog_opens_on_the_catalog_with_each_site_once(
    relay_paths: RelayPaths,
) -> None:
    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            assert not host.is_open("add-dialog")
            await host.add()
            assert host.is_open("add-dialog"), "Add site opens a dialog, not the page"
            dialog = host.component("add-dialog")
            assert [tab["title"] for tab in dialog["tabs"]] == ["Catalog", "Saved", "Your own"]
            assert [tab["icon"] for tab in dialog["tabs"]] == ["book", "bookmark", "link"]
            assert host.get("relay-sites", "/add/tab") == CATALOG_TAB
            assert dialog["confirm"]["enabled"] is False
            assert dialog["rail"]["steps"] == ["Site", "Protocol", "Test", "Save"]

            sites = host.items("add-site")
            values = [item["value"] for item in sites]
            assert values == [site.id for site in catalog.grouped()], "every site is drawn"
            assert values[0] == "ares" and values[-1] == "local"
            assert len(values) == len(set(values)), "a site is listed once"
            assert "ares-tapis" not in values, "Ares through Tapis is a protocol of Ares"
            assert sites[0]["chips"] == ["SSH", "Tapis", "Worker"]
            assert sites[-1]["title"] == "This computer"

            # A site with several protocols offers them, the first one picked.
            result = await host.pick("add-site", "ares")
            assert result.structured_content["ok"] is True, said(result)
            assert host.get("relay-sites", "/add/protocol") == "ssh"
            ways = host.items("add-protocol")
            assert [item["value"] for item in ways] == ["ssh", "tapis", "worker"]
            assert host.component("add-dialog")["rail"]["step"] == 1

            # Closing the dialog forgets the draft.
            await host.dialog("add-dialog", "cancel")
            assert not host.is_open("add-dialog")
            await host.add()
            assert host.get("relay-sites", "/add/site") == ""

    asyncio.run(scenario())


def test_a_catalog_site_is_tested_then_saved_and_undo_removes_it(
    relay_paths: RelayPaths,
) -> None:
    store = SiteStore(relay_paths.sites_file)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            await host.pick("add-site", "local")
            assert "add-protocol" not in host.visible("relay-sites"), "one protocol, no picker"

            # Save stays refused until a test passes on this draft.
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is False
            status = host.component("add-dialog")["status"]
            assert status == {"tone": "negative", "text": "Test it again before you save it"}
            assert store.list() == []

            result = await host.dialog("add-dialog", "test")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            dialog = host.component("add-dialog")
            assert dialog["status"]["tone"] == "positive"
            assert dialog["confirm"]["enabled"] is True
            assert dialog["cancel"]["label"] == "Back"
            assert "tabs" not in dialog and "add-test" in host.visible("relay-sites")
            assert host.get("relay-sites", "/add/save/name") == "This computer"

            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            shown = toast(result)
            assert shown is not None
            assert str(shown["message"]).startswith("Added This computer")
            assert shown["undo"]["label"] == "Undo"
            assert not host.is_open("add-dialog")
            site = store.get("local")
            assert (site.adapter, site.name) == ("local", "This computer")
            assert host.row("local")["title"] == "This computer"

            result = await host.undo(result)
            assert result.structured_content["ok"] is True, said(result)
            assert store.list() == []
            assert toast(result) == {"message": "Removed This computer", "tone": "positive"}

    asyncio.run(scenario())


def test_an_endpoint_that_needs_a_sign_in_is_saved_before_it(
    relay_paths: RelayPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SiteStore(relay_paths.sites_file)

    async def signed_out(
        _entry: SiteEntry, _paths: RelayPaths, *, once: bool = False
    ) -> tuple[str, str, None]:
        assert once, "a Test tries the connection once"
        return "needs_sign_in", "Sign in so relay can place its worker there", None

    monkeypatch.setattr(dialog_actions, "try_site", signed_out)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            await host.pick("add-site", "local")
            await host.dialog("add-dialog", "test")
            dialog = host.component("add-dialog")
            assert dialog["status"]["tone"] == "warning"
            assert dialog["confirm"]["enabled"] is True, "its row starts the sign-in once saved"
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            assert store.get("local").name == "This computer"

    asyncio.run(scenario())


def test_saving_an_endpoint_that_reaches_a_saved_one_offers_to_update_it(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ssh_files(tmp_path, monkeypatch)
    store = SiteStore(relay_paths.sites_file)
    # Saved earlier by hand: the same host and user the "lab" alias reaches.
    store.add(
        SiteEntry(
            id="old", name="Lab", adapter="ssh", config={"ssh_profile": "me@LAB.example.org."}
        )
    )

    async def reached(
        entry: SiteEntry, _paths: RelayPaths, *, once: bool = False
    ) -> tuple[str, None, SiteInfo]:
        return "ready", None, SiteInfo(adapter=entry.adapter, scheduler="slurm")

    monkeypatch.setattr(dialog_actions, "try_site", reached)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            await host.pick("add-saved-list", "host:lab")
            result = await host.dialog("add-dialog", "test")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is False, "a repeat is not added"
            dialog = host.component("add-dialog")
            assert dialog["status"] == {
                "tone": "warning",
                "text": "Lab already reaches the same computer the same way. "
                "Update it instead of adding a copy?",
            }
            assert dialog["confirm"]["label"] == "Update Lab"
            assert dialog["confirm"]["enabled"] is True
            assert [site.id for site in store.list()] == ["old"]

            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            shown = toast(result)
            assert shown is not None and shown["message"] == "Updated Lab"
            assert "undo" not in shown
            assert not host.is_open("add-dialog")
            assert [(site.id, site.config) for site in store.list()] == [
                ("old", {"ssh_profile": "lab"})
            ]

    asyncio.run(scenario())


def test_a_change_after_the_test_asks_for_a_new_one(relay_paths: RelayPaths) -> None:
    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            await host.pick("add-site", "local")
            await host.dialog("add-dialog", "test")
            assert host.component("add-dialog")["confirm"]["enabled"] is True

            # Back returns to the tabs with the draft kept; a new pick forgets the test.
            await host.dialog("add-dialog", "cancel")
            assert host.get("relay-sites", "/add/site") == "local"
            assert "tabs" in host.component("add-dialog")
            await host.pick("add-site", "ares")
            assert host.component("add-dialog")["confirm"]["enabled"] is False
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is False

    asyncio.run(scenario())


def test_your_own_takes_a_name_and_a_protocol(relay_paths: RelayPaths) -> None:
    store = SiteStore(relay_paths.sites_file)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            host.set("relay-sites", "/add/tab", OWN_TAB)
            result = await host.dialog("add-dialog", "test")
            assert result.structured_content["ok"] is False
            assert host.get("relay-sites", "/add/valid/own.name") is False
            assert "Enter a name" in host.failing("relay-sites").values()

            host.set("relay-sites", "/add/own/name", "Lab box")
            await host.pick("add-own-protocol", "local")
            assert host.get("relay-sites", "/add/tab") == OWN_TAB
            result = await host.dialog("add-dialog", "test")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            site = store.get("lab-box")
            assert (site.name, site.adapter) == ("Lab box", "local")

    asyncio.run(scenario())


def test_the_saved_tab_lists_known_hosts_and_removed_endpoints(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ssh_files(tmp_path, monkeypatch)
    store = SiteStore(relay_paths.sites_file)

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            items = host.items("add-saved-list")
            assert [item["value"] for item in items] == ["clio:mine", "host:lab"]
            assert [item["group"] for item in items] == ["Saved here", "From ~/.ssh/config"]
            assert items[0]["subtitle"] == "mine.example.org"
            assert items[1]["subtitle"] == "me@lab.example.org"
            assert all(item["chips"] == ["SSH"] for item in items)

            result = await host.pick("add-saved-list", "host:lab")
            assert result.structured_content["ok"] is True, said(result)
            assert host.get("relay-sites", "/add/tab") == SAVED_TAB
            await host.dialog("add-dialog", "cancel")

            # A removed endpoint comes back under its own group, and saving it again
            # takes it off the list.
            await host.add()
            await host.pick("add-site", "local")
            await host.dialog("add-dialog", "test")
            await host.dialog("add-dialog", "confirm")
            await host.menu("local", "remove")
            assert store.list() == []
            await host.add()
            items = host.items("add-saved-list")
            assert items[-1]["value"] == "removed:0"
            assert items[-1]["group"] == "Removed sites"
            assert items[-1]["subtitle"] == "Local, removed today"
            await host.pick("add-saved-list", "removed:0")
            result = await host.dialog("add-dialog", "test")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            assert store.get("local").adapter == "local"
            await host.add()
            assert [item["value"] for item in host.items("add-saved-list")] == [
                "clio:mine",
                "host:lab",
            ]

    asyncio.run(scenario())


def test_a_reader_on_schemas_0_9_1_gets_the_saved_table_and_a_shaded_limit(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host lab\n  HostName lab.example.org\n  User me\n  Port 2222\n"
        "  IdentityFile C:\\Users\\me\\.ssh\\id_lab\n  ProxyJump gate\n",
        encoding="utf-8",
    )
    kept = tmp_path / "clio-hosts"
    kept.write_text("Host mine\n  HostName mine.example.org\n", encoding="utf-8")
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    monkeypatch.setenv(saved.SAVED_ENV, str(kept))
    ad = {**AD, "clioSchemas": "0.9.1"}

    async def scenario() -> None:
        async with a2ui_client(relay_paths, ad) as client:
            host = Host(client)
            await host.open()
            await host.add()
            picker = host.component("add-saved-list")
            assert picker["variant"] == "table"
            assert [column["id"] for column in picker["columns"]] == [
                "user",
                "address",
                "protocol",
                "key",
            ]
            assert picker["groups"] == [
                {"title": "Saved here", "note": "Change these in the saved hosts list"},
                {
                    "title": "From ~/.ssh/config",
                    "note": "Change these in ~/.ssh/config",
                    "collapsed": True,
                },
            ]
            lab = next(item for item in picker["items"] if item["value"] == "host:lab")
            assert lab["cells"] == {
                "protocol": "SSH",
                "address": "lab.example.org:2222 via gate",
                "user": "me",
                "key": "id_lab",
            }, "the key is its file name only, from a Windows path too"

            await host.pick("add-site", "local")
            await host.dialog("add-dialog", "test")
            limit = host.component("add-s-f-spend_limit")
            assert limit["enabled"]["call"] == "includes"
            assert limit["enabled"]["args"] == {
                "value": {"path": "/add/save/spend"},
                "item": "above",
            }

    asyncio.run(scenario())

    # Its own relay home: the scenario above leaves this one's dialog on its Test step.
    fresh = RelayPaths(
        config_dir=tmp_path / "older" / "config", state_dir=tmp_path / "older" / "state"
    )

    async def older() -> None:
        async with a2ui_client(fresh) as client:
            host = Host(client)
            await host.open()
            await host.add()
            picker = host.component("add-saved-list")
            assert "variant" not in picker and "cells" not in picker["items"][0]

    asyncio.run(older())


def test_the_add_dialog_asks_how_a_worker_is_reached(relay_paths: RelayPaths) -> None:
    store = SiteStore(relay_paths.sites_file)
    worker = form("worker", WorkerConfig.model_json_schema())
    assert [item.key for item in shown_fields(worker)] == [
        "ssh_profile",
        "link_mode",
        "rendezvous",
    ], "an optional setting marked ASK_WHEN_ADDED is asked when adding"

    draft = {
        "ssh_profile": "lab",
        "link_mode": ["xtcp"],
        "rendezvous": "address: frps.example.org\nport: 443\ntoken_file: ~/frps.token",
    }
    add = {"tab": CATALOG_TAB, "site": "ares", "protocol": "worker", "config": {"worker": draft}}
    built = build(add, store, {"worker": worker}, [])
    assert built.errors == {}
    assert built.entry is not None
    assert built.entry.config["link_mode"] == "xtcp"
    assert built.entry.config["rendezvous"] == {
        "address": "frps.example.org",
        "port": 443,
        "token_file": "~/frps.token",
    }


def test_a_saved_host_builds_an_ssh_endpoint(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    kept = _ssh_files(tmp_path, monkeypatch)
    store = SiteStore(relay_paths.sites_file)
    environ = {saved.SAVED_ENV: str(kept)}

    built = build({"tab": SAVED_TAB, "saved": "host:lab"}, store, {}, [], environ=environ)
    assert built.errors == {}
    assert built.entry is not None
    assert (built.entry.id, built.entry.adapter, built.entry.address) == (
        "lab",
        "ssh",
        "lab.example.org",
    )
    assert built.entry.config == {"ssh_profile": "lab"}

    # A host CLIO saved names CLIO's file, so ssh reads the same entry.
    built = build({"tab": SAVED_TAB, "saved": "clio:mine"}, store, {}, [], environ=environ)
    assert built.entry is not None
    assert built.entry.config == {"ssh_profile": "mine", "ssh_config": str(kept)}

    missing = build({"tab": SAVED_TAB, "saved": "host:gone"}, store, {}, [], environ=environ)
    assert missing.entry is None and missing.errors == {"add.saved": "Choose a computer"}

    entry = SiteEntry(id="old", name="Old one", adapter="local")
    record = removed_record(entry)
    found = saved_items([record], [], environ)
    assert [item.key for item in found] == ["clio:mine", "host:lab", "removed:0"]
    # An endpoint already reached by an alias, or already back, is left out.
    assert [item.key for item in saved_items([record], ["lab", "old"], environ)] == ["clio:mine"]
    built = build({"tab": SAVED_TAB, "saved": "removed:0"}, store, {}, [record], environ=environ)
    assert built.entry is not None and built.entry.id == "old"


def test_a_catalog_site_uses_the_persons_own_alias_for_its_address(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host gnosis\n  HostName ares.cs.iit.edu\n  User me\n", encoding="utf-8"
    )
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    store = SiteStore(relay_paths.sites_file)
    ssh = form("ssh", SshConfig.model_json_schema())

    built = build({"tab": CATALOG_TAB, "site": "ares", "protocol": "ssh"}, store, {"ssh": ssh}, [])
    assert built.errors == {}
    assert built.entry is not None and built.entry.config["ssh_profile"] == "gnosis"
    tapis = build({"tab": CATALOG_TAB, "site": "ares", "protocol": "tapis"}, store, {}, [])
    assert tapis.entry is not None
    assert tapis.entry.alternatives["ssh"]["ssh_profile"] == "gnosis"

    # With no alias for the address, the person names their ssh host.
    (home / "config").write_text("Host other\n  HostName elsewhere.org\n", encoding="utf-8")
    built = build({"tab": CATALOG_TAB, "site": "ares", "protocol": "ssh"}, store, {"ssh": ssh}, [])
    assert built.entry is None and "config.ssh.ssh_profile" in built.errors

    # The alias named for the site wins over a proxied one earlier in the file.
    (home / "config").write_text(
        "Host ares_vpn\n  HostName ares.cs.iit.edu\n  ProxyCommand vpn-proxy.bat %h %p\n"
        "Host ares\n  HostName ares.cs.iit.edu\n",
        encoding="utf-8",
    )
    built = build(
        {"tab": CATALOG_TAB, "site": "ares", "protocol": "ssh"},
        store,
        {"ssh": ssh},
        [],
        environ={},
    )
    assert built.entry is not None and built.entry.config["ssh_profile"] == "ares"


PROXIED = "  HostName lab.example.org\n  ProxyCommand nc %h %p\n"
DIRECT = "  HostName lab.example.org\n"


@pytest.mark.parametrize(
    ("config", "names", "chosen"),
    [
        (f"Host vpn\n{PROXIED}Host plain\n{DIRECT}", (), "plain"),
        (f"Host first\n{DIRECT}Host second\n{DIRECT}", (), "first"),
        (f"Host first\n{PROXIED}Host second\n{PROXIED}", (), "first"),
        (f"Host plain\n{DIRECT}Host Lab-Site\n{PROXIED}", ("lab-site",), "Lab-Site"),
        (f"Host plain\n{DIRECT}Host lab\n{PROXIED}", (), "lab"),
        ("Host other\n  HostName elsewhere.org\n", (), None),
    ],
)
def test_the_own_alias_is_chosen_the_same_way_every_time(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    config: str,
    names: tuple[str, ...],
    chosen: str | None,
) -> None:
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(config, encoding="utf-8")
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    assert own_alias("lab.example.org", {}, names=names) == chosen


def test_a_host_clio_saved_comes_before_the_persons_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(f"Host lab\n{DIRECT}", encoding="utf-8")
    kept = tmp_path / "clio_hosts"
    kept.write_text(f"Host mine\n{PROXIED}", encoding="utf-8")
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    assert own_alias("lab.example.org", {saved.SAVED_ENV: str(kept)}, names=("lab",)) == "mine"


def test_a_proxy_command_in_the_file_marks_the_host_proxied(tmp_path: Path) -> None:
    config = tmp_path / "config"
    config.write_text(
        f"Host vpn\n{PROXIED}Host off\n  ProxyCommand none\nHost plain\n{DIRECT}",
        encoding="utf-8",
    )
    assert [(host.alias, host.proxy) for host in ssh_hosts.hosts(config)] == [
        ("vpn", True),
        ("off", False),
        ("plain", False),
    ]


@pytest.mark.skipif(shutil.which("ssh") is None, reason="reads the config with ssh -G")
def test_a_saved_host_is_where_ssh_connects(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host inner\n  HostName %h.example.org\n  Port 2200\n  ProxyJump gate\nHost *\n  User me\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    store = SiteStore(relay_paths.sites_file)

    built = build({"tab": SAVED_TAB, "saved": "host:inner"}, store, {}, [], environ={})
    assert built.entry is not None
    assert built.entry.address == "inner.example.org", "the token and the defaults are read"
    assert ("Connects to", "me@inner.example.org, port 2200, through gate") in built.facts


@pytest.mark.skipif(shutil.which("ssh") is None, reason="reads the config with ssh -G")
def test_the_saved_rows_show_each_host_as_ssh_connects_to_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wildcard blocks, tokens and ProxyCommand reach the row, as they reach ssh."""
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host node-0?\n  HostName %h.example.org\n  User me\n  IdentityFile ~/.ssh/id_node\n"
        "Host node-01\n  Port 2200\n"
        "Host vpn\n  HostName vpn.example.org\n  ProxyCommand nc %h %p\n"
        "Host plain\n  HostName plain.example.org\n  User me\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    monkeypatch.delenv(saved.SAVED_ENV, raising=False)

    rows = {host.alias: host for host in saved.known_hosts({})[1]}
    node = rows["node-01"]
    assert (node.hostname, node.port, node.user, node.key) == (
        "node-01.example.org",
        2200,
        "me",
        "id_node",
    ), "the wildcard block's HostName, User and key apply, as ssh applies them"
    assert rows["vpn"].proxy and rows["vpn"].jump is None
    assert rows["plain"].key is None, "OpenSSH's default identities are not a chosen key"


@pytest.mark.skipif(shutil.which("ssh") is None, reason="reads the config with ssh -G")
def test_test_and_probe_say_where_they_connect_as_typed_when_pressed(
    relay_paths: RelayPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CLIO asks where a pressed Test or probe connects; a host typed just before counts."""
    home = tmp_path / "ssh"
    home.mkdir()
    (home / "config").write_text(
        "Host inner\n  HostName inner.example.org\n  Port 2200\n  ProxyJump gate\n"
        "Host gate\n  HostName gate.example.org\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(ssh_hosts, "ssh_dir", lambda: home)
    SiteStore(relay_paths.sites_file).add(
        SiteEntry(id="lab", name="Lab", adapter="ssh", config={"ssh_profile": "inner"})
    )
    where = [{"host": "gate.example.org", "port": 22}, {"host": "inner.example.org", "port": 2200}]

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            await host.add()
            host.set("relay-sites", "/add/tab", OWN_TAB)
            host.set("relay-sites", "/add/own/name", "Lab box")
            await host.pick("add-own-protocol", "ssh")
            # Typed after the last render: the button names a tool, not a stale list.
            host.set("relay-sites", "/add/config/ssh/ssh_profile", "inner")
            event = host.component("add-dialog")["test"]["action"]["event"]
            assert event["context"]["reaches"] == surfaces.REACHES
            token = event["context"]["token"]
            values = host.get("relay-sites", "/add")
            found = await client.call_tool(surfaces.REACHES, {"token": token, "values": values})
            assert found.structured_content == {"reaches": where}

            _name, context = host.menu_item("lab", "test")
            assert context["reaches"] == surfaces.REACHES
            asked = {key: value for key, value in context.items() if key != "reaches"}
            found = await client.call_tool(surfaces.REACHES, asked)
            assert found.structured_content == {"reaches": where}

    asyncio.run(scenario())


CATALOG_FILE = (
    Path(__file__).resolve().parents[2]
    / "plugin"
    / "ai.iowarp.clio"
    / "a2ui"
    / "clio-relay-compute"
    / "catalog.json"
)
# ComponentCommon lives in A2UI's common_types, which relay doesn't vendor.
COMMON = {"id", "accessibility", "weight"}


def _declared(catalog: dict[str, Any], schema: dict[str, Any]) -> dict[str, Any]:
    """Return the properties a component schema declares, local refs followed."""
    found: dict[str, Any] = dict(schema.get("properties", {}))
    for part in schema.get("allOf", []):
        ref = part.get("$ref", "")
        if ref.startswith("#/$defs/"):
            found |= _declared(catalog, catalog["$defs"][ref.removeprefix("#/$defs/")])
        elif not ref:
            found |= _declared(catalog, part)
    return found


def test_everything_the_page_draws_fits_the_shipped_catalog(relay_paths: RelayPaths) -> None:
    """CLIO refuses a surface its catalog doesn't allow, so the page must fit it."""
    catalog = json.loads(CATALOG_FILE.read_text("utf-8"))
    SiteStore(relay_paths.sites_file).add(SiteEntry(id="here", name="Here", adapter="local"))
    drawn: list[dict[str, Any]] = []

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            drawn.extend(host.surfaces["relay-sites"]["components"].values())
            await host.add()
            drawn.extend(host.surfaces["relay-sites"]["components"].values())

    asyncio.run(scenario())
    assert any(c["component"] == "clio.dialog.v1" for c in drawn)
    for component in drawn:
        declared = _declared(catalog, catalog["components"][component["component"]])
        extra = set(component) - set(declared) - COMMON
        assert not extra, f"{component['id']} uses {extra}, which the catalog lacks"
        for key, value in component.items():
            allowed = declared.get(key, {}).get("enum")
            if allowed is not None:
                assert value in allowed, f"{component['id']}.{key} is {value!r}, not in {allowed}"


def test_the_page_speaks_the_locale_the_request_names(relay_paths: RelayPaths) -> None:
    es = _locale("es")

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client, locale="es-ES")
            await host.open()
            table = host.table()
            assert table["columns"][0]["title"] == es["Protocol"]
            assert table["empty"] == es["No sites yet"]
            await host.add()
            dialog = host.component("add-dialog")
            assert [tab["title"] for tab in dialog["tabs"]] == [
                es["Catalog"],
                es["Saved"],
                es["Your own"],
            ]
            assert host.items("add-site")[-1]["title"] == es["This computer"]
            await host.pick("add-site", "local")
            await host.dialog("add-dialog", "test")
            result = await host.dialog("add-dialog", "confirm")
            assert result.structured_content["ok"] is True, host.text("relay-sites")
            shown = toast(result)
            assert shown is not None
            assert str(shown["message"]).startswith(es["Added {name}"].split("{")[0])
            assert shown["undo"]["label"] == es["Undo"]

        # Another request without a locale is in English again.
        async with a2ui_client(relay_paths) as client:
            host = Host(client)
            await host.open()
            assert host.table()["columns"][0]["title"] == "Protocol"

    asyncio.run(scenario())


def test_the_table_words_local_and_this_computer_in_the_locale(relay_paths: RelayPaths) -> None:
    el = _locale("el")
    store = SiteStore(relay_paths.sites_file)
    store.add(SiteEntry(id="local", name="This computer", adapter="local"))
    # A local site the person renamed keeps the name they gave it.
    store.add(SiteEntry(id="mine", name="My laptop", adapter="local"))

    async def scenario() -> None:
        async with a2ui_client(relay_paths) as client:
            host = Host(client, locale="el")
            await host.open()
            table = host.table()
            titles = {row["id"]: row["title"] for row in table["rows"]}
            assert titles == {"local": el["This computer"], "mine": "My laptop"}
            labels = {o["value"]: o["label"] for o in table["columns"][0]["options"]}
            assert labels["local"] == el["Local"]

    asyncio.run(scenario())


def test_a_locale_tag_picks_a_language() -> None:
    assert i18n.language("es-ES") == "es"
    assert i18n.language("ja_JP") == "ja"
    assert i18n.language("EL") == "el"
    assert i18n.language("fr-FR") == "en"
    assert i18n.language(None) == "en"
    token = i18n.use("ja")
    try:
        assert i18n._("Protocol") == _locale("ja")["Protocol"]
        assert i18n._("Not a known string") == "Not a known string"
        assert i18n._("Edit {name}", name="lab") == _locale("ja")["Edit {name}"].format(name="lab")
    finally:
        i18n.reset(token)
    assert i18n._("Protocol") == "Protocol"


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


@pytest.mark.parametrize("lang", [lang for lang in i18n.LANGUAGES if lang != "en"])
def test_every_plugin_field_and_catalog_note_is_localized(lang: str) -> None:
    from clio_relay.adapters import registry

    found = _locale(lang)

    def _walk(fields: tuple[Any, ...]) -> None:
        for item in fields:
            assert item.label in found, item.label
            if item.help:
                assert item.help in found, item.help
            for lbl in item.labels:
                assert lbl in found, lbl
            for sub in item.option_subtitles:
                if sub:
                    assert sub in found, sub
            if item.children:
                _walk(item.children)

    for name in registry.names():
        if registry.load(name).listed:
            _walk(form(name, registry.load(name).Config.model_json_schema()).fields)

    for site in catalog.grouped():
        if site.summary:
            assert site.summary in found, site.summary
        for way in site.ways:
            if way.note:
                assert way.note in found, way.note
