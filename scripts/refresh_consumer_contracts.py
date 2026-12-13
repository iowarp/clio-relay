"""Vendor the consumer files relay's wire contract is checked against.

relay's MCP surface, ``sites.yaml`` and job card are read by other repositories.
``tests/contracts/mcp/test_consumers.py`` checks relay against verbatim copies
of the files that read them, kept under ``tests/contracts/consumers/<owner>/<repo>/``
with ``MANIFEST.json`` recording the commit and each file's git blob sha.

    python scripts/refresh_consumer_contracts.py          # fetch and rewrite
    python scripts/refresh_consumer_contracts.py --check  # report drift, write nothing

It needs ``gh`` signed in (or ``GH_TOKEN``). A Python file is stored with a
``.txt`` suffix so the repository's linters and type checker leave it alone;
its bytes are the consumer's, which the manifest's blob sha proves.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

REF = "develop"
ROOT = Path(__file__).resolve().parents[1] / "tests" / "contracts" / "consumers"
MANIFEST = ROOT / "MANIFEST.json"
PY_SUFFIX = ".txt"


@dataclass(frozen=True)
class Consumer:
    """One repository and the paths relay's contract reads from it.

    A path ending in ``/`` takes every file under it.
    """

    repo: str
    paths: tuple[str, ...]


CONSUMERS: tuple[Consumer, ...] = (
    Consumer(
        "iowarp/clio-agent-marketplace",
        (
            "plugins/clio-relay/tools.json",
            "plugins/clio-relay/mcp.json",
        ),
    ),
    Consumer(
        "iowarp/clio-agent",
        (
            "src/clio_agent/gact/routes/compute.py",
            "src/clio_agent/gact/relay_quit.py",
            "src/clio_agent/gact/protocol/constants.py",
            "src/clio_agent/tools/mcp_extension_registry.py",
        ),
    ),
)


def git_blob_sha(data: bytes) -> str:
    """Return git's blob sha1 for ``data``."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def stored_path(repo: str, path: str) -> Path:
    """Return where the vendored copy of ``repo``'s ``path`` lives."""
    name = path + PY_SUFFIX if path.endswith(".py") else path
    return ROOT.joinpath(*repo.split("/"), *name.split("/"))


def _gh(args: list[str]) -> bytes:
    try:
        done = subprocess.run(["gh", *args], capture_output=True, check=False)
    except FileNotFoundError:
        raise SystemExit("gh is not installed; install the GitHub CLI and sign in") from None
    if done.returncode != 0:
        said = done.stderr.decode("utf-8", "replace").strip()
        raise SystemExit(f"gh {' '.join(args)} failed: {said}")
    return done.stdout


def _commit(repo: str) -> str:
    return _gh(["api", f"repos/{repo}/commits/{REF}", "--jq", ".sha"]).decode().strip()


def _tree(repo: str, commit: str) -> dict[str, str]:
    raw = json.loads(_gh(["api", f"repos/{repo}/git/trees/{commit}?recursive=1"]))
    tree = cast(dict[str, Any], raw)
    if tree.get("truncated"):
        raise SystemExit(f"the tree of {repo}@{commit} is truncated")
    entries = cast(list[dict[str, Any]], tree.get("tree") or [])
    return {str(item["path"]): str(item["sha"]) for item in entries if item.get("type") == "blob"}


def _wanted(consumer: Consumer, tree: dict[str, str]) -> dict[str, str]:
    found: dict[str, str] = {}
    for path in consumer.paths:
        if path.endswith("/"):
            under = {name: sha for name, sha in tree.items() if name.startswith(path)}
            if not under:
                raise SystemExit(f"{consumer.repo} has no files under {path}")
            found.update(under)
        elif path in tree:
            found[path] = tree[path]
        else:
            raise SystemExit(f"{consumer.repo} has no {path} on {REF}")
    return dict(sorted(found.items()))


def _fetch(repo: str, path: str, commit: str) -> bytes:
    quoted = urllib.parse.quote(path)
    return _gh(
        [
            "api",
            "-H",
            "Accept: application/vnd.github.raw",
            f"repos/{repo}/contents/{quoted}?ref={commit}",
        ]
    )


def _manifest() -> dict[str, Any]:
    if not MANIFEST.exists():
        return {}
    return cast(dict[str, Any], json.loads(MANIFEST.read_text(encoding="utf-8")))


def check() -> int:
    """Report drift between develop, the manifest and the vendored files."""
    manifest = cast(dict[str, Any], _manifest().get("consumers") or {})
    drift: list[str] = []
    for consumer in CONSUMERS:
        recorded = cast(dict[str, Any], manifest.get(consumer.repo) or {})
        files = cast(dict[str, str], recorded.get("files") or {})
        commit = _commit(consumer.repo)
        wanted = _wanted(consumer, _tree(consumer.repo, commit))
        for path in sorted(set(files) | set(wanted)):
            if path not in wanted:
                drift.append(f"{consumer.repo}: {path} is gone from {REF}")
            elif path not in files:
                drift.append(f"{consumer.repo}: {path} is new on {REF}")
            elif files[path] != wanted[path]:
                drift.append(f"{consumer.repo}: {path} changed on {REF} ({commit[:12]})")
        for path, blob in files.items():
            local = stored_path(consumer.repo, path)
            if not local.exists() or git_blob_sha(local.read_bytes()) != blob:
                drift.append(f"{consumer.repo}: the vendored {path} is not the manifest's blob")
    for line in drift:
        print(line)
    if drift:
        print("run scripts/refresh_consumer_contracts.py and review the contract test")
        return 1
    print(f"the vendored consumer files match {REF}")
    return 0


def refresh() -> int:
    """Fetch every consumer file at develop and rewrite the manifest."""
    consumers: dict[str, Any] = {}
    for consumer in CONSUMERS:
        commit = _commit(consumer.repo)
        wanted = _wanted(consumer, _tree(consumer.repo, commit))
        base = ROOT.joinpath(*consumer.repo.split("/"))
        if base.exists():
            shutil.rmtree(base)
        for path, blob in wanted.items():
            data = _fetch(consumer.repo, path, commit)
            if git_blob_sha(data) != blob:
                raise SystemExit(f"{consumer.repo}: {path} did not arrive as blob {blob}")
            target = stored_path(consumer.repo, path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            print(f"{consumer.repo}@{commit[:12]}: {path}")
        consumers[consumer.repo] = {"commit": commit, "files": wanted}
    document = {"ref": REF, "py_suffix": PY_SUFFIX, "consumers": consumers}
    MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8", newline="\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Vendor the consumer files relay's wire contract is checked against."
    )
    parser.add_argument(
        "--check", action="store_true", help=f"report drift against {REF}; write nothing"
    )
    args = parser.parse_args(argv)
    return check() if args.check else refresh()


if __name__ == "__main__":
    sys.exit(main())
