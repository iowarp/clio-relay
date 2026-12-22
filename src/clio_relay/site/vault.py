"""Site-layer ``vault`` verb over :class:`~clio_relay.site.shell.SiteShell`.

Both the ``ssh`` adapter (:class:`~clio_relay.adapters.ssh.transport.SshTransport`)
and the ``worker`` adapter's site half (:class:`~clio_relay.site.shell.LocalShell`)
call :func:`run_site_vault`. Credential bundles travel only on standard input
(``data=bundle`` after the framed script), never in ``argv`` or environment
variables.
"""

from __future__ import annotations

import json
import re
import shlex
from typing import TYPE_CHECKING, Any, cast

from clio_relay.adapters.base import VaultOp, VaultStoreChoice
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.quoting import quoted

if TYPE_CHECKING:
    # site.shell imports the ssh adapter, which imports this module: a runtime import
    # here fails whenever site.shell is the first of them imported, as on a worker.
    from clio_relay.site.shell import SiteShell

_VALID_OPS: frozenset[str] = frozenset({"where", "receive", "release", "list"})
_VALID_STORES: frozenset[str] = frozenset({"auto", "files", "os"})
_DELEGATION_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")

_STATUS_PREFIX = "@@VAULT_STATUS "
_PYTHON_PREFIX = "@@VAULT_PYTHON "
_DIR_PREFIX = "@@VAULT_DIR "
_JSON_MARKER = "@@VAULT_JSON"


def _path_expr(path: str) -> str:
    """Return a POSIX sh expression expanding a leading ``~/`` to ``$HOME/``."""
    if path == "~":
        return '"$HOME"'
    if path.startswith("~/"):
        return f'"$HOME"/{shlex.quote(path[2:])}'
    return shlex.quote(path)


def vault_script(
    op: VaultOp,
    *,
    delegation_id: str | None = None,
    clio_python: str | None = None,
    vault_dir: str | None = None,
    vault_store: VaultStoreChoice = "auto",
) -> str:
    """Build the POSIX ``sh`` script that discovers ``clio_python`` and invokes
    ``clio_agent.vault``.

    Every probe command redirects ``</dev/null`` so stdin (the JSON bundle for
    ``receive``) passes straight to ``clio_agent.vault receive`` untouched.
    """
    lines: list[str] = [
        "_vault_py_ok() {",
        '  [ -n "$1" ] && [ -x "$1" ] && "$1" -c \'import clio_agent\' </dev/null >/dev/null 2>&1',
        "}",
        "_vault_from_cli() {",
        '  _cli="$1"',
        '  [ -n "$_cli" ] && [ -f "$_cli" ] || return 1',
        '  _dir=$(dirname "$_cli")',
        '  for _cand in "$_dir/python" "$_dir/python3"; do',
        '    if _vault_py_ok "$_cand"; then',
        '      PY="$_cand"',
        "      return 0",
        "    fi",
        "  done",
        "  _shebang=$(sed -n '1s/^#![[:space:]]*//p' \"$_cli\" </dev/null 2>/dev/null)",
        '  if [ -n "$_shebang" ]; then',
        "    set -- $_shebang",
        '    _interp="$1"',
        '    if [ "$(basename "$_interp")" = "env" ] && [ -n "${2:-}" ]; then',
        '      _interp=$(command -v "$2" </dev/null 2>/dev/null || true)',
        "    fi",
        '    if _vault_py_ok "$_interp"; then',
        '      PY="$_interp"',
        "      return 0",
        "    fi",
        "  fi",
        "  return 1",
        "}",
        'PY=""',
    ]
    if clio_python:
        explicit = _path_expr(clio_python)
        lines.append(f"if _vault_py_ok {explicit}; then PY={explicit}; fi")
    lines += [
        'if [ -z "$PY" ] && _vault_py_ok "$HOME/clio-agent/.venv/bin/python"; then '
        'PY="$HOME/clio-agent/.venv/bin/python"; fi',
        'if [ -z "$PY" ] && _vault_py_ok "$HOME/.local/share/clio/venv/bin/python"; then '
        'PY="$HOME/.local/share/clio/venv/bin/python"; fi',
        'if [ -z "$PY" ] && [ -f "$HOME/.local/bin/clio-agent" ]; then '
        '_vault_from_cli "$HOME/.local/bin/clio-agent" || true; fi',
        'if [ -z "$PY" ]; then '
        "_found=$(command -v clio-agent </dev/null 2>/dev/null || true); "
        '[ -n "$_found" ] && _vault_from_cli "$_found" || true; fi',
        'if [ -z "$PY" ]; then',
        f"  printf '%s\\n' '{_STATUS_PREFIX}clio_not_installed'",
        "  exit 0",
        "fi",
        "if ! \"$PY\" -c 'import clio_agent.vault' </dev/null >/dev/null 2>&1; then",
        f"  printf '%s\\n' '{_STATUS_PREFIX}clio_outdated'",
        f"  printf '{_PYTHON_PREFIX}%s\\n' \"$PY\"",
        "  exit 0",
        "fi",
        f"VDIR={_path_expr(vault_dir) if vault_dir else '"$HOME/.config/clio/vault"'}",
        f"printf '%s\\n' '{_STATUS_PREFIX}ok'",
        f"printf '{_PYTHON_PREFIX}%s\\n' \"$PY\"",
        f"printf '{_DIR_PREFIX}%s\\n' \"$VDIR\"",
        f"printf '%s\\n' '{_JSON_MARKER}'",
    ]
    store_env = f"CLIO_VAULT_STORE={shlex.quote(vault_store)}"
    if op == "where":
        lines.append(
            f'{store_env} "$PY" -m clio_agent.vault --vault-dir "$VDIR" --role site where --json '
            "</dev/null"
        )
    elif op == "receive":
        lines.append(
            f'{store_env} "$PY" -m clio_agent.vault --vault-dir "$VDIR" --role site receive'
        )
    elif op == "release":
        assert delegation_id is not None
        lines.append(
            f'{store_env} "$PY" -m clio_agent.vault --vault-dir "$VDIR" --role site '
            f"release {shlex.quote(delegation_id)} --json </dev/null"
        )
    else:
        lines.append(
            f'{store_env} "$PY" -m clio_agent.vault --vault-dir "$VDIR" --role site list --json '
            "</dev/null"
        )
    return "\n".join(lines) + "\n"


def _split_output(text: str) -> tuple[str | None, str | None, str | None, str]:
    status: str | None = None
    found_python: str | None = None
    found_dir: str | None = None
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.startswith(_STATUS_PREFIX):
            status = line[len(_STATUS_PREFIX) :].strip()
        elif line.startswith(_PYTHON_PREFIX):
            found_python = line[len(_PYTHON_PREFIX) :].strip() or None
        elif line.startswith(_DIR_PREFIX):
            found_dir = line[len(_DIR_PREFIX) :].strip() or None
        elif line == _JSON_MARKER:
            return status, found_python, found_dir, "\n".join(lines[index + 1 :]).strip()
    return status, found_python, found_dir, ""


def _validate_args(
    op: VaultOp,
    *,
    bundle: bytes | None,
    delegation_id: str | None,
    vault_store: VaultStoreChoice,
) -> None:
    if op not in _VALID_OPS:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"unknown vault op: {op!r}")
    if vault_store not in _VALID_STORES:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, f"unknown vault_store: {vault_store!r}")
    if op == "receive" and not bundle:
        raise Refusal(RefusalReason.INVALID_ARGUMENTS, "vault receive requires a non-empty bundle")
    if op == "release" and (not delegation_id or not _DELEGATION_ID_RE.fullmatch(delegation_id)):
        raise Refusal(
            RefusalReason.INVALID_ARGUMENTS,
            "vault release requires a valid delegation_id",
        )


async def run_site_vault(
    shell: SiteShell,
    op: VaultOp,
    *,
    site_id: str,
    title: str,
    timeout_s: float = 60.0,
    bundle: bytes | None = None,
    delegation_id: str | None = None,
    clio_python: str | None = None,
    vault_dir: str | None = None,
    vault_store: VaultStoreChoice = "auto",
) -> dict[str, Any]:
    """Run one ``vault`` operation against a site via ``shell``."""
    _validate_args(op, bundle=bundle, delegation_id=delegation_id, vault_store=vault_store)
    script = vault_script(
        op,
        delegation_id=delegation_id,
        clio_python=clio_python,
        vault_dir=vault_dir,
        vault_store=vault_store,
    )
    result = await shell.ssh(
        script,
        data=bundle if op == "receive" else None,
        timeout_s=timeout_s,
        retry=op in ("where", "list"),
        what=f"running vault {op}",
    )
    stdout_text = result.text()
    status, found_python, found_dir, payload_text = _split_output(stdout_text)

    if status == "clio_not_installed":
        if op == "where":
            return {
                "site_id": site_id,
                "site_label": title,
                "supported": False,
                "vault_dir": "",
                "store_kind": "owner_file",
                "problem_code": "clio_not_installed",
                "problem": f"CLIO is not installed on {title}.",
                "clio_python": None,
            }
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"CLIO is not installed on {title}.",
            site=site_id,
            problem_code="clio_not_installed",
        )

    if status == "clio_outdated":
        if op == "where":
            return {
                "site_id": site_id,
                "site_label": title,
                "supported": False,
                "vault_dir": "",
                "store_kind": "owner_file",
                "problem_code": "clio_outdated",
                "problem": f"CLIO on {title} needs updating.",
                "clio_python": found_python,
            }
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"CLIO on {title} needs updating.",
            site=site_id,
            problem_code="clio_outdated",
            clio_python=found_python,
        )

    if result.exit_code != 0:
        err_text = result.stderr.decode("utf-8", "replace")
        if op == "receive" and (
            "Unsupported vault bundle entry_schema" in err_text
            or "Unsupported vault bundle entry_schema" in stdout_text
        ):
            raise Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                f"CLIO on {title} needs updating.",
                site=site_id,
                problem_code="clio_outdated",
            )
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"vault {op} on {title} failed (exit {result.exit_code}): "
            f"{quoted(result.error_text(), 'no output')}",
            site=site_id,
            exit_code=result.exit_code,
        )

    try:
        parsed: object = json.loads(payload_text)
    except json.JSONDecodeError as exc:
        raise Refusal(
            RefusalReason.ADAPTER_UNAVAILABLE,
            f"vault {op} on {title} returned invalid JSON",
            site=site_id,
        ) from exc

    if op == "where":
        if not isinstance(parsed, dict):
            raise Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                f"vault where on {title} returned an unexpected payload",
                site=site_id,
            )
        report: dict[str, Any] = dict(cast(dict[str, Any], parsed))
        report["site_id"] = site_id
        report["site_label"] = title
        report.setdefault("supported", True)
        if found_python:
            report["clio_python"] = found_python
        if not report.get("vault_dir") and found_dir:
            report["vault_dir"] = found_dir
        return report

    if op == "receive":
        if not isinstance(parsed, dict):
            raise Refusal(
                RefusalReason.ADAPTER_UNAVAILABLE,
                f"vault receive on {title} returned an unexpected payload",
                site=site_id,
            )
        return dict(cast(dict[str, Any], parsed))

    if op == "release":
        assert delegation_id is not None
        entries_released = 0
        if isinstance(parsed, dict):
            raw_count = cast(dict[str, Any], parsed).get("entries_released", 0)
            if isinstance(raw_count, int):
                entries_released = raw_count
        elif isinstance(parsed, int):
            entries_released = parsed
        return {"delegation_id": delegation_id, "entries_released": entries_released}

    if isinstance(parsed, list):
        entries = [
            dict(cast(dict[str, Any], item))
            for item in cast(list[object], parsed)
            if isinstance(item, dict)
        ]
        return {"entries": entries}
    if isinstance(parsed, dict):
        raw_entries = cast(dict[str, Any], parsed).get("entries")
        if isinstance(raw_entries, list):
            entries = [
                dict(cast(dict[str, Any], item))
                for item in cast(list[object], raw_entries)
                if isinstance(item, dict)
            ]
            return {"entries": entries}
    raise Refusal(
        RefusalReason.ADAPTER_UNAVAILABLE,
        f"vault list on {title} returned an unexpected payload",
        site=site_id,
    )
