"""The worker's placement: the bash script the one sign-in ssh pass runs on the site.

It stops a worker the directory already ran, installs relay with ``uv``, brings
frpc for an frp link, writes the worker's settings and starts ``clio-relay
worker site-serve`` detached and light, then prints :data:`READY_MARKER` with the
worker's directory and ready document. It does all of that under the directory's
``run/place.lock`` (``flock``), so two placements in one directory never overlap.
"""

from __future__ import annotations

import base64
import json
import os
import re
import shlex
from pathlib import Path
from typing import Any

from clio_relay.adapters.worker.config import WorkerConfig, WorkerLink
from clio_relay.adapters.worker.own_wheel import RelayInstall
from clio_relay.jobs.refusals import Refusal, RefusalReason
from clio_relay.login_load import light_function

READY_MARKER = "CLIO_RELAY_WORKER_READY "


def _payload(label: str, target: str, data: bytes, mode: str) -> str:
    encoded = base64.b64encode(data).decode("ascii")
    lines = [encoded[i : i + 76] for i in range(0, len(encoded), 76)]
    return (
        f"base64 -d > \"{target}.new\" <<'CLIO_RELAY_{label}'\n"
        + "\n".join(lines)
        + f"\nCLIO_RELAY_{label}\n"
        + f'chmod {mode} "{target}.new"\nmv -f "{target}.new" "{target}"\n'
    )


def _text_file(label: str, target: str, text: str) -> str:
    return _payload(label, target, text.encode("utf-8"), "600")


def script(
    config: WorkerConfig,
    link: WorkerLink,
    *,
    session_owner_token: str,
    token: str,
    remote_dir: str,
    definition: Any,
    relay: RelayInstall,
    also_stop: tuple[str, ...] = (),
) -> str:
    """Return the bash script the one ssh pass runs on the site.

    ``token`` and ``definition`` are the rendezvous token and the site's frp
    settings (:meth:`WorkerAdapter._site_definition`), for an frp link only.
    ``also_stop`` names other worker directories, as shell words that may use
    ``$D``, whose worker stops too: a sign-in leaves one worker on the site.
    """
    from clio_relay.cluster_config import ClusterRegistry

    frp = link.link_mode != "ssh"
    shell_dir = '"$HOME"/' + remote_dir[2:] if remote_dir.startswith("~/") else remote_dir
    parts = [
        "set -euo pipefail",
        # The worker serves under the login's own umask, as ssh's calls run, so what
        # it creates for the person is the same on both. Its own state is under $D,
        # which umask 077 keeps the account's alone.
        'U="$(umask)"',
        "umask 077",
        f"D={shell_dir}",
        'mkdir -p "$D/run" "$D/bin" "$D/dist"',
        'D="$(cd "$D" && pwd -P)"',
        # One placement in a directory at a time, from stopping its worker until the
        # new one is ready: a worker never starts from relay that another placement
        # is installing again. A file system with no locks places as before.
        'exec 9>"$D/run/place.lock"',
        "if command -v flock >/dev/null 2>&1; then",
        "  rc=0; flock -w 600 -E 75 9 || rc=$?",
        '  if [ "$rc" = 75 ]; then',
        '    echo "another placement in $D did not finish in 600 s" >&2; exit 75',
        "  fi",
        "fi",
        # Stop a worker this directory already ran, and its proxy.
        "stop_worker() {",
        '  if [ -f "$1/run/site.pid" ]; then',
        '    p="$(cat "$1/run/site.pid")"',
        '    if [ -r "/proc/$p/cmdline" ] \\',
        '      && tr "\\0" " " < "/proc/$p/cmdline" | grep -q site-serve; then',
        '      kill "$p" 2>/dev/null || true',
        "      n=0",
        '      while kill -0 "$p" 2>/dev/null && [ "$n" -lt 100 ]; do',
        "        sleep 0.2; n=$((n+1))",
        "      done",
        '      kill -9 "$p" 2>/dev/null || true',
        "    fi",
        "  fi",
        '  pkill -f -- "$1/run/frpc.toml" 2>/dev/null || true',
        "}",
        'stop_worker "$D"',
        *(f"stop_worker {other}" for other in also_stop),
        'rm -f "$D/run/ready.json" "$D/run/site.pid"',
        'UV="$(command -v uv || true)"',
        '[ -n "$UV" ] || UV="$HOME/.local/bin/uv"',
        'if [ ! -x "$UV" ]; then',
        "  curl -LsSf https://astral.sh/uv/install.sh | env UV_NO_MODIFY_PATH=1 sh >&2",
        "fi",
    ]
    if relay.wheel is not None:
        name = relay.wheel.name
        if not re.fullmatch(r"[A-Za-z0-9_.+-]+\.whl", name):
            raise Refusal(RefusalReason.INVALID_CONFIG, "relay_wheel must be a .whl file")
        parts.append(_payload("WHEEL", f"$D/dist/{name}", relay.wheel.read_bytes(), "600"))
        install = f'"$D/dist/{name}"'
    else:
        assert relay.requirement is not None
        install = shlex.quote(relay.requirement)
    parts.append(
        'UV_TOOL_DIR="$D/tools" UV_TOOL_BIN_DIR="$D/bin" "$UV" tool install --force '
        f"--python {config.python} {install} >&2"
    )
    if not frp:
        frpc = ""
    elif config.site_frpc:
        frpc = config.site_frpc
    elif config.frpc_binary:
        try:
            binary = Path(os.path.expanduser(config.frpc_binary)).read_bytes()
        except OSError as exc:
            raise Refusal(
                RefusalReason.INVALID_CONFIG, f"cannot read frpc_binary: {exc.strerror}"
            ) from exc
        parts.append(_payload("FRPC", "$D/bin/frpc", binary, "700"))
        frpc = "$D/bin/frpc"
    else:
        from clio_relay.adapters.worker.frpc_fetch import fetch_script

        if (config.frpc_url is None) != (config.frpc_sha256 is None):
            raise Refusal(
                RefusalReason.INVALID_CONFIG,
                "frpc_url and frpc_sha256 go together: the site checks the download "
                "against the sha256",
            )
        parts += fetch_script("$D/bin/frpc", url=config.frpc_url, sha256=config.frpc_sha256)
        frpc = "$D/bin/frpc"
    settings = {
        "cluster": link.cluster,
        "session_id": link.session_id,
        "generation_id": link.generation_id,
        "api_token": link.api_token,
        "session_owner_token": session_owner_token,
        "frpc": "__FRPC__",
        "link_mode": link.link_mode,
        "owner_home": link.owner_home or "",
        "replaced_codes": list(link.replaced_codes),
    }
    if frp:
        registry = ClusterRegistry(clusters={link.cluster: definition})
        parts += [
            _text_file("REGISTRY", "$D/run/registry.json", registry.model_dump_json()),
            _text_file(
                "FRPENV",
                "$D/run/frp.env",
                f"CLIO_RELAY_FRP_TOKEN={token}\nCLIO_RELAY_STCP_SECRET={link.stcp_secret}\n",
            ),
        ]
    else:
        parts.append('rm -f "$D/run/registry.json" "$D/run/frp.env" "$D/run/frpc.toml"')
    parts += [
        f'FRPC_PATH="{frpc}"',
        _text_file("SETTINGS", "$D/run/settings.tmpl", json.dumps(settings)),
        'sed "s#__FRPC__#$FRPC_PATH#" "$D/run/settings.tmpl" > "$D/run/settings.json"',
        'rm -f "$D/run/settings.tmpl"',
        light_function(config.login_limits).rstrip("\n"),
        # The last worker's log says how it ended, so it is kept beside the new one.
        '[ -f "$D/run/site.log" ] && mv -f "$D/run/site.log" "$D/run/site.prev.log"',
        # In a subshell, so that clio_light's ulimit fallback limits only the worker.
        # A replacement runs this as the old worker's command, which the kernel kills
        # first when memory runs out; the worker itself goes back to the usual score.
        # The worker must not hold the placement lock (fd 9) for its life.
        '( exec 9>&-; umask "$U"; { echo 0 > /proc/self/oom_score_adj; } 2>/dev/null || :; '
        'clio_light setsid nohup "$D/bin/clio-relay" worker site-serve '
        f'--state-dir "$D" --idle-exit-s {config.idle_exit_s} ) '
        '> "$D/run/site.log" 2>&1 < /dev/null &',
        "pid=$!",
        "alive() {",
        '  kill -0 "$pid" 2>/dev/null \\',
        '    || { [ -s "$D/run/site.pid" ] \\',
        '      && kill -0 "$(cat "$D/run/site.pid")" 2>/dev/null; }',
        "}",
        'while [ ! -s "$D/run/ready.json" ]; do',
        '  if ! alive; then tail -n 40 "$D/run/site.log" >&2; exit 3; fi',
        "  sleep 0.2",
        "done",
        f'printf "{READY_MARKER}%s %s\\n" "$D" "$(cat "$D/run/ready.json")"',
    ]
    return "\n".join(parts) + "\n"
