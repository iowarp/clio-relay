# The worker adapter

The `worker` adapter runs jobs on a cluster you reach over ssh, through a small
relay worker it places on the cluster. After one ssh sign-in, every call goes
over an outbound link the worker holds to a rendezvous server (frps). Relay
does not keep an ssh session open, and the cluster needs no inbound port.

It serves `describe`, `run` (with `status`, `cancel` and `find`), `exec`,
`files` and `serve`.

## Adding a site

```yaml
- id: ares
  name: Ares
  adapter: worker
  config:
    ssh_profile: ares
    scheduler: slurm
    rendezvous:
      address: frps.example.org
      port: 443
      protocol: wss
      token_env: RELAY_FRP_TOKEN
  policy: guarded
```

`ssh_profile` is a `Host` in your `~/.ssh/config`. Put the user name, keys,
jump hosts and anything else ssh needs there. Relay passes only the profile
name to ssh.

## Signing in

While no worker link is up, the site shows as needing sign-in. Choose **Connect**
on the Compute page to start the sign-in inside CLIO's dialog. Relay runs ssh
once, and if ssh needs a password, passphrase, or one-time code, the same dialog
asks for it. Nothing you type reaches relay's logs.

In that one ssh pass relay:

1. installs `uv` on the cluster if it is missing;
2. installs `clio-relay` into the worker directory with `uv tool install`;
3. for an frp link, fetches frpc on the cluster and checks its sha256, unless
   the site has its own frpc (`site_frpc`) or you give relay one to copy in
   (`frpc_binary`);
4. writes the worker's settings and starts it in the background;
5. waits for the worker to report ready, then closes ssh.

On an frp link the worker then dials out to the rendezvous and keeps that link
up, and relay dials the same rendezvous to reach it. On an ssh link the worker
only listens on the login node's loopback, and relay forwards a port to it over
ssh. Each sign-in places a
fresh worker generation with new secrets and stops the previous one.

The frpc the cluster fetches is relay's pin: one frp release, picked for the
cluster's `uname` (Linux x86_64 and arm64, macOS x86_64 and arm64), with the
sha256 frp publishes for it. The fetch runs on the cluster in the same ssh pass,
the way `uv` does, so nothing is staged from the desktop. A later sign-in
reuses the download while its sha256 still matches. A cluster with no internet
access, or another platform, sets `site_frpc`, `frpc_url` with `frpc_sha256`
(such as a mirror), or `frpc_binary`.

Relay's end of the link is the same one a served port uses: its own frp
visitor (see [running a rendezvous host](../rendezvous-host.md)), so the desktop
needs no `frpc`, or its ssh forwarder. When the link drops, calls are refused with `unreachable`. If
the worker is gone, relay places it again by itself (see
[keep the worker running](../operations.md#keep-the-worker-running)).

## The link

`link_mode` picks how relay reaches the worker:

| `link_mode` | How calls travel |
| --- | --- |
| `ssh` (when unset and no rendezvous is known) | Over an ssh port forward to the login node. Needs no rendezvous host |
| `stcp` (when unset and a rendezvous is known) | Through the rendezvous host. Works wherever both ends reach frps |
| `xtcp` | Straight to the cluster through a UDP hole punched via the rendezvous host, and through the rendezvous host while there is none |

For `stcp` and `xtcp`, set the rendezvous `address` and either paste the frps
`token` in the Compute dialog (relay stores it in its own secret state) or set
`token_file` / `token_env`.

The older names `brokered_tcp`, `udp_rendezvous` and `ssh_forward` still work
and mean `stcp`, `xtcp` and `ssh`.

Set it in the site's config, or pick it on the Compute page, where the site's
form shows it as a choice. The worker's proxies follow the mode, so changing it
asks for a sign-in, which places the worker again.

Every link, and every port `serve` forwards, comes from one place in relay
(`clio_relay.links`). Callers start a link, then send and receive on it. Only
the protocol underneath changes, so `describe`, `run`, `exec`, `files` and
`serve` behave the same on each.

An `xtcp` site holds an `stcp` proxy beside its direct one. Relay starts
punching when the link starts. A call that arrives while there is no direct
path waits up to `rendezvous.direct_wait_s` (10 s by default), then goes
through the rendezvous host, and once a punch has failed, calls go there at
once while relay keeps trying. The fallback is never silent: `describe` shows
the link's path under `link`, for example

```json
{"requested": "xtcp", "carrying": "stcp", "state": "up",
 "fallback": {"to": "stcp", "reason": "make hole error: timeout"},
 "note": "the direct path (xtcp) is not open (make hole error: timeout); ..."}
```

and a served port's endpoint carries the same record. A link that cannot start
on either path is refused with `punch_failed` and frp's reason. When frps says
the worker's proxy "doesn't exist", the worker is not running (it exited idle,
or the site restarted it). On every `link_mode`, relay then places it again over
ssh with no prompt. While that cannot reach the site, the answer is
`unreachable` with `reconnecting` set, and relay tries again by itself in 30
seconds. Only when ssh needs the person is the answer `needs_sign_in`, with the
same `link` record in its data, and signing in places the worker again.

A gap after the link is up shows the same way. When a connection through the
rendezvous host cannot reach the site's end (the site's proxy dropped off frps),
the record's `state` turns `down` and `event` holds when it began and frp's own
error text, for example

```json
{"requested": "stcp", "carrying": "stcp", "state": "down",
 "event": {"at": "2026-12-04T17:25:15.487Z", "site_gone": true, "cleared_at": null,
           "error": "start new visitor connection error: custom listener for [relay-op_...-paraview] doesn't exist"},
 "note": "the stcp link cannot reach the site's end since 2026-12-04T17:25:15.487Z: ..."}
```

so `describe` and a serve's status never say `up` through a gap. The record
keeps `event` once the gap ends, with `cleared_at` set and the state back to
`up`. A gap ends when a connection reaches the site's end again, when the direct
path opens, or when the forward starts again.

When the desktop's own hop drops (relay lost its session with frps, or the ssh
forwarder lost its connection), the state is `reconnecting` instead, with
`since` set to when it dropped, while relay connects again on the same desktop
port. The ssh forwarder keeps its ports bound and connects again by itself,
waiting 1 s, then longer, up to 10 s between tries. The gap ends when relay
logs in to frps again, or the ssh connection is back.

An `ssh` link reaches the login node relay placed the worker on. If
`ssh_profile` names a round-robin address that can land on another login node,
the worker's identity check refuses the link, so name one login node. The
forward ends when relay ends.

Services that `serve` starts get their own tunnels, through the same frps as
the link and with the frpc the sign-in placed, so a worker site needs no serve
settings. They try the direct path when the link is `xtcp`, and an `ssh` link
serves over ssh. A rendezvous or a site `frpc` set as in
[running a rendezvous host](../rendezvous-host.md#point-relay-at-it) wins.

## Settings

| Setting | Default | What it does |
| --- | --- | --- |
| `ssh_profile` | required | The ssh config `Host` that signs in to the cluster |
| `ssh_config_file` | `~/.ssh/config` | Another ssh config file |
| `scheduler` | `auto` | `slurm`, `pbs`, `lsf`, `cobalt`, `none`, or `auto` to pick the one whose submit command is on the cluster's `PATH` |
| `work_dir` | `.clio-relay` | Relay's own directory on the cluster account, relative to the home directory or absolute: JARVIS, Spack, jobs and staged content. The [ssh adapter](ssh.md#settings)'s `remote_dir` is the same directory, so switching a site between the two, or between links, finds the same JARVIS and packages. Site clean deletes it but the Spack store and JARVIS's answers |
| `rendezvous` | relay's `CLIO_RELAY_FRPS_ADDR` and `CLIO_RELAY_FRP_TOKEN` | The frps server, as below |
| `remote_dir` | `~/.local/share/clio-relay/worker/<key>` | The worker's own runtime directory on the cluster: its program, settings, pid and frpc. `<key>` is 12 hex characters kept in the site's relay state (`worker-key`), so another relay's site of the same name gets its own worker |
| `outputs_dir` | this relay's own folder | Where runs write, outside relay's directories, as in the [ssh adapter](ssh.md#settings) |
| `relay_wheel` | none | A local clio-relay wheel to install on the cluster |
| `relay_requirement` | none | What `uv` installs on the cluster instead, such as `clio-relay==<version>` from an index |
| `site_frpc` | none | An frpc already on the cluster |
| `frpc_url` | relay's pinned frp release | Where the cluster fetches frpc instead: a `.tar.gz`, a `.tgz` or the binary. Needs `frpc_sha256` |
| `frpc_sha256` | the pin's | The sha256 the download must have. A mismatch stops the sign-in |
| `frpc_binary` | none | A local frpc built for the cluster, which relay copies in instead of fetching one |
| `python` | `3.12` | The Python `uv` installs the worker with |
| `submit_timeout_s` | 60 | How long one scheduler submit command may take |
| `jarvis_graph` | empty | The cluster's published JARVIS resource graph, as in the [ssh adapter](ssh.md#settings) |
| `install_walltime_s` | unset | The walltime of the job that builds a package's software, as in the [ssh adapter](ssh.md#settings) |
| `link_mode` | unset | `stcp`, `xtcp` or `ssh`; see [the link](#the-link). Unset, it follows the site's facts: `stcp` when the site's `rendezvous` or relay's `CLIO_RELAY_FRPS_ADDR` names a rendezvous host, otherwise `ssh`. The derived mode is not written into the site's settings |

With neither `relay_wheel` nor `relay_requirement` set, the cluster gets the relay this computer runs. If that relay came from a wheel URL, as the plugin installs it, the same wheel goes to the cluster once its files match the installed ones. If it came from an index, the cluster installs `clio-relay==<this version>`. An editable checkout, a local directory or a git source has no wheel to send, so the sign-in stops and says to set `relay_wheel` or `relay_requirement`.

`rendezvous` takes:

| Setting | What it does |
| --- | --- |
| `address`, `port` | frps as relay reaches it |
| `protocol` | `wss` (default), `websocket` or `tcp` |
| `site_address`, `site_port` | frps as the cluster reaches it, when that differs |
| `token_env` or `token_file` | Where relay reads the frps token |
| `stun_server` | The STUN server both ends ask in `xtcp`; `stun.nextcloud.com:3478` by default. It must support RFC 5780 |
| `direct_wait_s` | In `xtcp`, how long a call waits for the direct path before it goes through the rendezvous host; 10 s by default, at most 19 |

## How a job runs

The worker runs the same site layer (`clio_relay.site`) the `ssh` adapter runs
over ssh, on the cluster's own shell, so a job there behaves exactly as it
would on an `ssh` site to the same cluster: the same scheduler detection, batch
scripts, JARVIS submission, job states and site work area. Relay sends each
call over the link, and the worker answers with the same results or refusals.

- `run` stages the job's inputs on the cluster by digest first, from relay's
  content store, so only missing inputs travel.
- `status`, `cancel` and `find` read the job on the cluster. A handle stays
  valid while the worker directory does, across relay and worker restarts.
- `exec` runs a command on the login node, with the same output limit and stall
  reports as `local`.
- `files` reads and writes under the worker's directory, in chunks.
- `serve` starts a service job and carries its traffic through the link's frps.

## Upgrades

A worker that an older relay placed is not used. Calls to its site are refused
with `needs_sign_in`, and the next sign-in stops it and places a current worker
in the same directory. Jobs and staged content there stay.

## On the cluster

The worker has no commands to run by hand. Placement starts it as
`clio-relay worker site-serve`. [Operations](../operations.md) lists what it
keeps in its directory and how to check, stop or remove it.

It runs on the login node, so it stays light:

- It runs at the lowest CPU and I/O priority (`nice -n 19`, `ionice -c3`).
- Where the site's systemd user manager lingers, it runs in a
  `systemd-run --user --scope` with `CPUQuota=25%` and `MemoryMax=512M`.
  Elsewhere it runs under `ulimit -v` (2 GiB of address space) and `ulimit -t`
  (7200 CPU seconds a process). `login_limits` changes these.
- One runs per user and site. It holds a lock on `run/site.lock`, and a second
  one refuses.
- It exits after `idle_exit_s` (1800 s by default, 0 for never) with no request
  from relay, and writes `run/stopped.json` with the reason. The site's next
  call asks for a sign-in, which places it again. Jobs keep running meanwhile:
  JARVIS submitted them, not the worker.

What the worker runs for a call, such as `jarvis ppl submit` or `spack spec`,
runs under the same limits. None of it may take the worker down. The kernel
kills those calls first when memory runs out, never the worker or its frpc, and
a call it killed is refused with `login_limit`: "… was killed for memory on the
login node (cap 512M, …)". Where the cap is shared (the systemd scope), a call
waits while the memory left can't hold one more of the largest call measured
so far, so calls at once queue instead of failing. A site whose Spack
concretization needs more memory raises `login_limits.memory_mb`.

`scheduler: auto` refuses to run jobs on the login node when it finds no
scheduler but the host shows a batch system, as on
[`ssh`](ssh.md#hosts-with-no-scheduler).
