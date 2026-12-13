# Operations

Most people never need this page. An agent reaches a cluster through relay's
tools, and a `worker` site places and signs in its own worker the first
time it is used (see [the worker adapter](adapters/worker.md)). There are no
commands to install, start or stop the worker by hand.

This page is for operators who want to know what placement leaves on a cluster
and how to look after it.

## What the worker leaves on the cluster

The worker's own runtime lives in the worker directory, `remote_dir` in the
site's settings (by default `~/.local/share/clio-relay/worker/<key>`). The key
is 12 hex characters relay keeps in the site's state as `worker-key`, so two
relays that both name a site `ares` place two workers, not one:

| Path | What it is |
| --- | --- |
| `bin/clio-relay`, `tools/` | The relay install `uv tool install` made |
| `bin/frpc`, `bin/frpc.sha256` | frpc, when the sign-in fetched it or copied in the site's `frpc_binary`, and the sha256 of the fetched download |
| `dist/` | The wheel relay installed from, when the site sets `relay_wheel` |
| `run/settings.json`, `run/registry.json`, `run/frp.env` | The worker's ids, tokens and rendezvous settings (0600) |
| `run/site.pid`, `run/ready.json` | The running worker, and its ready report |
| `run/site.log`, `run/frpc.log` | The worker's and frpc's output |
| `run/site.prev.log`, `run/stopped.prev.json` | The last worker's output, and how it ended (`killed` when it had no chance to say) |

Jobs, staged content, JARVIS and Spack live in relay's directory on the
account, `work_dir` (by default `~/.clio-relay`). It belongs to the account,
not to the worker: the `ssh` adapter uses the same one, so a site can move
between adapters and links and keep its JARVIS and packages. A worker before
2.0.0a94 kept jobs in `adapter/<namespace>/` under the worker directory.

The secrets in `run/` are new at every sign-in. Nothing else on the cluster
holds them.

## Check that the worker is up

On the cluster:

```bash
D=~/.local/share/clio-relay/worker/<key>
kill -0 "$(cat "$D/run/site.pid")" && cat "$D/run/ready.json"
tail -n 40 "$D/run/site.log" "$D/run/frpc.log"
```

From relay, a site that was never signed in refuses calls with
`needs_sign_in`. While its worker is not answering, calls are refused with
`unreachable`, and signing in again places a new worker.

## Restart or replace the worker

Sign in to the site again. Each sign-in stops the worker it finds in the
directory, frpc included, installs the current relay and starts a new worker
generation with new secrets. Jobs and content in relay's directory stay.

A worker built from other relay code, or placed for another link, is replaced
with no sign-in while it still answers. Relay places the new worker through the
old one, beside it in `remote_dir/next` (or back in `remote_dir`), stores the new
link and retires the old worker. The old worker stops at once, or after the
commands still running on it. Jobs, forwards and the login hop keep running.
`describe` reports the last replacement as `worker_replaced`. A sign-in is asked
for only when the old worker no longer answers, when its link was stored by an
older relay, or when the replacement failed. The ask gives the reason.

## Keep the worker running

The worker starts in the background at sign-in and needs no systemd user
manager, so it runs on clusters that have none. It stops when the login node
reboots, or when the site kills user processes at logout. Relay then places it
again by itself on the next call, with the same ssh key and no prompt.

While the login node is still down, the site's status is `reconnecting`, not
`needs_sign_in`, and relay tries again by itself every 30 seconds. It asks for a
sign-in only when ssh needs the person: the key was refused, the host key
changed, or the key needs its passphrase. Only one placement runs in a worker's
directory at a time, so relays started together wait for each other and use the
worker the first one placed.

frpc reconnects on its own while the worker runs. If the rendezvous server was
down, the link comes back once it is up again.

## Stop the worker and clean up

To stop the worker on the cluster:

```bash
D=~/.local/share/clio-relay/worker/<key>
kill "$(cat "$D/run/site.pid")"
```

frpc stops with it. To remove what relay placed, run `clio-relay site clean`:
it deletes the worker directory and relay's directory on the account but the
Spack store and JARVIS's answers. Remove the site with
`clio-relay site remove my-site` so relay stops offering it.

## Stop every relay process

When a host closes, it can ask relay to stop what it left running, without
touching any job:

```bash
clio-relay shutdown --site my-site +json
clio-relay shutdown --all +json
```

The `shutdown` tool on the relay server does the same, with
`{"site": "my-site"}` or `{"all": true}` and an optional `timeout_s` (15 s by
default). Relay stops, for each site in parallel and locally: the worker's
site-serve, the login hop, serve connectors and tunnels, frpc, and a relay
server you detached with `clio-relay serve --http`. It never cancels a JARVIS
job. The JSON result (`relay.shutdown.v1`) lists what stopped, each job still
running (`kind: job`), and each site relay could not reach as a failure. A
detached server that relay cannot see, for example one that runs as another
user or outside the host's sandbox, is asked to exit over HTTP. Each server
writes a private record (mode 0600) under relay's state directory, holding a stop
secret made for that process alone. Shutdown sends that secret as a bearer token
to the server's `POST /relay/stop` route, which refuses any other request. A
process relay still cannot confirm or stop is a failure with the reason, and its
record stays so a later call can try again. The next call to a site signs in and
starts what it needs again.

## Clean a site so the next use deploys again

```bash
clio-relay site clean my-site +json
```

This asks you first, since it deletes files on the site. After a yes it stops
relay's processes there, then removes this site's own deployment: its
configured `remote_dir`, which holds the worker and its binaries, site-serve,
relay's scripts and job directories, the login hop and the site's JARVIS root
with the jarvis-cd relay set up for it. Nothing outside it goes, so another relay home on the same account,
with its own `remote_dir`, is left alone. If you moved the login hop with the
site's serve `hop_dir`, clean also removes this site's directory in it. It
keeps the Spack store (`<site home>/spack`, with every package built there):
rebuilding ParaView takes hours. It also keeps JARVIS's recorded install
answers (`<site home>/jarvis-cd/site/decisions.yaml`: which MPI, which
compiler, where checks and builds run), facts about the cluster you confirmed, so the next install does not
ask them again. Pass `--remove-spack` to delete the Spack store too,
`--forget-decisions` to delete the answers, and `--yes` to approve on the
command line. To forget one answer rather than all of them, use JARVIS's
`jarvis ppl install --forget <selector>` on the site. The next call signs in
and deploys everything again. Every live proof starts with it, so deployment is
tested each time.

What relay's runs wrote outside its own directories, such as a case's results
under your home, is yours, so clean keeps it. Runs write under the site's
`outputs_dir`, outside relay's directories. Unset, it is this relay's own
folder: `CLIO_RELAY_OUTPUTS_DIR` when relay was started with it, else
`~/clio-relay-runs/<instance id>`, where the id is kept in relay's state
directory (`instance`). So two relays on one account, such as two CLIO homes,
never write into one folder, and one JARVIS install on the site serves both.
JARVIS's shared directory for each job lives there, linked from the job
directory, so a clean removes the link and never the outputs. Relay names a
run's outputs where they live, under the outputs directory, never through that
link. A run or service
whose job names a path inside relay's directories is refused before anything is
asked, with the outputs directory to use instead. The question names the
outputs, taken from the operations' records, and the result lists them as
`outputs_kept`. Each job relay sent to the site, an install's check and build
included, has its directory under the outputs directory even when its record
names no file there, so the question lists those directories too. Pass
`--remove-outputs` (`remove_outputs` over MCP) to delete
them with the rest; the question then says it deletes them.

A clean keeps JARVIS's recorded answers unless you pass `--forget-decisions`, and
its question says so. A take that must start from nothing, asking which MPI and
where installs run again, cleans with `--forget-decisions`.

Clean removes nothing while one of relay's jobs still runs on the site, since
its directory is among what goes. It does not trust relay's records alone: it
asks the site's scheduler (`squeue`, `bjobs`, `flux jobs` or `qstat`) for your
jobs named `relay-...` and the job ids relay's records hold in any state, so a
job whose operation already ended, or that another relay host started in this
site's directories, still counts, and the prune on the site checks once more
before it deletes. A `relay-...` job the scheduler reports working outside this
site's directories and outputs directory (Slurm's working directory) belongs to
another relay home and does not stop the clean. The refusal
names each job, its operation and its state. Cancel them first, then clean
again:

```bash
clio-relay cancel op_3f9c... +json
```

`cancel` does what the `cancel` tool does: it cancels a job from `run` or stops
a service from `serve`, withdraws the questions still pending on it, and prints
the operation as it ends. On an operation that already ended whose job the
scheduler still lists, it cancels that job and notes it in the operation's
history.

Over MCP the `site_clean` tool does the same, keeping the Spack store, the
answers and the runs' outputs; its `forget_decisions` argument deletes the
answers and `remove_outputs` the outputs. It asks
the person on every call, open site or guarded, with a question bound to what
it will remove; once the person says yes, the same call, or the next one with
the same site, cleans. It refuses while one of relay's jobs still runs, the
same way.

## The site's JARVIS root and its packages

Each relay finds its own JARVIS install on the site by its pins, and every
JARVIS call relay makes there runs its `jarvis` with `JARVIS_ROOT` set to its
root. Your own `~/.ppi-jarvis` is never touched. Each install sits in a
directory of its own, `<site home>/jarvis-cd/installs/<key>`, keyed by the pins
it holds, so relays of different versions on one site home each run their own
at once and none moves another's. All of them
share the site's JARVIS state, `<site home>/jarvis`: the pipelines and, unless
the site names an outputs directory, the runs' outputs. Setting a site up takes
four steps, which relay runs as one script after you approve them:

1. jarvis-cd at relay's pinned commit, installed with `uv tool install` into
   the install's own venv. Relay uses the `uv` on the site's `PATH`, else
   `<site home>/bin/uv`, else installs uv there. uv brings its own Python, so
   the site needs none. The program is the install's `bin/jarvis`.
2. `jarvis init` of the install's root on the site's JARVIS state, then
   `jarvis repo rm builtin`: jarvis-cd's own packages are never listed or run.
3. clio-jarvis, cloned into the root at relay's pinned ref (`jarvis repo add`),
   and your own repositories the site's other root registered.
4. clio-jarvis's Python requirements (below), installed into the install's venv.
   Your own repositories' requirements are installed only when a run of their
   package is approved.

The setup is the `install` tool's: a `run`, `serve` or `install` on a site that
is not set up, or is at other pins, refuses and names that step, and
`describe(site=...)` reports `jarvis.set_up` with the root and the jarvis-cd
pin, or `set_up: false` with the same step, the pins the root holds in `at`
(null when there is no root) and the true sentence in `state`. Two setups at
once share a lock, and an install already at the pins is reused. Setting up
one relay's pins leaves every other install as it is: a job keeps running the
JARVIS it was submitted with, for its stop and teardown too, and another
relay keeps its own. A later setup removes an install only once no relay has
used it for 14 days, no process on the site's login host uses it and JARVIS
says every execution recorded against it has ended.
`<site home>/jarvis-cd/current` is kept for relays before 2.0.0a119, which
read only it: setup makes it when there is none and never moves it. `site
clean` removes the installs with the rest of relay's deployment.

The packages `run` takes are the ones the root holds, named
`<repository>.<package>`. Relay lists them on the site, through the adapter's
`exec`, with each package's review digest (below) and files, and with its menu
and contract as `jarvis repo list +json` reads them, and keeps the listing per
site.
`packages_read(site=...)` and `describe(site=...)` list them; neither changes
anything.

A package you wrote reaches the site with the `files` tool. Copy its
repository, laid out `<name>/<name>/<package>/pkg.py`, into your space on the
site, then register it:

```json
{"op": "add", "site": "my-site", "path": "~/my_repo"}
```

The `packages` tool runs `jarvis repo add <path>` in the root (`force: true`
replaces a repository of that name), installs nothing and lists the site's
packages again. A repository that imports anything beyond jarvis-cd's own
dependencies (clio-jarvis's shared `_contract/` needs `pyyaml` and
`jsonschema`) declares it in a `pyproject.toml` at its top, under
`[project].dependencies`. That file is part of each package's review digest
(below), and the listing and the review card show the requirements. Only when a
run is approved, after the site script finds each step's digest unchanged, does
relay install them into the Python JARVIS runs, the one its `ppl check` and the
job's START both use, with `uv pip install --no-build` (wheels only, and only
when one is missing; jarvis-cd itself is left out, so a repository cannot
replace relay's pin). When the site's `jarvis` setting names another JARVIS,
relay installs nothing there: it checks the requirements in that program's
Python and refuses the run naming what is missing. A package that still imports
a module its JARVIS lacks fails `ppl check` with `package_dependency_missing`,
before any job runs. See
[guarded sites](guarded-sites.md#running-a-package) for how a guarded site
reviews a package before it runs.

A package's digest is the SHA-256 of its content as it sits in the root,
computed the same way on the site however it got there. Its lines are one per
file, `<sha256> <x or -> <path>`, for every file under
`<repository>/<package>/` and the repository's shared `_*` files and
directories (`__init__.py`, `_contract/`), and the repository's
`pyproject.toml` as `../pyproject.toml`, skipping `__pycache__`, `.git`,
`*.pyc` and `*.pyo`. The paths are relative to `<repository>`, the lines are
sorted bytewise, and the digest is the SHA-256 of those lines, each ending in a
newline. A `run` pins it, and the site script computes it again before JARVIS
runs the step, exiting 65 when the package changed since.
