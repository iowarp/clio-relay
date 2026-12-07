# Architecture

Relay is an MCP server with fourteen tools (the five verbs, `install`, the read tools
`exec_read`, `files_read` and `packages_read`, `packages`, `cancel`, `site_clean`,
`site_fact` and `shutdown`), a command line, and a
set of adapters
that each know one way into a site. This page follows a call from the agent to
the site and back.

```mermaid
flowchart LR
    agent[Agent or person] -->|MCP or CLI| surface
    subgraph relay[clio-relay]
        surface[surface: tools and the Compute tab] --> service[RelayService]
        service --> guard[guard hook]
        service --> asks[asks hook]
        service --> serve[serve hook]
        service --> sites[sites.yaml and routing]
        service --> records[operation records and content store]
        service --> adapter[adapter]
    end
    adapter --> site[(site: cluster, facility API, cloud)]
```

## A call, top to bottom

1. **Surface.** `surface/server.py` serves the verbs `describe`, `run`,
   `exec`, `files` and `serve` over stdio or Streamable HTTP, with `packages`
   (add a repository to a site's JARVIS root, `surface/package_tool.py`; the
   read tool `packages_read` lists the packages the root holds) and
   `shutdown` beside them. Two changes have tools of their own, so a host's
   question names what they do (`surface/site_tools.py`): `cancel` cancels a
   job or stops a service, and `site_clean` removes relay's deployment from a
   site after the person's yes, keeping the Spack store and JARVIS's recorded
   install answers as `clio-relay site clean` does (`forget_decisions` drops
   the answers). `site_fact` (`surface/site_fact.py`) proposes a fact about
   one node of a site, such as a measured clock or a slow node, with who
   measured it, how, when and the evidence. Relay shows the person that
   evidence verbatim in one ask, and after the yes JARVIS records the fact in
   the site's resource graph (`jarvis rg nodefacts set`); `describe(site=...)`
   then returns it under `resource_graph.node_facts`. The fact changes no
   placement: reading it and choosing an exclusion stays the agent's call.
   The tools that only read, `describe`, `exec_read`
   (the read-only command list of [guarded sites](guarded-sites.md#read-only-exec))
   and `files_read` (list, stat and read), live in `surface/read_tools.py`;
   the result rendering and the annotations are in `surface/results.py`.
   `describe(site=...)` also lists the site's packages and says whether its
   JARVIS root is set up, and gives a service's endpoint and readiness (`job=<service>`). `run` and `serve`
   are MCP tasks when the client supports them (see [MCP tasks](mcp-tasks.md)).
   `install` (`surface/install_tool.py`, `surface/install_op.py`) is a run's
   install task on its own, and a task too: it asks JARVIS's light
   `ppl install +check`, which runs no Spack on the login host and answers
   from the record (`install-check.json`) of the last check a job made. With no
   matching record (`install_unchecked`) relay asks nothing and runs the site
   script's `recheck` mode: JARVIS's `ppl install +check --answers` on the
   submitting host first, then a check job (`ppl install +check +submit`) only
   when JARVIS defers to one. Where checks run is the site's choice, which
   JARVIS asks (`install_placement`, with its evidence and recommendation) and
   relay relays like any other question; when the site chose the login host
   under JARVIS's limits, the check runs there and no job is sent. Where builds
   run is the same kind of site choice, per package when JARVIS offers it:
   on the login host, relay starts JARVIS's own `ppl install --answers` there
   as a background task with no time limit that only a cancel stops, and JARVIS
   sets and applies the limits; otherwise the build is JARVIS's install job.
   When JARVIS reports only questions, relay asks them, then runs that check
   with the answers, so nothing is asked or built when everything is
   installed. It
   takes the run's install path when software is missing (the same asks, then
   `ppl install +submit` as a job on the compute nodes), sets up the site's
   JARVIS root when the site lacks it, and launches nothing. A run's
   submit asks the same light check before `ppl submit`, so the person is
   still asked before any job of the run is submitted. Operations
   that find a site without its JARVIS root at once share one site-scoped ask
   (`surface/install_share.py`), and the setup's lock in the site home
   makes a second install wait for the first and reuse it. A JARVIS question
   scoped to the site (which MPI) is shared the same way: operations that get
   the same `issue_id` with the same candidates hold one ask, and its answer
   reaches each install.
   The tools only translate arguments; all behaviour is in the service. The
   server's `instructions`, which a client reads when it connects, name the
   configured sites and the packages relay listed on them (`surface/instructions.py`), so an
   agent knows what relay can run before it calls a tool. The tool annotations
   say the three read tools only read and never destroy (`readOnlyHint` true,
   `destructiveHint` false) and the rest change things, all in a closed world:
   relay touches only the sites you registered, and the guard below asks for
   what their policy names. So a client that accepts bounded changes without a
   question can run relay calls unattended, and relay's own asks still reach you.
2. **Service.** `surface/service.py` holds `RelayService`, which the MCP
   server, the CLI and the tests all drive. It loads the site from
   `sites.yaml`, picks the adapter for the verb, and keeps a durable record of
   every operation.
3. **Routing.** A site names one adapter and may list alternatives. For each
   verb, `sites/routing.py` picks the first adapter that implements it; `clio-relay
   site show <id>` prints the choice.
4. **Guard.** Before anything runs, the guard hook decides: an open site runs
   what the agent asks, a guarded one runs only reviewed packages and
   read-only commands, and asks before it spends an allocation. See
   [guarded sites](guarded-sites.md).
5. **Asks.** A question for the person (a sign-in, an approval, a one-time
   code) is a durable ask. A client with tasks or elicitation shows it; any
   other path (`clio-relay asks`, the Compute tab, a single-use web page) can
   answer it.
6. **Adapter.** The adapter carries the call to the site and returns a typed
   result or a typed refusal. Its contract is `adapters/base.py`; see
   [adding an adapter](adding-an-adapter.md).

## The site layer

An access adapter only reaches a site. Everything about the cluster itself
lives once, in `clio_relay.site`: scheduler detection, the describe script and
its parsing, batch and JARVIS rendering, job states and signals, Slurm path
patterns, the site's content store and work area, and the cores sizing, which
reads the threads per core from the site's resource graph. The `ssh` adapter
runs it over its ssh connection; the worker runs the same code on the login
node's own shell. They differ only in how they get to the login node, so a site
answers the same under either, and a site reached either way finds the same
JARVIS, installs and outputs. Facility adapters (Tapis, Globus, IRI) map
relay's calls onto the facility's API and keep only that mapping.

```mermaid
flowchart LR
    ssh[ssh adapter] -->|ssh shell| layer[clio_relay.site]
    worker[worker on the login node] -->|local shell| layer
    layer --> sched[(scheduler, JARVIS, resource graph)]
```

## State

Relay keeps its state in two directories, both set by environment variables
and both plain files:

| Directory | Holds |
| --- | --- |
| Config (`CLIO_RELAY_CONFIG_DIR`) | `sites.yaml`, `guard.yaml`, your own skills |
| State (`CLIO_RELAY_STATE_DIR`) | Operation records, asks, the content store, each site's package listing, each adapter's own files, reviewed packages, the rendezvous settings |

An operation record holds the spec, its digest, the site, the adapter's job
handle and the states seen. Any relay process can observe, answer or cancel
an operation by its id, so a restarted relay, the CLI and the MCP server all
see the same jobs. Relay submits each operation once: the record is written
before the adapter is called, and `find` reconciles a job whose handle was
never recorded.

Each operation also names its owner: the relay process that opened or took
it over, and that relay's version. A relay of another version only reports
an operation whose owner is still running, and an older relay never takes
over a newer one's, so two versions on one state directory never both move a
job.

The content store holds bytes by SHA-256. `files(op="stage")` puts them there,
and a job input names them by digest, so the same input is never uploaded
twice.

## Hooks

Three parts of relay are hooks, loaded through the `clio_relay.hooks` entry
points: `guard`, `asks` and `serve`. Relay ships a stub of each, so the core
runs and tests alone; the real ones are in `guard/`, `asks/` and `serve/`.

## Services and ports

`serve` starts a long-running process on a site and forwards its ports to
`127.0.0.1` on your machine. A site reached over ssh forwards over a
connection relay holds itself (see [how relay connects](adapters/ssh.md#how-relay-connects)).
Any other site uses a rendezvous host, where an frp client beside the service
and relay's own frp visitor on your machine meet; see
[rendezvous host](rendezvous-host.md).

## The worker

The `worker` adapter runs a small relay process on the cluster, which runs
jobs there and answers through the rendezvous host after one ssh sign-in. Its
site side runs the same site layer as the `ssh` adapter and the same files
rules as relay itself. See [worker](adapters/worker.md) and
[operations](operations.md).

## Package layout

[CONTRIBUTING](../CONTRIBUTING.md#layout) lists each package and what it holds.
