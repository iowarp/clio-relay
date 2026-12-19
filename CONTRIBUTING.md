# Contributing to clio-relay

Thank you for helping. Most contributions are one of three things, and each
has a short path:

| You want to | Read |
| --- | --- |
| Add a machine relay can already reach (ssh, Tapis, Globus, IRI) | [Adding a machine or an adapter](docs/adding-an-adapter.md#add-a-machine-on-an-existing-protocol) |
| Add a new way into a facility | [Adding a machine or an adapter](docs/adding-an-adapter.md#write-an-adapter) and [the template](examples/adapter-template) |
| Fix or improve relay itself | The layout below, then [architecture](docs/architecture.md) |

## Set up

Relay uses [uv](https://docs.astral.sh/uv/) and Python 3.12.

```bash
git clone https://github.com/iowarp/clio-relay
cd clio-relay
uv sync --all-extras --all-groups
uv run pytest tests/contracts
```

## Checks

A change is ready when the static checks pass:

```bash
uv run ruff check --fix
uv run ruff format
uv run pyright
```

The tests are narrow and deep. There are three kinds, and CI runs all of them:

| Directory | What it proves |
| --- | --- |
| `tests/contracts/` | Relay's real boundaries: the MCP tools as CLIO and the marketplace consume them, relay state written by released versions, the JARVIS handoff, the guard and asks, where secrets may go, and each adapter's conformance |
| `tests/e2e/` | Journeys a person takes, through the installed `clio-relay` and a real adapter and transport: run, files both ways, exec, cancel, gates, a worker link that drops and comes back, a JARVIS install, and a served port |
| `tests/smoke/` | The installed wheel on Windows, macOS and Linux |

Add a test when a change moves one of those boundaries or journeys. A fixed bug
does not need its own test: make the journey or contract that should have
caught it catch it.

The journeys and some contracts need the Docker fixture sites
(`scripts/ares/fixtures.sh up`, then point `CLIO_RELAY_FIXTURES_ENV` at the env
file it writes). They fail without them, and are never skipped. The local
journey, `tests/e2e/test_j1_local.py`, needs no fixtures:

```bash
uv run pytest tests/e2e/test_j1_local.py
```

CI also runs the conformance kit against the adapter template, the way its
README tells a newcomer to, so a change to the adapter contract that breaks an
outside adapter fails here first:

```bash
cd examples/adapter-template
uv run pytest
```

## Layout

Read it top-down: an MCP call enters at `surface`, the guard checks it, and an
adapter carries it to the site.

| Path | What it holds |
| --- | --- |
| `src/clio_relay/surface/` | The MCP server and its fourteen tools (the five verbs, `install`, the read tools `exec_read`, `files_read` and `packages_read`, `packages`, `cancel`, `site_clean`, `site_fact`, `shutdown`), the service behind them, and the Compute tab |
| `src/clio_relay/guard/` | Open and guarded sites: package review, read-only exec, spend questions |
| `src/clio_relay/adapters/base.py` | The adapter contract |
| `src/clio_relay/adapters/<name>/` | One adapter each: `ssh`, `tapis`, `globus`, `iri`, `sky`, `worker` |
| `src/clio_relay/adapters/registry.py` | Finds adapters through the `clio_relay.adapters` entry points |
| `src/clio_relay/jobs/` | Job specs, handles, operation records, the content store and the files rules |
| `src/clio_relay/sites/` | `sites.yaml` and which adapter serves each verb |
| `src/clio_relay/site/` | The cluster itself, once for every adapter that runs on a site account (`ssh` over ssh, the worker on the login node): schedulers, describe, batch and JARVIS rendering, job states, signals, the site work area, and cores sizing from the resource graph |
| `src/clio_relay/catalog/` | The sites and skills relay ships |
| `src/clio_relay/asks/`, `identity/` | Questions for the person, and sign-ins |
| `src/clio_relay/serve/` | The `serve` verb: services and port forwarding |
| `src/clio_relay/frp_visitor/` | Relay's own desktop frp visitor (stcp over tcp, websocket and wss), run as its own process by `serve` |
| `src/clio_relay/testing/conformance/` | The conformance kit every adapter passes |
| `src/clio_relay/testing/fixture_adapter.py` | A simulated site for relay's own tests; `tests/conftest.py` registers it, since it is not a shipped entry point |
| `tests/` | `contracts/`, `e2e/` and `smoke/`, as in the checks above; `fixtures/` holds the Docker fixture sites |
| `docs/` | The documentation people read; `docs/design/` holds the design record |

## Writing

- Docs are for people. Say what something does and how to use it; leave the
  history to `docs/design/relay-rework-ledger.md`.
- Headings are in sentence case.
- Nothing in core code names a particular cluster, agent or server. Sites,
  agents and transports are settings.

## Pull requests

Keep one change per pull request, say what it does and how you checked it,
and include the test that shows it works.
