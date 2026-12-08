# Changelog

## Unreleased

### Changed

- Relay no longer depends on `clio-schemas`. Nothing imported it; the A2UI it
  sends is plain JSON.
- `plugin/` keeps only the A2UI catalog relay owns (`ai.iowarp.clio/`). The
  plugin's manifest, launch, skills and server project live only in the CLIO
  agent marketplace, so relay no longer carries stale copies of them.

### Fixed

- Adding a catalog site over ssh fills in the person's own ssh host the same
  way every time when several aliases in `~/.ssh/config` reach its address:
  CLIO's saved hosts first, then an alias named for the site, then one ssh
  reaches directly over one behind a `ProxyCommand`, then file order. Before,
  the first match won, so Ares filled in `ares_vpn`, whose proxy program did
  not run on that computer, instead of the plain `ares`.
- When relay can't reach a site, what it says about an operation there is last
  known, never current. describe, the task's status line, the job card's health
  and the wait message say "was running when relay last saw it at T", give
  the plain reason relay can't reach the site now and since when, and say that
  the state, progress and endpoint are last known. The structured view carries
  a `last_known` block (`seen_at`, `unseen_since`, `reason`, `why`). The words
  are the same on every adapter and transport.
- The Compute page no longer shows a site's stored state as current while its
  live read is still running: it shows "Checking. Last known: ready, as relay
  saw it at T". A site read that hangs ends after 90 s as unavailable instead
  of holding the page.
- An ssh call never puts its script on the command line, so a long `exec` or
  packages read no longer fails with "The command line is too long". A short
  reader takes the script from standard input ahead of the command's own input,
  on the system `ssh` and on relay's held connection alike. A script cut short
  in transit still runs nothing.
- An ssh failure quotes the last few lines ssh or its launcher printed, without
  OpenSSH's notices, so a failed `ProxyCommand` shows its cause. A call that
  never started (the connection never opened, or its launcher failed) says that
  nothing ran, with the new cause `not_started`, instead of "lost during ... may
  have run in part".

## 2.0.1 (2026-12-08)

### What an agent can do through relay

- See a service's link drop the moment it happens. A live service's job card
  carries `link` (`up`, `reconnecting`, `down` or `starting`, with `since`),
  and relay announces the job's resource when it changes, for ssh, stcp and
  xtcp alike. A drop of the desktop's own hop reads `reconnecting`.
- Keep a view in its tab across a drop. The desktop port does not change, and
  docs/mcp-tasks.md says how a viewer shows it stale and connects again in
  place.

### Fixed

- The ssh forwarder connects again by itself when its ssh connection drops,
  keeping its desktop ports bound, instead of ending the forward.

## 2.0.0

Relay 2.0 is a rewrite. It is a standard MCP server that any agent can use,
and a command line for people. Sites replace 1.x's clusters, and adapters
replace its fixed desktop, worker and relay-host roles.

### What an agent can do through relay

- Work on any site through the same verbs: `describe`, `run`, `exec`,
  `files` and `serve`, plus `install`, `cancel` and `packages`. Read-only
  variants (`exec_read`, `files_read`, `packages_read`) let a client allow
  reads without allowing changes.
- Reach a site its own way: this machine, ssh (with or without a batch
  scheduler), a relay worker on the cluster behind a rendezvous host (frp
  `stcp`, or a direct `xtcp` path that falls back to `stcp`), Tapis, Globus
  Compute, the IRI Facility API, or SkyPilot. One link factory picks and
  holds the link.
- Run and follow jobs as MCP tasks: progress, leave and come back, and answer
  a site's questions (a one-time code, a sign-in, a spend approval) inside the
  task. Clients without tasks follow an operation id with `describe`.
- Install and run JARVIS packages. Relay sets up a site's JARVIS root
  (jarvis-cd and clio-jarvis at a pinned version), plans each run, and shows
  the sealed plan before anything spends an allocation. A yes submits exactly
  that plan.
- Size runs from the site's own facts. `describe` reads the scheduler's
  partitions and the site's resource graph through one shared path, and
  `site_fact` records a fact the person confirms about a node.
- Move files the same way on every site, with resumable chunks for large ones.
- Start a long-running service and forward its ports with `clio-relay connect`.
- Follow a job's checkpoints, health, logs and end in typed fields on its
  card, and cancel a job or stop a service cleanly.

### For people

- Sites live in `sites.yaml`. Add one from the catalog
  (`clio-relay site add-from-catalog`) or describe your own.
- Guarded sites run only reviewed packages and ask before they spend an
  allocation. One review in flight per package and site.
- `clio-relay asks` lists and answers what a site asks, from a terminal.
- CLIO's Compute page manages sites, sign-ins and defaults through relay's
  A2UI surface, in English, Greek, Spanish and Japanese.

### For adapter authors

- An adapter is one Python class in your own package, registered by an entry
  point. The adapter template and conformance kit prove it works without
  changing relay. See [adding a machine or an adapter](docs/adding-an-adapter.md).

### Removed

- The 1.x commands and roles: `cluster`, `session`, `remote-mcp`, the
  filesystem queue and `clio-core` boundary, gateway sessions, the release
  gate and the bootstrap scripts. Re-add each 1.x cluster as a site.

## 1.6.8

The last 1.x release. See its tag for details.
