# Changelog

## Unreleased

## 2.0.10 (2026-12-22)

### Fixed

- A finished run's outputs are found where JARVIS writes them, under the
  execution's `shared/` folder, as well as in `artifacts/`. `status` lists
  them, so a run's checks see its settings and results instead of reporting no
  outputs.
- A build or check job JARVIS has no measured time for is no longer planned at
  the partition's longest time and put to the person. Relay submits nothing and
  settles the operation `install_unsized`, naming what is unmeasured and what
  the job would hold, so the agent sizes it with `attributes.duration` (a
  projection times a margin) or asks the person. A sized job's approval says how
  it was sized.
- A check or build job JARVIS plans again after the person answers its questions
  is shown before it starts: relay plans it with those answers and asks again
  when it holds more node-hours than were approved.
- An operation that ends before the scheduler got any job of it (refused,
  declined or failed at submit) is not a job. Its card's outcome is
  `not_submitted` (or `declined`), so a client need not draw it as a failed
  job, and `describe(site=...)` no longer lists it. The call's result still
  carries relay's refusal for the agent.
- A run's or service's card is named as its ask named it ("Run Porosity"), not
  left unnamed, so a host's job list no longer falls back to the tool's name
  ("run").

## 2.0.9 (2026-12-22)

### Changed

- Work on a site is a JARVIS package run. Relay refuses sbatch scripts and bare
  executables with a sentence saying so. `packages new` adds a package to an
  existing repository, and `force` replaces only that package.
- Relay installs clio-jarvis `14b4cc2b`: Gray-Scott prints its completion line,
  multi-node runs flush through NFS, the VTK OSMesa context is probed, and the
  scaffold runs a script in the installed environment.
- A site reports its `python_version`, and an added package is compile-checked
  against it.
- A job's charge is priced again after its install stage.
- `describe` and `site_not_found` say a person adds sites on the Compute page.
- The `exec` text result says when a command ended past the login-node allowance.
- Credentials live in the CLIO vault. Tokens are stored securely under
  `<key>@<service>` keyring names, sign-in states are one set across
  providers, ALCF Sophia uses its own token identity, and the Argonne
  host-grant identity is retired. A site's `vault` verb manages its secrets,
  and a worker's frp link is encrypted.
- The Compute page is redesigned for clio-schemas 0.9.12. Its choice picker
  follows the workspace ChoiceOption shape, Test runs off the lock and can be
  stopped, a Worker site can be saved, and its text is localized.

### Added

- Run-records memory: the `runs_read` tool reads past runs, with a switch to
  turn it off.
- `files fetch` stages remote Globus, HTTPS and NDP data directly onto a site.
- An issuer message stream carries framed request, response and push messages
  over active relay links.

### Fixed

- A worker site starts again: `clio-relay worker site-serve` no longer fails at
  import on a cycle between the site shell and the vault.
- A client older than clio-schemas 0.9.12 can still stop a running Compute test:
  the fallback step list keeps its Stop button.
- The Compute choice picker fits the workspace kernel's ChoiceOption shape, so
  the page is no longer refused by A2UI validation.

## 2.0.8 (2026-12-13)

### Changed

- Relay installs jarvis-cd `ca160d4f` (pip unpacks beside the environment it fills). A package's `install_query` now accepts
  every valid Spack spec form, so a spec with virtual edge attributes such as
  `paraview@5.13.1 +mpi +adios2 +python ~qt ^[virtuals=gl] osmesa` no longer
  fails as `invalid_spec`.
- A JARVIS job's `native_state` is now the scheduler's own word (Slurm's `CD`
  once it ended, the queue's last word while it runs, null when the scheduler
  said nothing), never JARVIS's. JARVIS's execution state has its own field,
  `jarvis_state`, beside `exit_code`, on each `jobs` entry and on the
  operation's result. A check that ends needing a decision reads `native_state`
  `CD`, `jarvis_state` `failed` and `exit_code` 3.
- Relay installs jarvis-cd `9f03f04c`. Every ended scheduler job's
  `metadata.scheduler_end` now carries the scheduler's own `ended_at` (Slurm's
  `EndTime` from `scontrol`), so a job entry reads both its start and end on the
  scheduler's clock.
- Install approval now shows the exact job that will run. Relay plans the
  install job through the adapter's new `plan_install` before raising the ask,
  so the card carries the planned `JobSnapshot` (partition, nodes, cores, time
  limit and the sealed `psij-job.json`, with `phase=planned`). The approved plan
  stays on the card once the job is queued.
- JARVIS owns install sizing. Relay dropped its own core override and reads the
  check (one core, shared) and build (one whole node, exclusive) shape from
  JARVIS's `install_job`. Cards say Check or Build, and Dependency check or
  Build component, with cores and exclusivity. Caller `duration` and
  `queue_name` still flow through the shared scheduler sizing path, and install
  logs stay in the run folder, with `install_log` surfaced on failure.
- A compute check for an unchecked package now goes through the site spend
  gate, with a planned job card bound by `plan_sha256`, separately from the
  remembered package approval. The gate matches the placement JARVIS's route
  picks.
- Every job kind (check, build, pilot, run, serve) is priced through one shared
  path, `site/pricing.py`. A shared job is charged for the cores it claims, in
  core-hours and node fraction, unless the resource graph states per-node
  billing, which is reported with its provenance. `JobSnapshot` carries the
  shape (nodes, cores, exclusive) and a structured charge with a summary, and
  the spend ask quotes the same figure.
- Worker install jobs carry `job_id`, `time_limit_s`, `scheduler` and the plan
  details on their cards.
- A worker running different code now refuses with a plain sentence that says
  so.

### Fixed

- Queue polls no longer churn. Relay keeps the queue's absolute
  `estimated_start` and drops the volatile `starts_in_s` and `observed_at` at
  the origin, derives the queue-switch wait from it, and skips rewriting an
  unchanged operation record.

## 2.0.7 (2026-12-12)

### Changed

- Relay installs jarvis-cd `18f37afc`, which probes the chosen MPI build's own
  launch transport.
- `site_facts.PLAIN_REASONS` and the A2UI locales carry a plain localized
  sentence for `mpi_no_rdma_transport`, while the reason's structured evidence
  and `options` pass through untouched on check `warnings[]` and execution
  `metadata.site_facts`.

## 2.0.6 (2026-12-13)

### Changed

- A job card's `end.sentence` says only what ended and why, with JARVIS's
  record of it. Where the application's output is stays in the card's typed
  `end.output` alone, so a host need not cut it out of the words. The agent's
  reply keeps the files' paths; `result.end` holds both (`sentence` and
  `card_sentence`).

## 2.0.5 (2026-12-13)

### Changed

- Relay installs jarvis-cd `7f9de5bb`. Each `components.jsonl` line names its
  clock (the writing host); relay carries it through every time it shows
  from those lines.
- A job card names the clock of each time it shows. `clocks` labels
  `started_at` (the scheduler's, the compute node's from JARVIS's component
  record, or this computer's), `ended_at` and `bound_ended_at` (this
  computer's). Health and relay's own request times carry theirs too: "at T on
  this computer's clock".

### Fixed

- A failed job reaches the agent in the application's own words. Its logs
  show the start (4 KB) and the end (8 KB) of stdout and stderr, cut only by
  place, with the `files_read` call for the part between. The ending says
  where the whole files are, and JARVIS's record of the failure comes last,
  labelled as JARVIS's. The card's `end.output` holds the same windows.
- A cancel reply, a job describe and a step wait no longer repeat what was
  done to a held service at submit ("Ended the service â€¦ as this job was
  submitted"); only the submit reply says that.
- A package job's views come from its artifact stream as well as its step
  lines, so a package that names views only in its artifacts (Wing's
  `fields` and `initial`) shows them, with each artifact's state.

## 2.0.4 (2026-12-12)

### Changed

- Relay installs jarvis-cd `aaf97c0d`. JARVIS's record of a stop names whose
  clock each time is: the request's `requested_at` is `requested_on`'s
  (usually the login node), the termination's times are `received_on`'s (the
  job's node). `termination.request_seen` keeps the request's write and the
  job's sight of it both on the file server's clock, so a stop never reads as
  received before it was requested.
- A JARVIS request's time in an ending says its clock: "at ... on ares's
  clock".

### Fixed

- A scheduler's end state reads in words, never its code: "Slurm says the job
  completed" instead of "Slurm says CD", likewise "ran out of time", "was
  cancelled", "ran out of memory", and Slurm's reasons ("because of a nonzero
  exit code"). A failed application whose job script Slurm counts as
  completed says so: "Slurm counts the job's script, which ended normally;
  exit code 1 is the application's own." Slurm accounting's message and an
  install job's end read the same way.

## 2.0.3 (2026-12-11)

### Changed

- Relay installs jarvis-cd `d07f01e7`. A stop on request that ends the
  pipeline with exit 0 now commits `completed` again, as its docs say. Before,
  it fell through to `failed` with code 0, which the record refuses, so the
  job wrote exit 1 while Slurm said COMPLETED 0:0.
- A job that stops on request and whose application exits 0 reads "stopped on
  request, ended cleanly". The sentence also says the scheduler records a
  normal end (exit 0), not a cancel, so a COMPLETED in the scheduler's own
  tools agrees with the card. An application that exits nonzero after the stop
  reads "stopped on request", with its exit code. The operation's state stays
  `cancelled`.

### Fixed

- A held service's "up since" is the scheduler's start time. Before it was
  when relay created the operation. A job not started yet reads "submitted
  HH:MM UTC, not started yet".
- The job card's component follows the job's live state. JARVIS's at-submit
  lines ("waiting", "queued", no hosts) no longer show on a running job, and a
  cancel or stop card reads the job's state again before it is shown.
- What the person writes beside a decline reaches the agent on every card:
  run, serve, package review, cancel, stop, exec, files and site facts. The
  `declined` outcome carries it as `comment`, and the result text quotes it
  as "The person said: ...".

## 2.0.2 (2026-12-11)

### Changed

- Relay installs jarvis-cd `fc13d1be` on a site. JARVIS's own record of a stop
  now measures every time on one clock: "ended on its own, N s after the job
  saw the request" instead of a compute node's time set beside the login
  node's, and how late the job saw the request on the file server's clock.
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
- A download over a worker link can no longer hang. Each call to the worker has
  one deadline for the whole answer, not one per read, so an answer that
  trickles in ends at the deadline. Only that call's stream closes; the link
  and the calls beside it carry on. A chunk that misses its deadline is asked
  for again, up to three times, then the download refuses with `unreachable`
  and says how many bytes it kept. The same download called again resumes from
  its `.relay-part` while the site's file is unchanged, and its result carries
  `resumed_at`. A second download to the same target at once is refused. The
  `files` tool reports a transfer's progress about every five seconds. This is
  the same on every link: ssh, frp stcp and frp xtcp.
- A download from a worker site is checked against the site's own SHA-256 of
  the file (`verified: site`), as over ssh, instead of by its size alone. A
  worker from before this release still answers, checked by size.
- How a job ended no longer compares the clocks of different hosts. The compute
  node's clock can be minutes off the login node's and relay's, so "ended on
  its own by T" could name a time before the cancel was asked. Relay now reads
  the ending from the order of events and from times on one clock: a job relay
  cancelled reads "cancelled on request", says how long after the job saw the
  request it stopped, and gives both JARVIS's exit code and the application's
  when they differ. The wait for a stop is timed on relay's own clock.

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
