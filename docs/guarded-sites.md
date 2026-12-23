# Guarded sites

A site is either open or guarded. On an open site the agent runs what it likes:
a command, a script, a container. On a guarded site, such as a national lab
machine where your account is on the line, relay runs only JARVIS packages that
you have reviewed, lets `exec` only read, and asks before it spends your
allocation.

Mark a site guarded when you add it (guarded is the default):

```powershell
clio-relay site add polaris --adapter ssh --config '{ssh_profile: polaris}' --policy guarded --spend always
```

## What the agent can and cannot do

| The agent asks for | On a guarded site |
| --- | --- |
| `run` of a command or script | Refused with `policy_refused`. The refusal says how to go on: write or pick a JARVIS package and run that. Nothing is recorded or submitted. |
| `run` of a JARVIS package you have not reviewed | You get a review question first. Nothing is submitted until you say yes. |
| `run` of a package you reviewed | Runs, after the spend question if the site asks one. |
| `exec` of a read-only command (`squeue`, `ls`, `cat`, `module avail`, ...) | Runs. |
| `exec` of anything else (`rm`, `sh -c`, `scancel`, `jarvis ppl run`, ...) | Refused with `policy_refused` and the list of commands that are allowed. With a `plan`, you get a question first, and that exact command runs once after your yes. |
| A warm allocation, or any job relay holds live there | Held after the spend question; `exec` reaches its nodes with `srun --jobid=<job> --overlap <read-only command>`. |
| `files` list, stat, read, stage, or a write of a new file | Runs. |
| `files` delete, or a write that replaces a file (`overwrite` on a path that exists) | You get a question first. Nothing is deleted or replaced until you say yes. |

## Deleting and replacing files

`files delete` and a `files write` that would replace an existing file wait for
your yes, on every adapter. Writing a new file, inside the work directory or
anywhere else the site lets relay write, does not ask.

- Your yes covers one site, one path, and whether the delete is recursive. It is
  used once: by the delete, or by the last chunk of the upload it approved. The
  next delete or replace asks again.
- A chunked upload asks at its first chunk and goes through on the same yes to its
  last chunk; the chunks in between never ask.
- A client that can show a form asks you inside the call. Any other client gets
  `needs_approval` with the ask and its page; answer it there or with
  `clio-relay asks answer`, and the agent calls `files` again with the same
  arguments.
- If you say no, nothing is deleted or replaced, and the call returns a
  `declined` result (see [MCP tasks](mcp-tasks.md#when-the-person-declines)),
  not an error.

## Running a package

A package is one JARVIS package from a JARVIS repository, such as
`clio_jarvis.gray_scott` from clio-jarvis, or one the agent writes with the
JARVIS package skill. It runs from the site's JARVIS root, `<site home>/jarvis`
(see [operations](operations.md#the-sites-jarvis-root-and-its-packages)).
Setting the site up clones clio-jarvis into it. A package the agent wrote
reaches it with the `files` tool and one call:

- `files` copies the repository, laid out `<name>/<name>/<package>/pkg.py`,
  into your space on the site;
- `packages(op="add", site=..., path=<its path on the site>)` registers it in
  the root with `jarvis repo add` (`force: true` replaces one of that name)
  and lists the site's packages again;
- `packages_read(site=...)` lists the packages the root holds. It only reads,
  so a host that allows only reads can call it.

Adding runs no package, so it asks nobody; the review below is where a guarded
site's person decides. Relay lists the root on the site itself: each package
comes with its digest, its files with their hashes, sizes and executable bits,
the git URL and commit of a cloned repository, and the text of its `pkg.py` and
`contract.yaml`, which relay reads without running them. The digest covers the
package's own directory, the repository's shared `_*` modules and its
`pyproject.toml`, whose Python requirements relay installs only once a run is
approved, and the same
files give the same digest however they reached the site. Relay keeps the
listing per site.

An agent finds the packages with `describe(site=...)`. Each one comes with its
version, digest, summary, parameters (as a JSON Schema, read from the
package's `pkg.py` and `contract.yaml` without running them), outputs, and
whether this site has reviewed it. The agent then calls `run` with a package
instead of an executable, by name:

```json
{
  "site": "polaris",
  "spec": {
    "package": {
      "name": "clio_jarvis.gray_scott",
      "parameters": {"nprocs": 4}
    },
    "attributes": {"queue_name": "debug", "account": "myproject"}
  }
}
```

Relay pins the package's version and digest from the site's listing before
anything is checked, so the review below is of one exact package. A name the
site's root does not hold is refused with the packages it does hold.

Before anything is asked or submitted, relay checks the job's layout against
what JARVIS reports in `describe(site=...)` for its partition: the node
count, ranks per node times cores per rank against the CPUs per node, the
memory per node (up to 90% of a node's), and the walltime against the
partition's limit. A job that does not fit is refused with the limits, so the
agent can size it again. The agent can say why it chose the layout, with up
to four alternatives, in the run's `sizing`; the spend question then shows a
"Why" line and the alternatives.

A small site script computes each package's digest in the site's root again
and refuses one that changed since its review. Relay writes the pipeline, the package with its parameters, and
a `scheduler:` key with the site's scheduler and the job's nodes, processes
per node, walltime, partition and account. JARVIS then submits it with
`jarvis ppl submit`, so the job, its execution record and its hostfile are
JARVIS's own. On a host with no scheduler the scheduler is `local`, PSI/J's
local executor. Your own JARVIS configuration on the site is not touched.
This is the same on the local, worker, ssh and tapis adapters; the
globus, iri and sky adapters do not run packages, and relay says so before it
asks anything.

A package parameter whose value is the name of one of the run's inputs becomes
that input's absolute path on the site, so `{"stl": "body.stl"}` with an input
named `body.stl` reaches the package as `<job directory>/body.stl`. Neither you
nor the agent spell out where relay puts the job.

`cancel` of a package run first asks JARVIS to stop the execution
(`jarvis execution stop`), so the job runs its packages' own stop (`ppl stop`)
and exits; relay waits up to two minutes for it to end and release its nodes,
then cancels it (`jarvis execution cancel`) if it has not. When a package's
stop says how long its application needs to end cleanly, relay leaves the job
to JARVIS, which waits until that deadline (never past the job's own limit),
and the job's ending says how far it got and whether it wrote a final
checkpoint. JARVIS cancels at
once a job that has not started, or whose packages declare no stop of their
own. A package started as a service (such as pvserver) is stopped the same way.
A run with `pilot: true` is a short sizing run: its card says it ends when its
rate settles, so your yes to it covers the agent's cancel, which asks nothing
more. Any other run's cancel asks you once. On a guarded site that ask comes
even when the agent's host did not ask relay to confirm, whenever the job is
running and the site's spend rule asked for its submit: ending it gives no
node-hours back, so the ask says how long it has run, on how many nodes, and
the node-hours so far.

A run can name several packages as one pipeline, in order, under `packages`
instead of `package`. Each one is reviewed and pinned on its own, they share
one allocation, and the spend question lists which nodes each one gets from
its `host_slice` parameter.

When the site lacks software the packages need, relay asks you before it
installs anything, and the install runs as its own job before the run. When
the site's JARVIS root is not set up, `run` refuses and names the setup step:
`install(site=..., package={name: ...})`, which asks you, sets the root up and ends;
the agent then runs again. Nothing is submitted until you say yes. Nothing
is built on a site's login node: JARVIS refuses a build outside an allocation
(exit 4), and relay reports that as a refusal and never retries it.

While a package job runs, and after it ends, `describe(job=...)` shows the
latest step the package reported (`result.progress`) and its outputs, each
with its path on the site and, when the package declares one, its view
descriptor. Relay reads them from the job's JARVIS records with the site's
`files` verb, so this works the same on every adapter that has `files`.
Once two steps have been reported, `result.progress.data.pace` is the run's
measured pace from the times JARVIS recorded them: seconds per step (startup
left out), when the last step would land if the package gave a total, and how
that sits against the job's time limit. The task's status says it in words,
so an agent can see early that a run will not finish in time.

The site script exits with a clear code when something is wrong: 4 when JARVIS
refused to build outside an allocation, 64 for a package
name that is not `<repository>.<package>`, 65 when the package's digest in the
root does not match the reviewed one or it holds a symbolic link, 66 when the
root has no such package, and 69 when the site's JARVIS root is not set up.

## Reviewing a package

The first time a package runs on a guarded site, relay asks you to review it.
The question shows:

- the package's name and version;
- its digest in the site's JARVIS root;
- where it came from: the git repository and commit, or its directory on the
  site;
- every file, with its own hash, size and whether it is executable;
- the Python requirements its repository's `pyproject.toml` declares, which
  relay installs into the site's JARVIS only after your yes, before JARVIS
  checks the package;
- the parameters of this run.

You answer where you answer any relay question: in your MCP host if it can
ask you, on the approval page relay links, or with `clio-relay asks
answer`. A yes records the review for that site and that digest. The next run of
the same package needs no review. A changed file changes the digest, so an
edited package is a new package and is reviewed again. A review on one site
does not count on another.

Reviews are kept under relay's state directory, in `guard/reviews/<site>/`,
one file per package name, version and digest, each naming the question it came
from. Deleting a file withdraws that review: the next run of the package asks
again. Relay records a yes only while the run that asked is still waiting to
be submitted, so an old answer never brings a deleted review back.

Relay checks the review again just before it submits, so a package can never
run without one, even if something changes between the question and the
submission.

## Read-only exec

`exec` on a guarded site takes an argument list, never a shell string, and runs
only commands that read:

- files: `ls`, `cat`, `head`, `tail`, `grep`, `wc`, `stat`, `du`, `df`,
  `find` (without `-exec`, `-delete` and other actions), `sha256sum`;
- the scheduler: every scheduler's read-only queries, from one table
  (`SCHEDULER_READS` in `guard/execlist.py`). Slurm: `squeue`, `sinfo`,
  `sacct`, `sstat`, `sprio`, `sshare`, `scontrol` queries (`show`,
  `listpids`, `listjobs`, `liststeps`, `ping`, `version`), `sacctmgr show`.
  PBS: `qstat`, `tracejob`, `pbs_rstat`, `pbsnodes` (without the options that
  change a node). LSF: `bjobs`, `bhist`, `bacct`, `bpeek`, `bhosts`,
  `bqueues`, `busers`, `lshosts`, `lsload`. Flux: `flux jobs`, `flux job
  info|eventlog|status|last|id`, `flux resource list|status|info`, `flux queue
  list|status`, `flux overlay status`, `flux pstree`, `flux uptime`;
- the machine: `hostname`, `uname`, `nproc`, `whoami`, `id`, and a node's own
  state: `lscpu`, `free`, `uptime`, `numastat`, `numactl -H|-s`, `ip
  addr|link|route|neigh [show]`, `ss` (without `-K`, which closes sockets,
  or `-D`, which writes a file), and `cat` of `/proc` and `/sys`. Inside a
  job, `srun --jobid=<job> --overlap` runs any of these on the job's nodes;
- modules and quotas: `module avail`, `module list`, `module spider`, ...,
  `quota`, `lfs quota`;
- JARVIS reads: `jarvis ppl list`, `ppl status`, `repo list`, `pkg readme`,
  and the like, and the site record reads in exactly these shapes:
  `jarvis sched info +json`, `jarvis rg facts show +json`, `jarvis rg skill
  list +json` and `jarvis rg skill show <name> +json`. On an ssh site a bare
  `jarvis` is relay's JARVIS with the site's record;
- Spack queries: `spack find`, `spack info`, `spack spec` (see Spack on a
  guarded site, below). On an ssh site a bare `spack` is relay's Spack
  (`facts.jarvis.spack_root`) once relay has prepared it.

A program must be named bare, so that a file called `/tmp/x/ls` cannot pass as
`ls`. Add a site's own read-only tools in `guard.yaml` (below).

The `exec_read` tool runs this same list on every site, open or guarded, and
refuses anything else with `policy_refused` and the next step `exec`. It never
asks, and its annotations say it only reads, so a client can let an agent call
it without a question, even in a planning mode. Use `exec` for anything that
changes the site.

## The spend question

Each site's `spend.ask` decides when relay asks before it submits:

- `always`: every job asks;
- `never`: no job asks;
- a number: a job asks when it may use more than that many node-hours.

A new site asks before every job unless you choose otherwise. Set it per site
under Spending on the Compute page (Ask every time, Ask above N node-hours or
Always allow), with `clio-relay site add --spend`, or in `sites.yaml`. The
Compute page's defaults row, or `clio-relay site defaults --spend`, sets what
new sites start with. A site where your allocation is unlimited can be set to
Always allow.

The question shows the nodes, the ranks per node, the cores per rank and
whether the job takes whole nodes (exclusive), the walltime, the most the
job may use in node-hours, the queue and the account. A whole-node job also
says what each node holds, in physical cores and the threads the scheduler
counts as CPUs ("1 whole node of 20 cores (40 threads)"), and the card's
charge carries both as `cores_per_node` and `threads_per_node`.

The card's charge lists the requested workload separately: `ranks` counts
processes, `ranks_per_node` gives the number per node and `threads_per_rank`
counts physical cores requested per process, not hardware threads or measured use. For a
pipeline, `steps` lists each package's node slice and process layout in launch
order. Unknown counts stay `null` rather than being inferred from node capacity.

For a package job the question shows JARVIS's own plan, made and sealed
before the question is asked: the Slurm
CPUs per rank (cores per rank times the resource graph's threads per core, or
a typed unknown with its reason), the plan's directives and packages, what
the sealed job asks the scheduler for as written in its sealed text, that
text's sha256 and the plan's sha256. On a PSI/J site the sealed text is the
job description JARVIS hands PSI/J (node count, processes per node, cores per
process, exclusive use, queue, duration and Slurm options); PSI/J writes the
`#SBATCH` script from it at submit. The yes submits that plan and no other:
relay submits exactly the `plan_sha256` the question showed. The software is
settled first (JARVIS's check, any install question or approval, and a check
job when the site has no record), then JARVIS plans and seals, then relay asks.
If anything changes the plan after the yes, even input the question does not
show, relay asks again with a new question that says what changed.
It is the same question a host that leaves its confirm to relay gets as the
job's card: relay has one approval, not a second, lighter one. A site you must
sign in to first asks the sign-in first, and the question comes after it, once
JARVIS can plan the job. While the job waits for the answer, `describe` of the
job shows the sealed plan (`sealed_plan`), its `plan_sha256`, the sealed text
(`script`, with `script_kind`) and its `script_sha256`, and `slurm_cpus`.
Once the job is submitted, `describe` also shows the batch script PSI/J wrote,
read back from the site, with its path and sha256 (`batch_script`). Relay never sets a walltime itself. A package job takes
its walltime, queue and process layout from its contract's `resources`, read
with the run's parameters (an omitted parameter takes its default), wherever
the job leaves them unset; the site's defaults fill what is still open. A job
with no walltime has an unknown cost: it always asks (unless the site is
`never`), and the question says the scheduler's default limit applies. On a
cloud site the adapter gives its own price, in US dollars.

A no submits nothing. A question nobody answers leaves the operation waiting,
with nothing submitted, until someone answers it. An approval covers exactly
the job you saw: a changed job needs a new approval.

## Plain and typed questions

A host may answer a plain yes/no for you once you have allowed the call that
raised it, and show its text as a note. So relay's plain questions (one yes/no
field) say nothing you have not already seen in the call's arguments: the
`exec` plan's command and a file delete or replace are plain. Anything that adds
a fact or a choice of relay's or JARVIS's, such as a cost, a package review, a
JARVIS install question or decision, or what `site clean` deletes and keeps, is
a typed question: a titled choice (`approve` or `decline`) or JARVIS's options.
A host still shows those to you.

## Services still running when a new job starts

A service keeps its nodes while it is up, including a viewer kept up after its
program finished so you can review the results. When a run or another service
is opened on a site where one of relay's services still runs, relay asks once,
with the job's other questions: end those services when this job is submitted,
or keep them running. It names each one, what it runs and how many nodes it
holds. Relay never ends one on its own: keep them, a no, or no answer leaves
them running. If you choose to end them, they are cancelled when the new job is
submitted, not before, so you keep the review until then.

## Warm allocations

When the agent needs a few quick checks on compute nodes, it can ask for a
warm allocation instead of queuing a job for each:

```json
{"site": "polaris", "spec": {"executable": "clio-relay-warm", "resources": {"node_count": 1}, "attributes": {"queue_name": "debug"}}}
```

It goes through the spend question like any job. Relay then holds the
allocation, and `exec` reaches it with
`srun --jobid=<job id> --overlap <command>`, where the command must itself be
read-only on a guarded site. The same works for any job relay holds live on
that site, a run or a served view as much as a warm allocation, so the agent
can read a slow job's own nodes (`-w <node>`) while it runs. Only allocations
relay holds on that site are reachable this way, and a refusal names the ones
it holds.

A warm allocation releases itself once ten minutes have passed since anything
last ran in it, counted from the end of the last command. That is an idle
timer on an allocation, not a limit on anything running: while a step runs in
the allocation it stays, and the holder never stops a running step. Cancel it
sooner with `run` and `cancel`.

## Settings

`guard.yaml` in relay's configuration directory holds per-site settings. It is
optional and read on every check, so an edit takes effect at once.

```yaml
sites:
  polaris:
    jarvis: ~/venvs/jarvis/bin/jarvis   # the jarvis command on the site
    read_only: [myquota]                # more read-only programs, by exact name
    spack: [.clio-relay/spack/bin/spack] # Spacks whose find, info and spec exec runs
    warm_idle_s: 600                    # idle seconds before a warm allocation is released
```

## Spack on a guarded site

`exec` runs Spack's read-only queries, `spack find`, `spack info` and
`spack spec`, with a bare `spack` or one listed under `spack` in `guard.yaml`
(by default the CLIO Spack, `.clio-relay/spack/bin/spack` from the home
directory). An `env SPACK_DISABLE_LOCAL_CONFIG=1` in front is allowed. On an
ssh site a bare `spack` runs relay's Spack, `facts.jarvis.spack_root`, when
relay has prepared it there, and otherwise the `spack` the person's login
shell finds; so name it bare, even where the site's `PATH` has no Spack.
Options that name another configuration or environment (`-C`, `-e`, `-D`) are
refused: a configuration there could add a package repository, and `spack
info` loads a repository's package code. A Spack query runs at the lowest
priority on the login node, under a CPU quota and a memory cap.

A command that is not read-only, such as preparing the CLIO Spack checkout,
runs only as an approved plan. The tool sends the exact argument list with a
`plan`:

```json
{"site": "polaris", "command": ["bash", "-c", "...", "..."], "plan": {"kind": "spack", "summary": "Prepare the CLIO Spack 0.23.1 at ~/.clio-relay/spack"}}
```

Relay asks you once, showing the summary and the command, bound to the site,
the plan's kind and the digest of the argument list. A plan whose command
submits a scheduler job sets `"submits": true`, and the question then says it
submits a job from the login node rather than running the work there. Until you answer, the call
returns `needs_approval` with the ask. After a yes, the same call runs that
argument list once, at low priority, for at most 900 s; the next run asks
again. A changed argument list is a new question. No shell string is ever
accepted on its own.

CLIO's Spack configuration lives in the checkout's site scope,
`<site home>/spack/etc/spack`, which `jarvis spack prepare` writes.

## A limitation

On a relay that runs over stdio on your own machine, the approval page is on
`127.0.0.1`. An agent with a shell on that same machine could reach it. Use
guarded sites from an MCP host that asks you directly, or from a relay served
over HTTPS, where the page needs your operator credential.
