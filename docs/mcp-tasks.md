# MCP tasks

Relay is a standard MCP server. `run`, `install` and `serve` can take a long time, so they
support the `io.modelcontextprotocol/tasks` extension of MCP protocol
`2026-07-28`. Task support is optional: a client that does not opt in still
gets everything, through an operation id it follows with `describe`.

## with tasks

A client that declares the tasks extension and calls `run`, `install` or `serve` gets a
task back as soon as relay has accepted the work. The task id is relay's
operation id, so the same work can be followed through either.

| Task status | When |
| --- | --- |
| `working` | The job is queued or running, or the service is starting |
| `input_required` | The site asked something and is waiting for an answer |
| `completed` | The job reached a final state, whether it succeeded or failed, the service is ready, or the person declined (see below) |
| `cancelled` | The work was cancelled |

`tasks/get` returns the status and a status message that carries the latest
progress, such as the step a simulation reached or the endpoint a service is
listening on. Relay suggests polling every two seconds and keeps a task for
seven days. When the work is done, `tasks/get` carries the final tool result:
the exit code, the outputs with their view descriptors, and the provenance.

A `serve` task completes as soon as the service is ready: JARVIS reports the
service running and relay's forward answers. A client that polls is woken by a
status change, not by a new status message, so the ready service is the task's
result: the operation `running`, `result.endpoint` with each port's `address`,
and `result.ready_at`. A poll does not wait behind relay's own look at the
site: while relay brings the service up, it answers with the latest state it
saw, so the task completes within seconds of the service being ready, not a
whole check later. The service keeps running after that, until
`cancel(operation=<task id>)`, `serve(stop=<task id>)`, `tasks/cancel` or its
job's end. Relay keeps watching it after the task ends, so the record and its
card reach the job's end without anyone asking (see the job card below);
`describe(job=<task id>)` and `serve(service=<task id>)` follow it. Questions
relay asks after the service is ready reach the person through relay's page and
`clio-relay asks`, not as `input_required` on the finished task.

A service relay cannot bring to this desktop also completes the task, at once,
rather than retrying: the tool result is an error with `result.service_error`,
a typed reason and a message. `host_key_unverified` means relay could not
verify the compute node's ssh host key (it reads the node's keys from the
login node and checks them again once); `unreachable` means the node refused
the forward, for example because the job's allocation ended. The job's own end
then ends the operation as usual. Relay never reports a port as forwarded
before its own forward holds it.

### answering questions

Some sites ask for something before they continue: a one-time code, a sign-in,
or approval to spend an allocation. The task then turns `input_required`, and
`tasks/get` lists each question under `input_requests`, keyed by its ask id, as
a form or URL elicitation. Answer with `tasks/update`, giving
`input_responses` with the same keys. The task returns to `working` once every
question is answered.

### what a question says

A question's message is the whole question, then what it rests on: the
commands, log paths and evidence behind it. Each question also carries those
facts typed in its `_meta`, under `io.iowarp.clio-relay/ask` keyed by ask id as
`{detail, evidence}`, and a choice's options under `io.iowarp.clio-relay/choice`.
A client that shows the typed facts itself, behind a disclosure say, declares
the client extension `io.iowarp.clio-relay/ask` (or `io.iowarp.clio-relay/choice`).
On a `2026-07-28` connection the declaration is in each request's `_meta`, on an
older one in the client's `extensions` or `experimental` capabilities. Such a
client gets the question sentence alone as the message.

### cancelling

`tasks/cancel` cancels the operation on its site. A job is cancelled through
its scheduler, and a service is stopped.

## without tasks

A client without the tasks extension calls the same tools:

- `run` waits up to `wait_s` seconds (20 by default, at most 300). If the job
  is done by then, the call returns its result. Otherwise it returns the
  operation, with its id in the result's `_meta` under
  `ai.iowarp.relay/operation`.
- `describe(job=<operation id>)` observes the operation at any later time,
  from the same client or another one.
- `run(cancel=<operation id>)` cancels it, as does `cancel(operation=<operation
  id>)`, the tool a host can name as a cancel.
- `run(resume=<operation id>)` continues an operation that was waiting for a
  person, once the question is answered.
- `serve` waits up to `wait_s` for the service to be ready and returns how to
  reach it. `serve(service=<operation id>)` observes it and
  `serve(stop=<operation id>)` or `cancel(operation=<operation id>)` stops it.

Questions reach the person in the best way the connection allows. On a
`2026-07-28` connection they are input requests on the tool call. On an older
connection whose client supports elicitation, relay elicits. Otherwise the
call returns a typed refusal that names the ask and the page where it can be
answered, and `clio-relay asks` answers it from a terminal.

## tools that confirm themselves

`run`, `serve`, `exec`, `cancel`, `site_clean` and `site_fact` confirm their own side effects. Each
declares it in its tool `_meta` as `io.iowarp/confirm: {"version": 1}`. A host
can then skip its own permission prompt for such a call and say so in the
request's `params._meta` with `io.iowarp/confirm: "server"`. For that call
relay asks the person exactly once, with a typed form:

- `approve`, a choice of approve or decline, and, when another of relay's
  services still runs on the site, `running_services` (keep or end them when
  the job is submitted);
- approval to spend an allocation and a package review fold into the same form;
  a sign-in stays its own ask, since it is a page, not a choice;
- `cancel`, `run(cancel=...)` and `serve(stop=...)` get a form of their own,
  except the cancel of a pilot, a run's or a served job's with `pilot: true`:
  its card said it ends when
  its rate settles, so that yes covers the end and the cancel settles
  `not_needed`. A guarded site's ask before ending a running job skips a
  pilot the same way. `exec` asks for that command on a site with no guard.
  `exec_read` never asks.
- `site_clean` always asks, flagged or not, naming what goes and what stays.
- `site_fact` always asks, flagged or not, showing the proposed node fact and
  its evidence verbatim; while one such ask is open, the same proposal waits
  on it rather than asking again.

A declined form stops the job before anything is submitted. A client
without form elicitation gets a `needs_approval` refusal and nothing runs.
When a flagged call only observes, or acts on answers given earlier, its
result's `_meta` carries `io.iowarp/confirm: "not_needed"`, so the host knows
no form was due.

### when the person declines

A decline is the person's answer, not an error. Every call whose question the
person declines, in any of the ways above, returns a result that is not an
error, with `structuredContent.declined`:

| Field | What it is |
| --- | --- |
| `operation_id` | The operation the question belonged to, or null for a call that has none (`exec`, `files`, `site_clean`, `site_fact`) |
| `ask_id` | The question the person declined |
| `question` | The question, as one sentence |
| `not_done` | What relay therefore did not do, such as "Relay submitted nothing, so the job did not run." |
| `use_operation_id` | Only when the person chose a live operation of the same job instead of starting another (see below): that operation |
| `comment` | Only when the person wrote something beside the decline, such as "Hold the 4 and 8 node peers.": their words. The result text quotes it as "The person said: ..." |

An operation the person declined keeps the state `cancelled`, with `error`
null, and its job card's outcome is `declined`. Its task completes rather than
being cancelled, and the status message says what was declined.

### the same job already live

Relay does not fold a repeated submit into a live one by itself, and a client
passes no key for it. When a run or service hashes the same as one of the
site's that is submitted and not ended, the job's approval (its card, or the
approval relay asks for it) carries the typed fact
`io.iowarp.clio-relay/same_run` in `_meta` (`operation_id`, `state`, `job_id`,
`created_at`, `resource`) and a `same_run` choice: "use the live one"
(recommended) or "start another". Using it ends the new operation as declined,
with `use_operation_id` naming the live one; starting another submits it. A job
that asks the person nothing is submitted as before.

### the caller's own running services

Several callers can use one site on one account at once: two conversations of
one host, say. Each operation records the caller that opened it. A client names
its caller in a `tools/call` request's `_meta` under `io.iowarp.clio-relay/caller`,
a stable string of up to 200 characters (a conversation id, say), so the caller
stays the same across reconnects and relay restarts. A client that names none
is one caller per relay process.

When a run or service is opened while services run on its site, its approval
(or an ask of its own) offers to end only the services its own caller opened,
with a `running_services` choice: "end them when this job is submitted" or
"keep them running" (recommended). Another caller's running services are named
in the text as that caller's, never offered and never ended from here; when
only those run, nothing is asked.

## the job card

Each job also travels as one typed snapshot under `io.iowarp.clio-relay/job`: its
site, scheduler, phase (`planned`, `submitted`, `queued`, `running`, `ended`),
outcome, partition, account, wall time, and its components with their node
counts and state. A host can draw it as the job's card. Its `label` is the
job's name in the words its ask used: a run's "Run" and what it runs, a
service's "Serve" and what it serves (the executable, else the packages by their
contract titles). An install job's `label` names what it installs: "Install"
and, once JARVIS's check reports, the spec of each package it builds (a Spack
spec's root, such as `lammps@20240829.1`), else the packages the install names.
Relay sends the whole
snapshot each time, and `revision` rises with each change, so a host keeps the
newest one per `operation_id`. The text of every message stays as it is, so a
host that ignores the snapshot loses nothing.

### a service's link

A live service's card carries `link`: whether its desktop port reaches the
service now, the same record as its endpoint's `link`. `state` is `up`,
`reconnecting` (the desktop's own hop, its session with the rendezvous host or
its ssh connection, dropped, and relay is connecting again on the same desktop
port), `down` (a connection cannot reach the site's end; `event` says since when
and in the link's own words) or `starting`, and `since` is when that state
began. Relay writes it the moment the forward sees the change and announces
`relay://jobs/{operation_id}`, so the person and the agent see a drop at once,
not at the next look. A service's `link` also carries `endpoint_note`, its
endpoint's own line, `rebinds`, how many times relay bound its desktop port
again, and `relaunches`, how many times its program was started again.

Every other live job's card carries the link that carries relay's calls to its
site, as of relay's last look at the job (every 30 s while it runs): the same
keys, with `endpoint_note`, `rebinds` and `relaunches` null. A failed look records the link as
it stands then; when relay has let the link go, the last one shows `down` from
that look, so the card never keeps an `up` an earlier look saw. A site
with no held link (ssh opens a connection per call) and an ended job have a
null `link`.

A viewer follows that resource and keeps its tab:

- On `reconnecting` or `down`, it marks the view stale and says so, keeping the
  last frame.
- When `state` is `up` again with a newer `since`, it connects its existing tab
  to the same desktop port again. The port does not change across a drop.
- Its own connection can also close while the card stays `up`, when the site's
  end dropped (the site's hop to the rendezvous host) or the service restarted.
  It connects again in place on the same port, retrying for a short while,
  rather than opening a new tab.

Relay does not keep a dropped connection itself open. A service that exits when
its client goes, as ParaView's `pvserver` does, is started again by its job on
the same port, and the viewer's reconnect reaches it there. Any served program
that exits or crashes once it has been ready is started again the same way,
within the job's own allocation; the card's `relaunches` counts it and
`endpoint_note` says so. A program that exits before it is ever ready, or three
times in a row within a minute of starting, ends the service.

Once the job has ended, `end` says how, from facts rather than log text:
`how` is `stopped` (a request ended it), `time_limit` (the scheduler says it
ran out of time), `cancelled` (the scheduler cancelled it with no request on
record), `failed` or `completed`; `headline` says that in words, and
`sentence` passes through what the scheduler and JARVIS said. The scheduler's
own end state decides first (Slurm's `TO`, for example), then relay's record
that it asked the job to end and JARVIS's record of a stop or cancel request
and the termination it saw. The operation's `result.end` keeps the facts that
decided it (`requested`, `scheduler`, `jarvis`, `exit_code`). The operation's
state follows `how`: `stopped` and `cancelled` end it `cancelled`, even when
the job exits 0 after the request; `time_limit` and `failed` end it `failed`;
`completed` ends it `completed`. The state's history notes the sentence.

A requested stop counts as `stopped` only when it was clean. When JARVIS's
`ppl stop` timed out or failed, or the job was cancelled before JARVIS
recorded the stop's end at all (relay's cancel had to cut it short), `how` is
`failed`, `headline` is "did not stop cleanly", `result.end.stop_fault` says
why, and the sentence leads with it: for example "JARVIS's ppl stop did not
finish within 60 s (exit 124)". It also says how late the job saw the stop
request when that took 10 s or more, and which packages' `stop()` had
finished, so an agent sees the cause rather than a stop that reads clean.

A clean stop whose application exits 0 reads "stopped on request, ended
cleanly". The application ended itself, so the scheduler records a normal end
(Slurm's COMPLETED, exit 0), and the sentence says so: a person who checks the
scheduler's own tools sees the same end the card describes. When the
application exits nonzero after the stop, the headline is "stopped on
request" and `result.end.application_exit_code` gives its code.

When a pipeline step fails, JARVIS's own records say so: the step's progress
record (state `failed`, in its words, such as "semba_apps.fdtd exited with
status 78") and the execution's `outcomes.application.failed_package`. While
the job still holds its nodes and JARVIS stops the pipeline, the operation's
message says the step failed, in those words, in place of what it was
waiting for (a service's ports, say), and `result.failed_step` holds
`package` and `said`. Once the job ends, a failed end's `sentence` says the
step failed, then where the application's whole stdout and stderr files are,
then JARVIS's record labelled as JARVIS's ("JARVIS's record of it: Pipeline
startup failed at package 'fdtd'…"); `end.failed_step` keeps it. A failure is
read in the application's own words, by position alone, never by a pattern:
`end.output` holds each stream's `path`, `size`, `head` (its first 4 KB, to
`head_to`) and `text` (its last 8 KB, `from` on), or the whole file up to
12 KB, and the result text shows both ends and the `files_read` call for the
bytes between. The card's `end.sentence` says only what ended and why, with
JARVIS's record; where the output is lives only in its typed `end.output`, so a
host never cuts it out of the words. The operation's `result.end` keeps both:
`sentence`, the agent's, with the files' paths, and `card_sentence`, the
card's. Runs and services, on every adapter and transport, read it the same
way.

The card's times come from different clocks: the scheduler's start, a compute
node's lines (JARVIS's `clock` on each `components.jsonl` line), or relay's own
look on this computer. These can be seconds or minutes apart, so `clocks`
names the clock of each time the card has (`started_at`, `ended_at`,
`bound_ended_at`): `clock` is `scheduler`, `compute_node` or `here`, `label`
says it in words, and `host` names a compute node. `health.clock` does the same
for the health's `since`, and relay's own request times in a sentence read "on
this computer's clock".

An operation that ended before the scheduler got any job of it (relay refused
it, the person declined it, or its submit failed) is not a job. Its card's
`outcome` is `not_submitted` (`declined` when the person declined), with no
`job_id` and no `jobs`, and `describe(site=...)` does not list it, so a host
draws no failed job and no job row for it. The call's result says why, in
relay's own words.

An operation can submit several scheduler jobs: JARVIS's check job, then a
build job, then its own run or service. The card's `job_id` names the one it
follows now, and `jobs` lists every one it submitted, oldest first, so a check
that ended stays on the card after the operation moves on to its next phase.
Each entry has `job_id`, `kind` (`check`, `install`, `run` or `service`),
`label`, `phase`, `outcome` (`succeeded`, `needs_decision`, `failed` or
`cancelled` once it ended), `exit_code`, `jarvis_state`, `native_state`,
`submitted_at`, `started_at`, `ended_at` with their `clocks`, the install `log`,
and `current` for the one `job_id` names. `native_state` is the scheduler's own
word for the job: once it ended, what the scheduler said at its end (Slurm's
`CD`); while it runs, what the queue last said (PSI/J's `QUEUED` or `ACTIVE`);
null when the scheduler said nothing. It is never JARVIS's word. `jarvis_state`
is JARVIS's own execution state, beside `exit_code`. A check that ended needing
a decision (JARVIS's exit 3) did its job: its outcome is `needs_decision`, its
record's `state` is `completed`, `jarvis_state` is `failed` with `exit_code` 3,
and `native_state` is what Slurm said (`CD`). An operation's result carries the
same two fields for its own job. An entry's
`started_at` and `ended_at` are always on one clock, so their difference is the
job's duration: the scheduler's when the site recorded both, else this
computer's for both (when relay first saw the job running, and when it saw it
end). The operation record keeps the check and install
jobs in its `jobs` list; relay appends each one when it submits it and changes
it only with what it sees of that job.

What relay did with the caller's other running services when a job was
submitted (ended or kept them, as the person chose) is said once, in the
submit's reply; a later describe, wait or cancel of that job does not repeat
it.

On a guarded site, the ask for a command that submits a job carries a card
too, before any operation exists: `kind` is `exec_plan`, `operation_id` and
`resource` are empty, and `argv_sha256` binds it to the command. For the
resource graph's collect command that `describe` offered, its components are
the packages of the pipeline relay offered, producer first; for any other
command, the card is the plan as one component.

For a package job, the card is JARVIS's own plan of the job
(`jarvis ppl submit +plan`), made before anything is submitted: the
directives, each package with its nodes, ranks and node range, the couplings
between packages, and the text JARVIS submits: on a PSI/J site, the job
description JARVIS hands PSI/J, from which PSI/J writes the batch script at
submit. Its `source` is `jarvis`. The card's text quotes what that sealed text
asks the scheduler for and gives its sha256 and the plan's. The site's spend
question, for a host that keeps its own confirm, is this same approval with
this same plan: relay has one approval path, and every yes is bound to the plan
it showed. While it waits, `describe(job=...)` returns the sealed plan
(`sealed_plan`), `plan_sha256`, the sealed text (`script`, with `script_kind`
`job_description` or `batch_script`) and `script_sha256`. Once the job is
submitted, it also returns the batch script PSI/J actually wrote, read back
from the site (`batch_script`: `path`, `sha256`, `text`). The yes is
bound to that plan: relay submits with its `plan_sha256`, and if the job JARVIS
would submit has changed since (an edited pipeline, a new wall time), JARVIS
refuses and relay shows the new plan as a second card rather than submitting
what the person did not see. That card opens with what changed: each directive
with its old and new value, each component's changed field, new couplings or
notes, and the batch script's changed lines. The yes submits exactly the
`plan_sha256` on its card. JARVIS checks the job's software before it plans
the card: an install, an install choice or a check job comes first, so the
environment the check fills in is already in the plan the yes seals. Any change
after the yes is a new card, even one only in the input JARVIS seals and the
card does not show; that card says so in plain words, with both input digests.
A submit whose answer relay lost (the link to the site timed out or dropped
while it submitted) is not failed: the task stays `working` and says so, and
relay looks for the job by its operation. It follows a job it finds, and
submits again only after a grace in which none appeared; the site keeps one job
per operation. A cancel meanwhile reaches the job that submit started.
While the job runs, each
component's state comes
from JARVIS's record of it (`waiting`, `starting`, `running`, `done`, `failed`,
`cancelled`), with its hosts. A package not yet reviewed, a site whose JARVIS
cannot plan, and an install job show the card as relay records it, with
`source: relay`.

A pipeline's couplings say which way data moves, producer to consumer, and a
host draws its arrows from them alone. The order of the packages is the order
JARVIS starts them in, which runs against the data: JARVIS starts a service
before the solver that feeds it, so a pvserver watching gray_scott starts
first while gray_scott feeds it. The card's components come producer first,
each with its `launch_order` (1 starts first). Relay declares the couplings to
JARVIS as the pipeline's `couplings:`. A job can name them
(`couplings: [{from, to, kind, label}]`, each end a package or a step id), and
when it names none relay takes them from the packages' contracts: a service
whose contract's `service.data_flow` is `in`, as pvserver's is, is fed by every
other step whose contract declares outputs; one whose `data_flow` is `out` feeds
them. The text says the same, as in "Start the pipeline clio_jarvis.gray_scott
feeding clio_jarvis.pvserver (clio_jarvis.pvserver starts first)". With no
couplings, the card draws no arrows and the text names the packages in launch
order, joined by "then".

A card stays current after its task ends. A `serve` task completes at
readiness, but the service's job runs on, and a host stops polling a finished
task. So relay looks at each open job itself every 30 s, unless a poll looked
in that time. When the card changes, for example when the service's job ends,
relay announces the resource `relay://jobs/{operation_id}` updated. That
resource holds the newest card as JSON, and every card names it in `resource`,
so a host reads the URI from the card (or the task's `_meta`) and does not
build it. A host that keeps a card after the task ends either subscribes to
that resource or reads it again (or `describe(job=...)`) on the announcement.

A service's card is JARVIS's plan of the job its start submits, connector and
all: the directives, components, couplings and advisories, the batch script,
and the binding. Relay plans that whole job before the ask, with the
connector's settings and the ports it chose, and the start keeps those ports,
so JARVIS seals the job the person said yes to. The per-start secrets (the
rendezvous token, the frp key and any per-port secret) are never in it: they
travel only in the staged `serve/secrets.env`, which JARVIS does not seal and
the connector deletes once read. If the job has changed by the start (a
desktop port taken meanwhile, a new path to the site), JARVIS refuses and
relay shows the new plan as a second card. A service that is not a package
job, or a serve runtime that cannot say which job it submits, keeps a card
with no script and no binding, and the confirm text says relay makes the batch
script when it starts the service.

`started_at` is when the job itself started on its nodes, not when the
operation did: the scheduler's start when the site reports one, else the
first state JARVIS wrote from inside the allocation, else the start of the
job's latest running stretch, after any install job before it. `advisories`
lists the picks JARVIS went ahead with but that the person should see, such as
a launch over TCP because UCX could not be verified on a node. Each has
JARVIS's `issue_id`, `reason_codes`, `message`, `pick`,
`consequence_if_wrong` and `remedy`. `message` is the person's line. What
JARVIS tells the agent goes in `agent_guidance`, with the read-only `probes`
JARVIS suggests: any sentence that names one of the issue's own fields, such
as "Investigate with details.probes", or JARVIS's own `agent_guidance` when
it sends `person_message`. `settled_at_launch` is true when JARVIS settles
every reason of the issue itself once the job's nodes are known (each reason's
`plan` is `collect_at_launch`), such as `hosts_not_in_graph` for a job larger
than the nodes the graph was collected on: the launch collects the facts on
its own hosts, merges them into the site graph and supersedes the advisory.
Such an advisory asks nothing of the person, so it is not in `advisories`, the
confirm's text or a changed plan's list: the card lists it under its own
`settled_at_launch`, for the agent. None of them holds the job: the person
accepts one later with `jarvis rg facts answer <issue_id> --value accept`
through relay's JARVIS exec, or overrides it with `jarvis rg net set`. The
confirm's text repeats each advisory's message.

Two fields let a host follow a running job without reading its messages.
`checkpoint` is the checkpoints the job's packages reported: JARVIS records
each as an output with role `checkpoint`, and the card gives their `count` and
the newest one under `latest` (`name`, `path`, `state`, `revision` and
`written_at`). A checkpoint written again in place raises its `revision`. It is
null when no package reported one, so a package that writes restart files
reports them as checkpoint artifacts for a host to see them. `health` is null
for a planned or ended job. For a live one its `state` is:

| `state` | `reason` | When |
| --- | --- | --- |
| `ok` | null | relay's latest look worked and nothing failed |
| `unobserved` | `observation_failed` | relay's latest looks at the job failed, so its state is not known now |
| `failing` | `step_failed` or `component_failed` | JARVIS's records say a step or component failed while the job is still up |

`message` says it in words and `since` is when relay first saw that state, so
it holds while the state does. An `unobserved` health also carries `seen_at`,
relay's last look that worked: the card's phase, steps and endpoint are as of
then, not current. A host wakes its agent on a new checkpoint or a
change of `health.state`, and only records the rest of a running job's card,
such as its step and pace.

| Where | How |
| --- | --- |
| The confirm form | phase `planned`, in the elicitation's `params._meta`; on a `2026-07-28` connection, in the `input_required` result's `_meta` |
| Task status | each `tasks/get` result's `_meta` |
| Tool results | `structuredContent.job` on `run`, `serve` and `describe(job=...)` |
| Job lists | `describe(site=...)` lists the site's jobs under `jobs` |
| Job resource | `relay://jobs/{operation_id}`, announced updated on each change |

## waiting for a service's compute steps

A `serve` task completes at readiness, and its job runs on. A job that also
computes, such as a solver beside the viewer that watches it, has a second
moment the agent waits for: its compute steps ending. The ready result names
the steps still running and the call that waits for them:
`serve(service=<operation_id>, until="steps")`.

With tasks, that call is a task of its own, `<operation_id>.steps`. It stays
`working` while a compute step runs, its status message names each step's
state, and it completes when every compute step has ended or the job has. The
completion is the wake, so the agent waits on the task rather than polling the
job's files or the scheduler. The result carries each step's state, reason,
hosts and time under `structuredContent.until`, then the operation as `serve`
shows it, with the job's outputs and its card. It is an error when a step
failed. Without tasks, the call waits up to `wait_s` (at most 300 s) and
returns the same result; `until.ended` says whether the steps have ended, and
the agent calls again while it is false.

The compute steps are the card's `compute` components. A JARVIS job's step
ends when JARVIS records it, and a job without steps ends with the job, so the
same call works on every site and access means. The task's state is read from
the operation's record, so it survives a relay restart. Cancelling the task
stops the waiting, not the job; `serve(stop=...)` stops the job.

## a service bound to a run

A service whose `lifetime.bound_to` names a run, such as a viewer following a
solver's output, does not end with that run. When the run ends, relay records
`bound_ended_at` and keeps the service and its desktop port up, so the person
sees the run's last output before the view closes. The time is in the
service's `describe(job=...)` and status (`result.bound_ended_at`), its status
message, and its card (`bound_ended_at`). The card is announced on the job
resource like any change, so a view that follows it reloads once to the last
frame.

The held service is released when one of these happens first:

- the person or the agent closes it (`serve(stop=...)` or `cancel`);
- its `idle_release` passes with no client;
- its own walltime ends;
- `lifetime.hold_after_bound` passes, counted from `bound_ended_at`.

Relay sets no hold of its own. The service's allocation is charged while it is
held, so the agent sizes `hold_after_bound` to how long the person needs to
look, or leaves it unset and closes the service when the person is done.

## refusals

Every refusal is a tool error whose `structuredContent.refusal` carries a typed
reason and a message, so an agent can tell a missing sign-in from a policy
refusal or an unsupported verb without reading prose.