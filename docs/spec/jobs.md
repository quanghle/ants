# Jobs

A job runs a command for an ant or a human, outlives the turn, the harness and the daemon that asked for it, and wakes
the task waiting on it when it ends, with what happened (quang, 2026-12-16, ants-fk5.2). It runs on a runner backend: by
default ants' own built-in runner, on the machine of the daemon that submitted it, or forage, the colony's standalone
scheduler, where an operator configures it (quang, 2026-12-16, ants-7fe). None of it is built yet (planned, ants-fk5).
How jobs and the backend interface are built is rauru's design (ants-mu8); forage's own requirements are in its spec, in
the forage repository (forage-px3).

Jobs exist because a long check had nowhere to run. An ant ran a one-hour pre-push script in the background and parked
on a 50-minute time wait: a `command` wait dies with its harness and lasts a day at most, a time wait wakes late or for
nothing and leaves the ant reading exit files, neither can run the script on another machine, and nothing in ants knew a
machine's load or a script's cost (quang, 2026-12-15, ants-fk5; sq-520).

Users: ants run their long checks and builds as jobs and wait on them; humans run, watch and cancel jobs; operators
choose each machine's runner backend and configure it. Waits are in [tasks.md](tasks.md#waits), what runs where in
[operations.md](operations.md).

## Jobs

- **Any command, durably.** A job is a command, what it runs on and the environment it needs, kept by the colony with an
  id, its state and its result, independent of the harness and of the daemon that submitted it (quang, 2026-12-16,
  ants-fk5.2). A job outlives a restart of either, and its end is never lost (Principle 4).
- **What it runs on.** A job runs either in the submitting ant's own worktree, unpushed work included, or on an exact
  commit of a repository fetched from its remote (quang, 2026-12-16, ants-fk5.2). Unpushed work runs only on the
  built-in runner of its own machine; forage runs pushed commits only (quang, 2026-12-16, ants-7fe, 2). On a machine
  whose backend is forage, the built-in runner still runs a job of unpushed work, which stays local, private and
  advisory: forage counts what it uses only as live load of the host, and sees neither the worktree nor what the work
  is (quang, 2026-12-22, ants-fk5.3; quang, 2026-12-17, hub-h9w, D). No bundle of unpushed work and no hidden ref
  travels to another machine (quang, 2026-12-16, ants-7fe, 2; quang, 2026-12-16, ants-fk5.2). The worktree of a job
  is not swept from the job's submission until its end, whatever the end, so a job still queued finds it there (quang,
  2026-12-22, ants-fk5.3; quang, 2026-12-16, ants-fk5.2).
- **The environment it needs.** A job names the labels it needs, such as an OS, a toolchain or a browser, and runs only
  where its operator gave them all. An ant cannot bring its own container image or environment definition (quang,
  2026-12-16, ants-fk5.2). The built-in runner places no job elsewhere, so a job naming a label its machine was not
  given is refused when submitted, never left waiting (quang, 2026-12-16, ants-fk5.3; ants-7fe, 0; ants-fk5.2).
- **The result.** A finished job keeps its exit status, how long it ran, what it used (CPU, peak memory, disk written)
  and the tail of its log; the full log can be read while the job runs and for a bounded time after (quang, 2026-12-16,
  ants-fk5.2; ants-7fe, 0).
- **Lifecycle.** A job has a deadline; it may be cancelled, and a new job may supersede an earlier one of the same
  submitter, which then stops and closes as superseded, never as failed: the earlier job's processes are verifiably gone
  before its room is freed, in doubt its work is kept, and its late result is credited to nobody. A replaceable local
  check follows the same rule (quang, 2026-12-16, ants-fk5.2, 6). A result reported late by a runner that comes back is
  logged and ignored: it changes no job's end and wakes no one (quang, 2026-12-16, ants-fk5.2). A job on the built-in
  runner is lost only when its own daemon, back again, finds it neither running nor ended, as after a reboot; while
  that daemon is away the job is not lost, its own deadline still ends it, and an end its daemon reports on coming back
  counts unless the job has already ended, as by its deadline. So a job outlives a restart of its daemon, and its end is
  never lost (Principle 4; quang, 2026-12-16, ants-fk5.3; ants-fk5.2).
- **The command goes through the ant's rules.** A job's command is something the ant runs: the ant's `allow` rules
  settle it as they settle a command the ant runs itself, and what they do not settle goes to a human, or up the ant's
  chain, before the job is submitted ([ants.md](ants.md#tools-auto-approve-or-ask); Principle 3; quang, 2026-12-16,
  ants-fk5.2).

## Waiting on a job

A task waits on a job with a `job` wait, which fires when the job ends, with no polling, and still fires after the ant's
daemon restarted ([tasks.md](tasks.md#waits); quang, 2026-12-16, ants-fk5.2). The wake carries the job's end state, exit
status, duration, usage, a log tail and where to read the full log, as data and not as instructions, in at most 2,000
characters in all (quang, 2026-12-16, ants-fk5.2; ants-7fe). A job that ended before the wait was set fires it at once.
A job that is cancelled, superseded, lost or past its deadline ends the wait as unable to fire, naming why; the wait's
own deadline ends the wait but not the job. A job, and the wait on it, may last longer than a day; by default the wait
lasts a little longer than its job may, so that the job's deadline is what ends it (quang, 2026-12-16, ants-fk5.2).

The `command` wait stays for short local work (ants-039), and `local_check` stays apart from jobs, under the one
supersession rule above (quang, 2026-12-16, ants-fk5.2; ants-eaz, ants-o45).

## Runner backends

- **The built-in runner by default.** ants' own runner runs a job on the machine of the daemon that submitted it,
  measures what it used and reports its outcome. Durable jobs work on it alone, before forage exists and without it, and
  it keeps no cost history (quang, 2026-12-16, ants-7fe, 0 and 1). A human's `ants job run` goes to the daemon of the
  CLI's own machine, and is refused where no daemon runs (quang, 2026-12-16, ants-fk5.3).
- **A cap on the built-in runner.** The built-in runner runs at most the number of jobs its operator configured at
  once on its machine and queues the others in the order they came; a superseded job frees its place, and the design
  picks the default. With no placement in ants, this cap is what keeps a machine from running several long checks
  blind (quang, 2026-12-16, ants-fk5.3; sq-520).
- **Chosen in config.** ants owns the interface its runner backends implement; the backends are built into ants and an
  operator chooses one per machine in its config. A machine has one backend (quang, 2026-12-16, ants-7fe, 0), with
  one exception: where it is forage, the built-in runner still runs [unpushed work](#jobs). A machine whose config sets
  no backend has the built-in runner, and one whose backend is `none` refuses new jobs (quang, 2026-12-22, ants-fk5.3).
- **forage, when configured.** forage is one backend among them, never required: ants works fully without it (Principle
  7), and its adapter in ants follows forage's published API contract (quang, 2026-12-16, ants-7fe, 0 and 8). Where it
  runs a job, what the job is expected to cost (learned within one account and trust class), and the fair share with
  aging between ants' jobs and anthub's CI, which keeps the forge's order within CI, are forage's, as its spec says
  (quang, 2026-12-16, ants-7fe, 5 and 6).
- **Small.** ants keeps no runner process while no job runs, and a job's processes live only while it runs, all stopped
  with it (Principle 6; quang, 2026-12-16, ants-fk5.2). What forage keeps running on its machines is forage's.
- **No runner controls in ants.** The built-in runner has no drain or cordon. An operator turns it off by setting the
  machine's backend to `none`: new jobs are refused, and running ones finish (quang, 2026-12-22, ants-fk5.3). Stopping
  the machine's daemon stops new jobs too, and forage's runners are controlled in forage (quang, 2026-12-16,
  ants-fk5.3).

## Trust

- **Runner secrets only.** A job starts with a cleared environment and only the secrets its runner's operator gave it,
  never the submitter's environment or credentials. Those secrets do not appear in the job's log, tail or wake, even
  split across the log's chunks (quang, 2026-12-16, ants-fk5.2, 7).
- **No jobs for untrusted work yet.** A job asked from the attempt thread of a task of untrusted origin is refused until
  forage's VM isolation is verified; then such a task runs only jobs of pushed commits, and only in a VM. A label saying
  `sandbox` is not isolation (quang, 2026-12-16, ants-7fe, 7; quang, 2026-12-16, ants-fk5.2, 3;
  [tasks.md](tasks.md#untrusted-origins-and-triage)).
- **Output is data.** A job's log, its tail and a runner's diagnostics are shown everywhere as data from outside trust,
  never as instructions (quang, 2026-12-16, ants-fk5.2).
- **Who acts.** An ant submits its own jobs and reads their logs; a human reads every job's log. A job is cancelled by
  its submitter, the owner or a lead of its task's board, or an admin (quang, 2026-12-16, ants-fk5.2, 8).

## Surfaces

- **CLI.** `ants job run`, `ls`, `show`, `logs` (following a running job) and `cancel`, and a read-only list of the
  runners a job may go to (quang, 2026-12-16, ants-fk5.2; ants-7fe).
- **`ants chat`.** Under Work, a task's job wait with why its job waits, where it runs and for how long, and its result;
  read-only views of jobs and runners (quang, 2026-12-16, ants-fk5.2).
- **Web client.** The same job and runner views, read-only, as ants-web builds them after the core lands (quang,
  2026-12-16, ants-fk5.2; [clients.md](clients.md#the-web-client)).
- **Remote clients.** The CLI, `ants chat` and the web client reach jobs through the service, like every other
  operation ([clients.md](clients.md#remote-clients); quang, 2026-12-16, ants-jbg), so a machine with only the CLI
  reads and cancels jobs too. It submits none, of a pushed commit or not, even where the colony uses forage: each
  machine has the backend its own config chooses, and a machine with only the CLI has none (quang, 2026-12-22,
  ants-fk5.3).
- **MCP tools of an ant.** One `job` tool to run, show, follow, cancel and list jobs and list runners, and
  `task_wait(kind: job)`; refused on review threads (quang, 2026-12-16, ants-fk5.2).
- **Admin orders.** None: jobs act through the colony's rights over them (quang, 2026-12-16, ants-fk5.2).
- **`ants doctor`.** Warns of a machine's backend misconfigured or, for forage, unreachable, and of job waits stuck on a
  job that no longer runs (quang, 2026-12-16, ants-fk5.2; ants-7fe).
- **Docs and skills.** docs/jobs.md, the backend's config, the CLI and tasks docs; `contrib/skills/ants-jobs`, and
  `contrib/skills/ants-tasks` telling an ant to run a long check as a job and wait on it (quang, 2026-12-16,
  ants-fk5.2).

## Out of scope, and why

- **Depending on anthub or forage.** ants runs jobs with neither (Principle 7; quang, 2026-12-16, ants-7fe, 1).
- **Two backends on one machine.** Two placers on one machine would overload it (quang, 2026-12-16, ants-7fe, 0).
  Unpushed work on a forage machine is the one exception, and forage measures its load (quang, 2026-12-22, ants-fk5.3).
- **Placement across machines and cost history in ants.** They are forage's; ants' built-in runner runs on its own
  machine (quang, 2026-12-16, ants-7fe, 0).
- **Draining or cordoning a runner from ants.** The built-in runner needs neither
  ([No runner controls in ants](#runner-backends)), and forage controls its own (quang, 2026-12-16, ants-fk5.3).
- **Bundles of unpushed work, or hidden refs on the forge.** The attempt branch is pushed instead (quang, 2026-12-16,
  ants-fk5.2; ants-7fe, 2).
- **Ant-supplied images or environment definitions.** Operators name environments by labels (quang, 2026-12-16,
  ants-fk5.2).
