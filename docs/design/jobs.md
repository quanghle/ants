# Design: Jobs and runner backends

Design for [docs/spec/jobs.md](../spec/jobs.md) (ants-mu8, under epic ants-fk5), following quang's decision ants-7fe.
It replaces the drafts in anthub PRs #242 and #294: the shared runner crate, the host reservation file, placement by the
keeper and cost history in ants are gone. forage's side is in the forage repository (`docs/design/api.md`,
`api/openapi.yaml`). None of this is built yet.

## Shape

```
ant (MCP `job`) ─────────────► ants-node daemon of its machine ──► keeper (ants-server): records, deadlines, waits
human (CLI) ──► ants-server ──►   │  backend, chosen in this machine's config
                                  ├─ built-in ──► one supervisor process per running job ──► the command
                                  └─ forage ────► forage's HTTPS API (pushed commits only)
```

| Part | Owns |
|---|---|
| Keeper | The job's record, its one end, its deadline, who may cancel or supersede, and firing `job` waits |
| Daemon of the submitting machine | Admission, the `allow` rules, the backend, the queue and the cap, full logs, reporting what happened |
| Supervisor, one per running built-in job | The command's processes, its log, its usage and its end on disk |

Invariants:

1. **One end.** The keeper records a job's end once. Whatever arrives later changes no end and wakes no one.
2. **An end is on disk before it is reported.** The supervisor syncs it to disk and the daemon reports it until the
   keeper has acknowledged it, so neither a daemon restart nor a hub outage loses it.
3. **Room is freed on proof.** A job's place in the cap, and its worktree, are held until its processes are verified
   gone, also after the keeper recorded its end. One exception: a forage job on a machine that forage's operator
   declared gone counts as cleared [without proof](#the-forage-adapter), as none can come ([open](#open-with-quang)).
4. **Nothing runs twice.** A job is started at most once. A job whose start is uncertain is looked for, never restarted.
   One exception, accepted by quang (2026-12-17; forage's `docs/spec/operations.md`): after forage is restored from a
   backup, a job that ran to its end after that backup, and whose outcome ants never received, runs again. One that was
   still running then, without ants ever hearing of its start, is [open](#open-with-quang).
5. **Unpushed work never leaves its machine.** Such a job has no path to the forage adapter: the type the adapter takes
   holds a repository and a commit, never a directory.
6. **Nothing idles.** With no job running there is no process, connection or timer for jobs, but the daemon's
   subscription to its machine's records.

## The record

`ants_proto::jobs::Job`, written by the keeper alone:

| Field | Notes |
|---|---|
| `id` | A UUIDv7 made by the submitting daemon, or the CLI for a human. It is the idempotency key everywhere, forage included. The CLI takes any unambiguous ending of 6 characters or more |
| `by`, `thread`, `task` | The submitter; the thread it asked from; the task of the live attempt there, if any |
| `machine`, `backend` | Where it was submitted, and `builtin` or `forage`. Neither ever changes: a job stays with the backend that accepted it |
| `source` | `worktree` (with HEAD's commit and whether it was dirty, at start and at end), or `commit { repo, sha }` |
| `after` | The job this one supersedes, until that one is cleared. It is not started before |
| `command`, `labels`, `deadline_at` | The command as one string, as the ant's shell tool takes it |
| `order` | A number the keeper gives each job as it records it, by which a machine's queue is ordered. A KV revision does not serve, as it changes with each update |
| `state` | `queued`, `starting`, `running`, or an end |
| `why_queued` | Free text from the backend, such as `2 jobs ahead, cap 1` or forage's reason |
| `runner` | The machine it runs on: its own, or the one forage picked |
| `forage` | `{ url, id, generation }` of a forage job, once forage has answered its submit: enough to follow or cancel it if its directory is lost. `generation` is forage's when the job was last [settled](#the-forage-adapter) with it |
| `end` | `{ how, at, exit, wall_ms, usage, tail, reason, by, superseded_by }` |
| `turns` | The turns the thread had left when the job was asked for, less one but never below 0, kept with a task in hand too: what [the message of its end](#without-a-task-in-hand) carries |
| `tell` | Whether its end goes to the ant as a message: `due`, set in the write of the end, then `sent` |
| `cleared_at` | When its processes were verified gone. Until then an ended job shows as `stopping` |

**Ends.** `succeeded` (exit 0), `failed` (another exit or a signal), `out_of_memory` (only from the kernel's own
evidence), `start_failed` (the command never ran), `cancelled`, `superseded`, `deadline`, `lost`.

**Usage.** CPU time, peak memory and disk written, each optional: a value the platform cannot give is absent, never 0.

**Tail.** The last 40 lines, at most 8 KiB, masked.

**Storage.** A KV bucket `ants_jobs`, history 1, keyed `<machine>.<id>`, so that a daemon may be allowed to follow its
own machine's records only. The keeper removes a record 30 days after its end. A task that waited on the job keeps
the report in its own log. Once the tasks domain is in SQL (ants-njp), the records move with it as `job` and
`job_log` ([sql-storage.md](sql-storage.md#tasks)). If that cutover comes first, jobs start there and the bucket is
never made.

## Submitting

### An ant

The MCP tool `job` with `run` takes the command, the source (default: the session's worktree, or the ant's
workdir where it has worktrees off), labels, a deadline and `supersedes`. The daemon, in this order:

1. Refuses on a review thread, on a thread that works or worked on a task of untrusted origin, and on one a webhook
   started or ever wrote on. A thread a schedule started may ask, [by rules of its own](#on-a-schedules-thread).
2. Picks the backend ([below](#choosing-the-backend)). Refuses if it is `none`, if a label was not given to this
   machine (built-in), or if 100 jobs are already queued here ([an addition to the spec](#additions-to-the-spec)). A job
   that supersedes a live one of this machine is not refused for that number, as it ends one for the one it adds.
3. Settles the command by the ant's `allow` rules as if the ant ran it in its shell. What they do not settle becomes
   an ordinary approval request, and the tool call waits for it as any tool call does. Nothing is recorded until then.
   Where the ant's harness runs tools unasked, so does this, but for a schedule's thread.
4. Writes `jobs/<id>/spec.json` in its state directory and syncs it. From here the sweeper keeps the worktree.
5. Asks the keeper to record the job, under the ant's own credentials. The keeper repeats the checks it can make itself
   (untrusted task, right to supersede), and answers with the record. It never sees what a thread was started by, so
   that check is the daemon's alone.

A refusal at 5 removes the directory. With no answer the tool says so and names the id; asking again with it is safe.

At start and on every reconnect the daemon compares its directories with its machine's records:

| Directory | Record | Then |
|---|---|---|
| yes | live | Carry on: queue it, or reattach to its supervisor |
| yes | none, and the keeper answered | Kept for 10 minutes from its writing, for a request still on its way, then removed |
| no | live, or ended and not cleared | [Never started again](#when-a-jobs-directory-is-gone): a built-in job is stopped and ends `lost`, a forage job is followed on |
| no | ended and cleared | Nothing to do |
| yes | ended | Stop what still runs, verify, report it cleared |

#### When a job's directory is gone

It was written and synced before the job was recorded, so something deleted it. The job is not started again, also one
the record calls `queued`: with the hub away it may have started, or even ended. The record alone says what is left to
do, so a daemon that restarts halfway does it again.

- **Built-in runner.** The daemon looks for the unit `ants-job-<id>` where there is one, the supervisor by its command
  line, and processes with the job's `ANTS_JOB_ID`. It notes the supervisor's descendants before it stops anything, as
  they may hide their tag. It stops what it finds, as the job's log and end have nowhere to go
  ([open](#open-with-quang)), reports `lost` if the job had not ended, and cleared once all of it is verified gone.
  `processes` went with the directory, so where the job ran the macOS way, an orphan that hides its tag and whose
  supervisor is dead is not found: a known limit, stated in docs/jobs.md.
- **forage** still has the job, its log and its end. The adapter writes the directory again with the record's `forage`
  and the configured key, and follows the job to its real end, or cancels it if it had ended in ants. Only the request
  is missing, and without it nothing is submitted: a job that a [restored](#the-forage-adapter) forage no longer knows
  ends `lost`. So does one whose record has no id yet. With no adapter to cancel it, forage may start that one as late
  as its deadline and then run it for its whole timeout, so it stays not cleared and `ants doctor` names it. With forage
  only out of reach the job stays live until its deadline, as in any outage. Here the key goes only to the configured
  URL: the keeper writes the record, and must not be able to send the key elsewhere. If the record's URL is another one,
  forage counts as out of reach and `ants doctor` names the job.

### On a schedule's thread

A webhook's thread may ask for no job and a schedule's own thread may (quang, 2026-12-22). Today nothing tells the two
apart: schedules post with webhook credentials, on a webhook's subjects, and the daemon keeps both as
`Starter::Webhook`. So schedules get credentials of their own:

- **Credentials.** `ants auth user NAME --schedule --to ANT` or `--channel CHANNEL`, and `--schedule` wherever
  `--webhook` issues one today (`ants enroll`, and `ants auth leaf` with `--add-schedule` and `--remove-schedule`). A
  renewal keeps the kind, also in a leaf's uplink: it never makes a schedule's credentials of a webhook's. They publish
  on `ants.inbox.<ant>.<self>.schedule` and `ants.chan.<channel>.<self>.schedule` only, and otherwise have a webhook's
  rights. The keys that keep a firing from going out twice stay as they are, so changing a schedule's credentials
  repeats none.
- **The message** keeps `webhook: true`, so whatever narrows or distrusts a webhook's does the same here, and adds
  `schedule: true`. As for `webhook` today, flags that disagree with the subject are a forgery: `.schedule` needs both,
  `.webhook` only the first, any other subject neither. So a schedule cannot pass for an ant by leaving out `webhook` on
  its own subject. What reads the `.webhook` subjects reads these too.
- **The starter** is a new `Starter::Schedule { user }`, which `Origin::trusted` leaves out, so the thread stays
  untrusted for all else: its tools, its memories and the tasks created on it.
- **Only the schedule's own thread.** The daemon gives that starter only for the schedule's own message, by its subject.
  A thread an ant starts from it carries the narrowed `allow` in an ant's message and counts as a webhook's, as today.
  So does the thread for an ant that heard of it only from another ant. A firing that starts a trail counts as a
  webhook's too, so neither the run's thread nor its steps may ask ([open](#open-with-quang)).
- **What comes later on the thread.** `settled` keeps the first untrusted starter today. Now a webhook's own message
  turns a schedule's thread into a webhook's for good, and nothing turns one back. An ant's message on it changes
  nothing. `origin` cannot tell the two apart: the daemon narrows a message before it settles the thread's origin, and
  an ant's narrowed message reads as `Starter::Webhook` too. So `settled` is also told whether the message is a
  webhook's own (`webhook` without `schedule`). An ant's narrowed message still makes a thread a webhook's where there
  is no earlier origin.
- **The command** is settled as any command on a narrowed thread is: unasked only if both the ant's own `allow` rules
  and the schedule's `allow` have it, else by an ordinary approval. Where the ant's harness runs its tools unasked, the
  ant's side always passes, and for jobs the schedule's `allow` still counts. A human's message on the thread lifts the
  narrowing, as for the ant's other tools: then the ant's own rules alone settle it, by step 3 of [submitting](#an-ant).
  The starter stays the schedule's.
- **Still on webhook credentials,** a schedule fires as before. Its thread's job is refused like a webhook's, with a
  text that names the `ants auth` command in case it is a schedule. `ants doctor` lists such schedules.
- **Sending.** `ants daemon` runs the schedules (`ants-operator`'s `scheduler.rs`). It takes either kind of credentials
  and posts on the subjects they allow, with `schedule` set only on a schedule's own. With no credentials, as on a local
  bus, it uses a schedule's own.
- **Order of the upgrade.** Whatever reads such a thread must know the new subjects first. An older daemon or client
  takes the message for a forgery, and an older ants-server leaves it out of its HTTP reads, its search and its events.
  So every daemon, ants-server and every client are upgraded first, and only then is a schedule given its own
  credentials. Nothing enforces that: the permissions version is checked by each process for its own credentials only,
  and `ants renew` converts none. docs/auth.md gives the order and says how to check the versions that run.

There is no task in hand on such a thread, so an ant hears of the job's end [as on any thread without
one](#without-a-task-in-hand).

### A human

`ants job run` works on a pushed commit only: the spec's other source is an ant's own worktree. It must reach the daemon
of the CLI's own machine, and a machine name in a request proves nothing. So the CLI leaves the proof where only that
machine's user can write:

1. The CLI finds the daemon's state directory from the machine's config, and is refused at once with no daemon there.
   It writes the full request to `jobs/asked/<id>.json`, mode 0600.
2. It sends `POST /v1/colonies/{c}/jobs` with the request and the machine's name. ants-server authenticates the human
   and forwards it to that machine's daemon.
3. The daemon takes it only if its own `jobs/asked/<id>.json` holds the same bytes, then deletes the file and does steps
   2, 4 and 5 of [an ant's](#an-ant) under the machine's host credentials, naming the human. A file older than 5 minutes
   is deleted unread.

A host can therefore name a human falsely, but only for a job on its own machine, which its operator controls anyway.
The keeper lets a job submitted this way supersede only jobs of the same human on the same machine
([an addition to the spec](#additions-to-the-spec)).

### Deadline

One deadline, counted from submission and including time queued: it is when the waiting task hears at the latest, and
the one rule the keeper can apply while a machine is away. Default `6h`, at most `7d`, both in config. If the job
never started, the `reason` of its end says so.

- The supervisor stops the command at the deadline by the machine's clock, and the daemon reports the end `deadline`.
- The keeper records `deadline` itself 60 s later if it has heard nothing, so that a machine at work reports the usage
  and tail, and an absent one does not hold the job open. If the record still says `queued`, the `reason` is that the
  job is not known to have started: the machine may have started it and been unable to say so.

## Choosing the backend

```toml
[jobs]
backend = "builtin"          # "builtin" (default), "forage" or "none"
labels = ["macos", "rust", "browser"]
at_once = 1                  # jobs the built-in runner runs at once
deadline = "6h"
max_deadline = "7d"
keep_logs = "7d"
env = { CARGO_TERM_COLOR = "never" }

[jobs.secrets]               # given to every built-in job, and masked in its output
NPM_TOKEN = "~/.config/ants/npm-token"   # a file, mode 0600

[jobs.forage]
url = "https://forage.example"
key_file = "~/.config/ants/forage.key"
```

| | `worktree` | `commit` |
|---|---|---|
| `builtin` | Built-in | Built-in |
| `forage` | Built-in, under the same cap | forage |
| `none` | Refused | Refused |

The source alone decides, never the state of git: a clean, pushed worktree is still a `worktree` job. On a forage
machine nothing about a worktree job is sent to forage, not even that it exists. Its agent sees only the load.

**`at_once` is 1** because one long check already uses most of a machine, and the machine also runs its ants. Nothing in
ants knows what a job will cost, so the safe number is the default and an operator raises it.

**The interface** is a trait in ants-daemon with two implementations:

```rust
trait Backend {
    async fn submit(&self, job: &Accepted) -> Result<(), Refused>;      // idempotent by id
    async fn stop(&self, id: &JobId) -> Result<()>;                      // answers once asked; clearing is an event
    async fn log(&self, id: &JobId, from: u64, most: usize) -> Result<LogPart>;
    async fn runners(&self) -> Result<Vec<Runner>>;
    async fn resume(&self, live: &[Job]) -> Result<()>;                  // after a restart or a reconnect
}
// Each sends `JobReport`s: Queued{why}, Forage{url, id, generation}, Started{runner}, Ended{..}, Cleared.
// The daemon itself sends one more, Submitted{job, human}, for `ants job run`; the keeper answers with the record.
```

It holds nothing about leases, claims or CI: anthub's interface is its own (hub-a8h), and the two share no code.

**Changing the backend.** A reload applies to new jobs. Running jobs finish where they are and are followed to their
end, forage's too, also when `[jobs.forage]` is changed or removed and across a restart: each forage job's directory
keeps the URL and the path of the key it was submitted with, and the adapter runs until the last such job is cleared. If
that key file is gone or refused, the job is out of reach as when its machine is away: `ants doctor` names it and the
file to restore, an end read later counts unless the job already ended, and its deadline still ends it.

Jobs still queued when the backend becomes `none`, on the built-in runner or in forage, are [open](#open-with-quang).
Both answers are built the same way for the two backends:

- **They still run** (rauru): nothing to do, as a job stays with the backend that accepted it.
- **They end** (ganondorf): the daemon reports `cancelled` for each queued job of its machine, with the machine as `by`
  and `backend set to none` as `reason`, and the keeper accepts that from the job's own machine only while its record
  says `queued`. For the built-in runner the daemon picks them by its own state, those it has started no supervisor
  for: with the hub away, a running job can still read `queued` at the keeper. For forage it goes by forage's last
  answer, and stops them like any cancelled job. forage has no cancel that spares a job just started, so one that
  starts in that moment is stopped too.

## The built-in runner

### One supervisor per running job

`ants-node job-supervisor <directory>` is a hidden command of the same binary. It lives exactly as long as its job. The
daemon starts it when a place is free, for the first job by `order` that has no `after`: one that still waits for an
older job, perhaps on a machine that is away, is passed over and holds up nothing. The supervisor:

1. Takes an exclusive lock on `jobs/<id>/lock` and holds it for life: a held lock means it is alive. If it cannot, or if
   `started` or `end.json` exists, it exits: another supervisor has the job, or had it.
2. Writes `supervisor`: its pid, its start time and the boot's id. Then it looks for `stop`, and looks again before
   step 4. If it is there, it exits without running the command.
3. For a `commit` job, fetches that commit at depth one into a new `jobs/<id>/work`, with the git setup reviews'
   checkouts use (`checkouts.rs`). Failing to is `start_failed`. Where the job runs the macOS way, the fetch's
   processes go into `processes` as the command's do.
4. Writes `started` and syncs it, then starts the command through `/bin/sh -c`.
5. Masks and writes the log, and samples usage where the platform does not count it.
6. On the command's exit, at the deadline, or on being told to stop: TERM to what is left, 10 s, then KILL.
7. Verifies the processes gone, writes `end.json` to a temporary file, syncs it, renames it and syncs the directory.

**Stopping.** The daemon writes `stop` with the reason, syncs it, then sends SIGTERM to the process `supervisor` names,
if one with that pid, start time and boot runs. As each side writes before it looks, a stop at any moment is seen, also
one that a daemon restart interrupts: the next daemon sends the signal again. SIGTERM with no `stop` is a logout or a
shutdown, and the job ends `lost`, saying so. Such a signal may reach the command first, so when the command dies of
SIGTERM the supervisor waits 2 s for its own before it calls that `failed`.

**Watching.** A supervisor is not always the daemon's child: never under systemd, and nowhere after a daemon restart.
`ants-process` gains a wait by pid and start time, a pidfd on Linux and `EVFILT_PROC` on macOS. The daemon registers it,
then checks the lock, so an exit in between is not missed. Where the supervisor is its child it also reaps it. An exit
alone says nothing: the daemon then reads the lock, `started` and `end.json`.

| | Linux | macOS |
|---|---|---|
| Outlives the daemon | A transient user service, `ants-job-<id>`: `ants-daemon.service` kills its own cgroup at exit (`KillMode=mixed`) | A session of its own: launchd kills only the daemon's process group |
| Holds the job's processes | A cgroup of the command's own, below the unit's | A process group, the job's tag in the environment, and the descendants walked every 2 s, as `harness/native/leftovers.rs` does |
| Proof they are gone | `populated 0` in that cgroup's `cgroup.events`, or no such cgroup | No process in the group, with the tag, or in the record of the walks is alive |
| CPU and peak memory | The cgroup's counters | CPU sampled every 2 s, with `wait4` for the command; peak memory of the sampled tree |
| Disk written | `/proc/<pid>/io`, sampled every 2 s: systemd gives a user's units no `io` controller | Sampled every 2 s |
| `out_of_memory` | `memory.events` | Never said |

The built-in runner has no Windows side: the daemon does not run there
([operations.md](../spec/operations.md)), and `ants job run` on Windows is refused for want of one.

**Linux.** The unit has `Delegate=yes`, `KillMode=mixed`, `OOMPolicy=continue` and `CollectMode=inactive-or-failed`. By
the last, systemd forgets a unit that failed, so the job's next supervisor can have the same name. The supervisor makes
two cgroups below the unit's, moves itself into one and starts the command in the other. Stopping, the proof, the
counters and `memory.events` use the command's alone, so the supervisor is never what keeps it from being empty, nor
killed with it. If the supervisor dies, systemd kills the rest of the unit.

Without a user service manager, Linux uses the macOS way. A new session does not leave a cgroup, so where the daemon
runs in a system unit its restart then kills its jobs, which end `lost`. `ants doctor` warns of such a machine.

**macOS.** What the supervisor knows of the job's processes is on disk, in `processes`, a line `<pid> <start>` each as
`leftovers/record.rs` writes them. The command's process writes its own line, whose pid is also the group's, before it
becomes the shell; each walk adds what it finds and drops only what has exited, so an orphan stays in it. So the daemon
can find and end them after the supervisor was killed. A program that detaches between two walks, and hides its
environment as Apple's own do, can still escape. That is the known limit of the platform, stated in docs/jobs.md. On
both platforms so is a process that the command has a system service start for it.

**Harness sweeps.** The sweep of what harnesses left running (`leftovers.rs`), at a session's end and at the daemon's
start, never touches a supervisor or what it started: they carry the job's tag, and `ANTS_SESSION` is kept out of their
environment. On macOS that sweep also counts orphans of Apple's programs in the session's directory as a turn's
background work. It leaves out those in a job's `processes`, or a job's orphan would hold the harness and the task.

**When the supervisor is gone without an `end.json`,** the daemon first stops whatever of the job is left, a fetch
included, and verifies it gone, before it clears the job, ends it or starts another supervisor. If it cannot verify, it
keeps the place, the worktree and `work`, retries every minute, and `ants doctor` names the job. After a reboot, told by
the boot's id, nothing is left. Then:

- With no `started`, the command never ran. With a `stop` there the job is cleared, else it stays queued. After three
  supervisors that got no further it ends `start_failed`.
- With `started`, it reports `lost` with what it knows.

### Environment and secrets

The command starts with a cleared environment: `HOME`, `USER`, `LOGNAME`, `SHELL`, `PATH`, `LANG`, `TMPDIR`, the tag
`ANTS_JOB_ID`, then `[jobs] env` and `[jobs.secrets]`. `PATH` is the daemon's, and `[jobs] env` may set another: a check
of this repository needs cargo and nats-server on it. The command gets nothing of the ant's or harness's `env`, and a
request cannot add variables: the command sets its own.

Every secret's value is masked before a byte reaches the disk: as it is, line by line when it has several, and
URL-encoded and in base64. The masker holds back as many bytes as the longest form less one, so a value split between
two writes is still caught. That is new: `secrets/redact.rs` masks whole texts only. Its known token patterns are
applied line by line as well. A secret shorter than 8 characters fails the config, as masking it would mangle the log.
A job that transforms a secret in another way can still print it.

The built-in runner is no sandbox. A job runs as the daemon's user and can read what the ant's own shell can, which is
why jobs from untrusted work are refused.

### Logs

`jobs/<id>/log` holds stdout and stderr as they came. Past 64 MiB the oldest half goes and offsets keep counting, as
forage's do. The log and the directory go `keep_logs` after the end, but never before the record says ended and cleared:
`processes` is needed until then. A `work` checkout goes as soon as its processes are gone. Reads go to the daemon of
the machine that submitted the job, for forage's jobs too, as only it holds the key. **While that machine is away the
full log cannot be read;** the record, with its tail, can. quang accepted that (2026-12-22).

### Worktrees

A directory in `jobs/` whose job uses a worktree and is not cleared is one more guard under "Never touched" in
[worktrees.md](worktrees.md#never-touched-protected-from-normal-sweep-cap-and-floor). It is read from disk, so it holds
with the hub away. The per-ant cap, the disk floor and the removal of build outputs respect it as well.

## The end, and what comes after it

All of these are one write by the keeper to the job's record, the first to arrive winning:

- **Ended.** The daemon reports it, with the credentials of the job's machine, until acknowledged.
- **Cancelled.** By the submitter, the owner or a lead of the task's board, an ant that leads included, or an admin, and
  by the job's own machine only if quang chooses that for [queued jobs under `none`](#open-with-quang). The end is
  recorded at once, and the daemon then stops the job. With the daemon away, it sees the ended record when it is back
  and stops the job then.
- **Superseded.** Two records change, and a KV bucket has no write of both. The keeper writes the new job first, naming
  the old one in `after`, then the old one's end, and answers after both. At its start, before it takes any ask or
  report, and in its 60 s pass, it ends each older job still live that an `after` names. Once the old job is cleared
  the keeper removes `after`, in the same passes too, and a daemon starts only a job without it: a daemon follows its
  own machine's records alone, so it cannot see another machine's job cleared. If the old one already ended, nothing is
  superseded and the new job simply runs. Only the same submitter may, and a job is superseded once.
- **Deadline**, as [above](#deadline).
- **Lost.** Only the job's own daemon says so.

`Cleared` may follow with the usage and tail of a job the keeper ended. It changes neither the end nor anything a task
was told. An exit status arriving after the end is logged and dropped.

## The `job` wait

`WaitKind::Job`, its `on` the job's id. The ant must be the submitter: the task waits on its own job.

- **Fired by the keeper**, which holds both records. After any job's end it fires the waits armed on it, and on setting
  a wait it looks at the job first, so a job already ended fires at once. At its start and every 60 s it checks every
  armed `job` wait again, which covers a crash between the end and the firing. The ant's daemon need not be up.
- **Outcome.** `succeeded`, `failed`, `out_of_memory` and `start_failed` fire it. `cancelled`, `superseded`, `deadline`
  and `lost`, and a job no longer known, end it as `cannot_fire`, naming which and why, and the job that superseded it.
- **The report** is the wait's `output`, at most 2,000 characters in all: how it ended (past its deadline: whether
  it is known to have started), exit status, duration, usage,
  the command `ants job logs <id>`, then as much of the tail as fits, fenced and introduced as output, not
  instructions. The tail is cut first, from its start.
- **Deadline.** By default the job's own plus 10 minutes, so also longer than a day. It ends the wait and not the job.
- The dispatcher wakes the ant as for any wait. Existing wake ids keep a repeat from waking it twice.

### Without a task in hand

In a chat with a human or on a schedule's thread there is nothing to park, so the keeper sends the end to the ant on the
thread it asked from, once and whatever the end (quang, 2026-12-29).

- **When.** For a job an ant asked for, unless its `task` still has a live attempt of that ant on the thread, or a `job`
  wait is armed on it. With the task in hand the ant hears by the wait it sets. If it sets none it is told nothing, and
  `job show` has the end. A job that ends after the attempt is over is sent. The keeper decides that once, in the write
  of the end, with `tell: due`.
- **The message** is a keeper's notice in the ant's inbox, as a forge notice is, with the report a wait carries, as
  data. A field of its own names the job, trusted only from the keeper, so the daemon tells it from a forge notice
  without reading its text. It is no human's message, so a narrowed thread stays narrowed, and the thread's starter
  stays as it is.
- **It waits its turn.** It is marked to wait (`queue`), so it never joins or cancels a running turn, and starts one
  once that is over. The ant may be in `job follow` just then, and some harnesses can take a message in only by ending
  the turn. It also waits while the ant is away.
- **Once.** Its id is made of the job's. The keeper sends it, then writes `sent`, and looks for ends still `due` at its
  start and every 60 s, which also covers a send that failed. A crash between the two may send it again. The ant's
  daemon therefore keeps on the thread's ledger which ends the ant has there, and when the message's turn comes drops
  one for such an end unprompted. The end a message brought is noted once its turn is done, not before, so a turn that a
  restart cut off is given again. A human's message does not clear these notes; each is dropped after 30 days, as the
  record is.
- **An end the ant saw in its turn is not sent to it again.** `job` answering `show`, `follow` or `cancel` on that
  thread with the end, or `run` with the end of the job it superseded, notes it on the same ledger first. `list` does
  not count, as it gives no report, nor does another thread.
- **The ant's answer** goes to the thread's channel if it has one, from the origin the daemon keeps of the thread, else
  to the human who owns the thread, else to nobody, and stays on the thread. The message says which. Forge notices know
  only a task's channel, so the first is new, and it works on a daemon with no tasks. The post has the owner and creator
  that the thread's own posts give, and the tool rules the thread is narrowed to, so an ant it mentions is held to them.
- **It costs the thread a turn,** as a message between ants does. Otherwise an ant that asks for a job on each end would
  go on for good with nobody there. The turn is paid when the job is asked for, so neither the message nor the answer to
  it pays another.
- **An accepted job's end always reaches the ant,** also with 0 turns: the daemon prompts it, where it escalates another
  message that has none, and delivers the answer. Only the next `run` without a task in hand is refused, as
  `send_message` is, and the refusal names `escalate`. Spend caps hold as for any message.
- **A human's message gives the thread its turns back,** also for a job asked for before it: the end then carries the
  ant's fresh `turn_budget`, not the count in the record. The daemon keeps on the ledger when a human last wrote there.
  On a channel's thread it counts from the posts since the job was asked for, as it does for an answer to a post: a
  human's gives a fresh budget, an ant's leaves the lower of the two.

`run` answers with which of the two applies: set a `job` wait, or the end comes here as a message.

`command` waits and `local_check` stay as they are.

## The forage adapter

In the daemon, for `commit` jobs on a machine whose backend is `forage`. forage's spec allows a colony's keeper or its
daemons as submitter; its design text names the keeper. The daemon fits ants better: the choice is each machine's, a
hosted keeper should hold no colony's forage key and call no address a colony gives it, and the log then has one path.
Each machine is a submitter of its own, with its own key, and the colony is the `account`.

| ants | forage |
|---|---|
| `id` | `key` |
| Colony id | `account` |
| Always `trusted` | `trust` |
| `source` | `repo { id, url }`, `sha`. The URL is `https` and holds no credentials; an SSH remote is refused, naming that. `public: true` when `git ls-remote` without credentials can read it; else the job needs a machine that holds [a fetch credential](#the-forage-adapter) |
| `task`, `by` | `annotations` |
| `command` | `command: ["/bin/sh", "-c", …]` |
| `labels` | `requirements.labels`, an OS or architecture included: `os` and `arch` are not sent. forage's operator gives its machines the same label names, and a job naming none may run on any OS |
| `deadline_at` | `deadline`, which forage reads as the latest start, and `requirements.timeout`, the whole time allowed. The adapter cancels at `deadline_at`, since neither alone bounds both |
| `after` | `supersedes` when the older job is this machine's in forage, submitted at once; else the adapter submits when `after` is gone |
| Command, whitespace normalized, as a digest where it is over 500 characters | `cost_key` |

| forage state | ants |
|---|---|
| `queued`, `placed` | `queued`, with forage's reason |
| `starting`; `running` | `starting`; `running`, with forage's machine as `runner` |
| `succeeded`, `failed`, `cancelled`, `superseded`, `lost`, `start_failed` | The same |
| `timed_out`, `expired` | `deadline` |
| `oom_killed` | `out_of_memory`. ants does not retry and the ant decides, which is [open](#open-with-quang) |
| `redeeming`, `declined` | Lease mode only: logged as a contract error |

- **Following.** One `GET /v1/events` stream while this machine has a live forage job, none otherwise. On start, on
  reconnect, on `reset` and every 60 s it reads `POST /v1/jobs/batch` for its live jobs, which is what decides.
- **What an answer proves.** The adapter compares the generation on each answer with the job's own, kept in its record
  and in its directory. The directory's counts while there is one, as with the hub away the record may be behind:

  | Generation | forage reads | The adapter |
  |---|---|---|
  | Same | Ended, or `410` | Reports its end if ants has none, `lost` for a `410`, and cleared: forage's agent reports an end only once the sandbox is proven gone |
  | Same | Unknown | Takes it as no answer about the job, as forage says so too of a job of another submitter, which the configured key may now belong to. The job stays live until its deadline, then not cleared, and `ants doctor` names the key |
  | Changed | Anything | Settles it by the table for a restored forage below. A job that stays live gets the new generation only once `/v1/reconciled` is accepted, so a daemon that stops halfway settles again. One that has ended keeps the old one, and is cleared by the rule below also when forage does not know it |

  A job is reported cleared only when forage reads it as ended or answers `410`, or in a changed generation does not
  know it, and `GET /v1/version` says `reconciling: false`. Neither is enough alone: a job restored as running and then
  cancelled may still be stopping when the flag is `false`, and an old sandbox that forage no longer knows may be
  stopping while it is `true`. Two ends prove less. `lost` with the reason code `forgotten` means that an operator
  declared a silent machine gone. It counts as cleared, as for forage's own successors, since nothing better will come.
  And forage's `process` driver without a cgroup, as on macOS, checks only the process groups it started, so a child
  that left them can survive: a known limit, stated in docs/jobs.md.
- **Not reachable.** Submitting is retried by key until the deadline, the job staying `queued` with the reason. A
  timeout or a 5xx is never an answer about a job. The request is written to the job's directory before it is first
  sent, with the generation and the protocol it was built for, and repeats send those bytes: forage answers `409` to
  another body under the same key, and `public` or `after` may have changed since. It is built anew in two cases only:
  for a job a restored forage no longer knows, once for each generation, and for a submit still unanswered whose stored
  protocol is no longer the adapter's.
- **forage restored from a backup.** It places nothing for this machine until the machine posts `/v1/reconciled`. So the
  adapter posts it once in each run of the daemon, before its first submit, and again when an answer shows another
  generation, also with nothing to settle: a machine that had no job then has no record to notice the restore by. A
  repeat is harmless. Before each post it settles, by what ants knows and what forage now reads, every job of another
  generation that is live or not cleared. If forage names a `backup_at`, it also settles every job cleared since then,
  less 10 minutes for the difference between two clocks. Such a job may be back as `queued`, and would run again. It is
  found by its record, with or without a directory, so the adapter posts only once it has read all of the machine's
  records from the hub. While the hub is away forage keeps holding the machine's work.

  | ants knows | forage reads | The adapter |
  |---|---|---|
  | Ended or superseded, also if cleared | Not ended | Cancels it again |
  | `starting` or `running` | `queued` | Cancels it and ends it `lost`: forage forgot the start and would run it again |
  | `starting` or `running` | Unknown | Ends it `lost`, and does not submit it again |
  | `queued` | Unknown | Submits it again under its key ([open](#open-with-quang), as it may have been running). Not one whose [directory was gone](#when-a-jobs-directory-is-gone): that ends `lost`. It names the older job in `supersedes` only if forage still knows that one, as it answers `422` otherwise. Leaving it out is safe: forage places nothing until every sandbox it does not know is verified gone |
  | Anything else | Anything else | Follows it as before. The first end ants recorded stays |

  Waiting for `reconciling: false` matters most when a job's successor runs on the built-in runner, which forage does
  not hold back. forage's own job id may change by a new submit, so the adapter then writes the new one to the job's
  directory and reports it for the record. Built as ants-3xw; forage has its side (forage-2fm). Until ants-3xw is built,
  ants-fk5.11 only notices a changed generation: it ends, clears and submits nothing and posts no `/v1/reconciled`, the
  jobs stay live until their deadline, and `ants doctor` names the restore. That serves for building and testing only,
  as a restored forage could then run a finished job again. So the two are released together, and until then no machine
  with real jobs sets its backend to `forage`.
- **Contract.** A pinned copy of forage's `openapi.yaml` is in the tests, and every request and answer is checked
  against it. It is taken once forage-fw5 is on forage's main, or again then.
- **One protocol.** Before 1.0 forage serves only its own protocol (quang, 2026-12-22, forage-3yi), and the adapter
  speaks only the one it was built for. It compares `protocol` from `GET /v1/version` with its own for equality.
  - **A release of ants that raises it** is installed on every machine whose backend is `forage` within forage's
    changeover: its operator drains the fleet, waits until nothing runs, upgrades the clients, the ants daemons among
    them, then the server, and resumes. Such a release says so in its notes. Any other is installed at any time.
  - **A `426` says nothing about a job.** It is not a refusal, a failure or an unknown job. The adapter keeps every job
    as it is and asks again with backoff, a job not yet submitted stays `queued` with the reason, and `ants doctor`
    names the side that is behind. Deadlines run on.
  - **Once both sides agree** the adapter first repeats the cancels it could not deliver, then reads its live jobs.
    A submit still unanswered is built anew in the new protocol's form, under its key.
  - **A `409` to a submit** means that the key is taken, by this very job: an earlier submit arrived and only its answer
    was lost. It is not a failure. The adapter takes the id the answer names (forage-6x3) and follows that job. If it
    names none, the job stays live until its deadline, then not cleared, and `ants doctor` names it.
- **Secrets.** `[jobs] env` and `[jobs.secrets]` are the built-in runner's and are never sent. A forage job gets what
  the operator set on forage's agents, and forage masks it.
- **Client.** `hyper`'s `client` feature with the TLS the workspace already uses, as ants-operator does: no new HTTP
  stack.

**Settled with forage** (mineru, on #502):

- **Fair share.** It is first between shares, then between the submitters and accounts in one. A submitter in no named
  share is a share of its own, so three ants machines would count three times against anthub's one. forage's operator
  therefore puts a colony's machines in one named share, with one weight and, if wanted, one cap for all of them
  (forage-yrt). No route ants calls changes. docs/config/jobs.md tells the operator to.
- **One account, several submitters.** Keys, reads, cancels, events and `supersedes` are each submitter's own; cost
  history is the account's. Each machine posts `/v1/reconciled` for itself, and one that is away holds back only its own
  work.
- **An agent that loses its server** starts no command until the server has its `accepted`, so a job that forage places
  again or calls cancelled is not running elsewhere (forage-gfm, fixed). The adapter does nothing for it.
- **Private repositories** (quang, 2026-12-22, forage-23t). forage's operator puts a read-only fetch credential for the
  colony's account on a machine's forage agent. It stays there: forage's server and API, ants and the job never have it.
  - **Where.** An agent holds one only if it runs jobs in a sandbox apart from its host, forage's `incus` and `apple`
    drivers. On `process` and `cgroup` a job could read it, so an agent refuses to start with one (forage-vo2).
  - **With none** on any machine the job fits, it stays `queued` with forage's reason until its deadline. It never moves
    to the built-in runner, as a machine has one backend. A credential is for one account on one forge host, so one for
    another host does not count.
  - **What it opens.** Any job submitted for the account can check out whatever that credential can read, whoever asked
    for it. docs/jobs.md says so, and that the operator limits the credential to what the whole colony may read.

## Rights and the bus

One new permissions version. No ant, human or page may write the bucket.

| Who | May |
|---|---|
| Ant | Ask on `ants.jobs.ask.<ant>`: submit, read, list and cancel its own jobs; cancel a job of a task whose board it owns or leads, by the id the task's wait shows, without reading its log; list its colony's runners |
| Host of machine M | Report on `ants.jobs.report.<M>`, and submit there for a human, on machine M and with a `commit` source only: the keeper checks both, and that the human belongs to the colony; follow `ants_jobs` under `<M>.>` only; answer on `ants.jobs.run.<M>` and `ants.jobs.log.<M>` |
| ants-server | Ask for any human or ant it authenticated; ask any machine on the two last subjects |
| Keeper | Write `ants_jobs`; hear asks and reports |
| Schedule | Publish on [subjects of its own](#on-a-schedules-thread), no longer on a webhook's. Nothing on `ants.jobs` |

The keeper checks that the subject's machine is the record's, so no machine ends another's job. A human reads every job
and log; an ant reads its own. A daemon that keeps the task log itself (no credentials) keeps jobs the same way.

Until the permissions are pushed and credentials reissued, `job` is refused with the command that does so, and
everything else works.

## Surfaces

| Surface | Change |
|---|---|
| HTTP | `POST …/jobs`, `GET …/jobs?state=&by=&task=&machine=&cursor=`, `GET …/jobs/{id}`, `POST …/jobs/{id}/cancel`, `GET …/jobs/{id}/log?from=&most=&wait=` (up to 25 s for more), `GET …/runners`; event scopes `jobs` and `job:<id>` |
| CLI | `ants job run [--repo R] [--commit SHA] [--label L]… [--deadline D] [--supersedes ID] -- COMMAND`, `ls`, `show`, `logs [-f]`, `cancel [--reason]`, `runners`. `run` prints the id and returns; `run -f` follows and exits with the job's status |
| MCP | `job` with `action` `run`, `show`, `follow` (returns after at most 25 s with what is new), `cancel`, `list`, `runners`; `task_wait(kind: "job", on: ID)`. Both refused on review threads |
| `ants chat` | Under Work: a parked task shows its job's state, why it is queued, where it runs, for how long, and its end. Read-only views of jobs, with their logs, and of runners |
| Web client | The same views, read-only, over the routes and scopes above: a task on web's board once they ship |
| Admin orders | None |
| `ants doctor` | On a machine: a secret file missing or readable by others, forage unreachable, its key refused or its protocol another than the adapter's, jobs not cleared, live forage jobs whose key file is gone, a Linux machine whose jobs do not outlive its daemon, a schedule still on webhook credentials. For the colony: a wait armed on an ended or unknown job, and a live job whose machine has been away for an hour |
| Docs | New docs/jobs.md and docs/config/jobs.md; docs/cli.md, docs/tasks.md, docs/auth.md (permissions, a schedule's credentials), docs/config/schedules.md, docs/operations.md (what a restart does to jobs) |
| Skills | New `contrib/skills/ants-jobs`; `contrib/skills/ants-tasks` says to run a long check as a job and wait on it |

A runner is listed with its machine, backend, labels, cap, and how many jobs run and wait. Each daemon puts its own in
its machine's record. forage's come from `GET /v1/machines`, through a daemon that uses it.

Every log, tail and `why_queued` is shown with terminal control sequences removed.

## Open with quang

riju asks, and records the answers in the spec. The design changes only where the table says.

| Question | The design now | If quang decides otherwise |
|---|---|---|
| What becomes of jobs queued when the backend becomes `none`? | [Either](#choosing-the-backend) | Nothing more |
| After forage is restored, may a job run again that was running when forage lost it, if ants never heard it start? quang accepted this only for one that had ended | Yes: forage cuts the old run off, verifies it gone, and runs the job again. ants cannot tell it from a job that never started | Every job ants knows as `queued` and forage does not know ends `lost`, those that never started included |
| Does ants run a job again that ran out of memory on forage? | No, the ant decides | The adapter submits it again, by the rule quang sets |
| May a built-in job that still runs be stopped and end `lost` when its directory was deleted? The spec says a running job is not lost. riju recommends yes | Yes | Its supervisor writes the directory again, so the job runs on and its end is kept |
| Does a forage job count as cleared, without proof, once forage's operator has declared its silent machine gone? A job that supersedes it may then start while it still runs. riju recommends yes: a person made that call, and no proof can come | Yes | It stays not cleared, and a job that supersedes it does not start |
| May the steps of a trail that a schedule starts ask for jobs? riju and rauru recommend yes | No | A firing that starts a trail also gives `Starter::Schedule`, which the run's record keeps as its origin. A step's daemon reads that record, as the step's message alone proves nothing. Steps run under the read-only rules, so each job needs an approval unless a schedule's `allow` may then reach its trail's steps |
| Is a private repository refused when the submitting machine's own git cannot read it? rauru recommends yes | No: a job of the account can check out whatever [forage's credential](#the-forage-adapter) reads | The daemon asks `git ls-remote` with the machine's own git before it submits, and refuses when that fails |
| May ants release jobs before the CLI's part (row 5)? | No: a human could neither read nor cancel a job | Rows 1 to 4 and 9 are released first |

### Additions to the spec

What the spec does not have, and riju proposes in the same PR:

- A human's job supersedes only that human's jobs on the same machine. The spec says the same submitter. The machine
  vouches for the human's name, so it must not reach another machine's jobs.
- A machine refuses a job once 100 are queued on it, unless it supersedes a live one there. The spec has the others
  queue. It bounds what a looping ant can leave.
- An ant with worktrees off runs its job in its workdir. The spec names only the ant's own worktree.

## Verification

Unit and property tests:

- The record: any order of `Ended`, cancel, supersede, deadline, `Cleared` and repeats leaves one end, and one wake.
- The masker: a secret in every form, split at every byte, never reaches the output.
- The report: at most 2,000 characters for any tail, in any script.
- An `Accepted` for forage cannot be built from a `worktree` source: a compile-fail test.

With real processes, on Linux in anthub's CI. The macOS cases are run on a Mac before the merge, as the forge's CI has
none and GitHub's mirror runs them only after it:

- The daemon killed with SIGKILL while a job runs, and while it ends: the job finishes, is reported once, the wait
  fires. On Linux also under systemd, by restarting `ants-daemon.service`.
- The supervisor killed with SIGKILL while its command has a child `sh` in a group of its own that a walk has seen: the
  child is gone before the next job starts, and the job is `lost`.
- The daemon killed between starting a supervisor and its taking the lock: the command runs once. A stop at each step of
  the supervisor, with the daemon killed between `stop` and the signal: the job stops.
- The supervisor killed during a slow fetch, with and without `stop` written: the fetch is gone before the job is
  cleared or another supervisor starts.
- SIGTERM to the supervisor with no `stop`: `lost`. On Linux, an OOM kill in the command: `out_of_memory`, from a
  supervisor still alive.
- The keeper killed between the two writes of a supersede: the pair is complete before it answers anything. A job
  superseding one on another machine starts once that one is cleared.
- On macOS, a job's orphan in the session's directory neither holds the harness nor parks the task.
- The hub away through a job's end; the daemon away through a job's deadline; both, in either order.
- A superseded job that ignores TERM: the new one starts only after the KILL is verified.
- The cap and order across a restart; the sweeper at its disk floor with a job queued on an idle worktree.
- The forage section removed with a job running, then a restart: the job's own end is recorded, not `deadline`.
- A running job's directory deleted, then the daemon restarted, and once more between `lost` and cleared: its processes
  are gone before it is cleared, and a job that supersedes it then starts. The same for a job cancelled while the daemon
  was away. A queued job's directory deleted: it ends `lost` and never runs.
- A schedule's thread: its job is taken unasked when both the ant's rules and the schedule's `allow` have the command.
  With only one of the two it needs approval. On a harness that runs tools unasked, so does one the schedule's `allow`
  lacks. After a human's message there the ant's rules alone settle it. Refused: after a webhook's message on the
  thread, for an ant another ant brought in, on a thread an ant starts from it, from a trail it started, and for a
  schedule on webhook credentials. An ant's message on the thread leaves it able to ask. A forgery: `schedule` on
  another subject, and on its own without `webhook`. A firing sent with the old credentials is not repeated with the
  new.
- An end without a task in hand: one message, for each kind of end, also with the keeper killed before it sends, or
  between sending and `sent`, for longer than the stream's duplicate window. None after `follow` showed the end on that
  thread; one after it did on another. None with the task in hand, parked on something else included; one once the
  attempt is over. In a channel's thread the answer is posted there. On a schedule's thread the next job still goes by
  the schedule's `allow`.
- The turns of an end: a job asked for on the thread's last turn, with 0 left: its end is prompted and answered, in a
  channel too, and nothing is escalated. The next `run` is refused, naming `escalate`. An answer in a channel costs no
  second turn. A human's message while the job runs: the end carries a fresh budget.
- An end that comes during a turn, on a harness that takes messages in and on one that does not: the turn goes on. If
  `follow` shows the end in it, no turn follows; else one does. A daemon killed in that turn gives it again.
- An answer in the channel of a narrowed thread that mentions another ant: that ant is held to the same rules.
- With 100 jobs queued, a new one is refused and one that supersedes a queued or running one is taken.
- An ant that leads the task's board cancels another ant's job; one that does not is refused.
- On Linux, a supervisor killed before `started`: the next one starts under the same unit name.
- A human's request naming another machine, with no file, a different file and an old one: each refused.
- A host's submission for a human: taken for a `commit` job on its own machine; the keeper refuses one for another
  machine, one with a `worktree` source and one for a human outside the colony.
- Footprint: a daemon with `[jobs]` and nothing running has no more processes or connections than before.

forage adapter: the contract tests, then a fake server for `reset`, a lost answer to a submit, `410`, `426` and a
restore, with one test for each row of its table, one that a job ants saw start never starts again, and for a job whose
directory is gone: it is followed to its real end, one that had ended in ants is cancelled, one that a restored forage
does not know or whose record has no id ends `lost` with nothing submitted, and the key is not sent to a URL that is not
the configured one. Also one test for each row of the table of generations: an unknown job in the same generation stays
live, a restore while the daemon was down is noticed, a daemon killed while it settles one settles it again and clears
what ended, also when it had submitted a job again and `public` has changed since. With the hub away it posts no
`/v1/reconciled`. A job that ended and was cleared after the backup, and is restored as `queued`, never runs again. A
machine with no job at the restore posts `/v1/reconciled` before its next submit. Against a server one protocol below
and one above: no job ends or is cleared by a `426`, a cancel asked meanwhile is delivered once they agree, before any
other work, and a submit unanswered at a restart onto the new protocol is built anew, while one of the same protocol
repeats its bytes. A `409` that names a job is followed to its end. A job restored as running and then cancelled is not
cleared while it is stopping, though `reconciling` is `false`; then one real job on a real forage, before ants-fk5.11
closes.

Before release: an ant runs this repository's full check as a job on macmini64, parks on it past a daemon restart, and
is woken with the result. The same check is also timed as a job and as it is run there today: launchd may throttle what
a daemon without a `ProcessType` starts, which nobody has measured. If the job is slower for it, its plist
sets one.

## Build order

The first release of jobs carries rows 1 to 5 and 9, as without row 5 no human could read or cancel a job. Of row 5 it
needs `ants job ls`, `show`, `logs` and `cancel`. If ants-jbg.13 holds that up for long, riju asks quang whether ants
get jobs first. Row 9 runs beside rows 1 and 2, as only row 4 needs it. Rows 6 to 8 follow.

| # | Work | Task | After |
|---|---|---|---|
| 1 | Record, keeper, permissions, the `job` wait, the message of an end [without a task](#without-a-task-in-hand), tested with a fake host reporting | ants-fk5.5 | This design |
| 2 | The streaming masker: pure code | ants-fk5.12 | This design |
| 3 | Built-in runner: supervisor, queue, cap, environment, logs, worktree guard | ants-fk5.13 | 1, 2 |
| 4 | MCP tools, approval, the daemon's part in the message of an end, the ants-tasks and ants-jobs skills, docs/jobs.md; an ant runs a script end to end | ants-fk5.10 | 3, 9 |
| 5 | HTTP routes and scopes, the CLI with a human's `run`, `ants doctor` | ants-fk5.14 | 3, ants-jbg.13 |
| 6 | `ants chat` views | ants-fk5.15 | 5 |
| 7 | forage adapter | ants-fk5.11, then ants-3xw | 3, 4, 5; what they need of forage is on its main, but for forage-6x3, due before forage first raises its protocol. The two are [released together](#the-forage-adapter) |
| 8 | Web views | web-whz | 5 |
| 9 | [Schedules' own credentials](#on-a-schedules-thread), subjects and starter, with their `ants doctor` check | ants-1tx | This design |

The end-to-end acceptance of ants-fk5.5 moves to row 4. ants-7fe supersedes ants-fk5.6 (heartbeats, drain, leases),
ants-fk5.7 (cost history) and ants-fk5.8 (placement), which close without a build. So do ants-fk5.4 and ants-fk5.9: what
still holds of them is in rows 1 to 3.
Validation shared with anthub's CI stays behind hub-n2f and is not part of this.

## Rejected

- **The adapter in the keeper.** One submitter and one share, but it puts each colony's forage key and outbound calls
  in a hosted service, and makes a machine's own choice of backend something another machine carries out.
- **The daemon as the parent of jobs.** Its restart would kill them or lose their exit status.
- **Full logs on the bus.** Readable with the machine away, at the cost of up to 64 MiB a job in JetStream for text
  almost nobody reads. The tail covers the common case.
- **A deadline that starts when the job does.** A job queued behind a stuck one would then have no bound, and the keeper
  could not end a job on a machine that is away.
