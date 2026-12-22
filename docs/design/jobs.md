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
   gone, also after the keeper recorded its end.
4. **Nothing runs twice.** A job is started at most once. A job whose start is uncertain is looked for, never restarted.
   One exception, accepted by quang for forage (its `docs/spec/operations.md`, forage-1qx): forage is restored from a
   backup, and a job started after that backup without ants ever hearing of it.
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
| `command`, `labels`, `deadline_at` | The command as one string, as the ant's shell tool takes it |
| `state` | `queued`, `starting`, `running`, or an end |
| `why_queued` | Free text from the backend, such as `2 jobs ahead, cap 1` or forage's reason |
| `runner` | The machine it runs on: its own, or the one forage picked |
| `end` | `{ how, at, exit, wall_ms, usage, tail, reason, by, superseded_by }` |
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

The MCP tool `job` with `run` takes the command, the source (default: the session's worktree), labels, a deadline and
`supersedes`. The daemon, in this order:

1. Refuses on a review thread, and on a thread that works or worked on a task of untrusted origin. Threads a webhook or
   a schedule started are [open](#open-with-quang).
2. Picks the backend ([below](#choosing-the-backend)). Refuses if it is `none`, if a label was not given to this
   machine (built-in), or if 100 jobs are already queued here
   ([an addition to the spec](#additions-to-the-spec)).
3. Settles the command by the ant's `allow` rules as if the ant ran it in its shell. What they do not settle becomes
   an ordinary approval request, and the tool call waits for it as any tool call does. Nothing is recorded until then.
   Where the ant's harness runs tools unasked, so does this.
4. Writes `jobs/<id>/spec.json` in its state directory and syncs it. From here the sweeper keeps the worktree.
5. Asks the keeper to record the job, under the ant's own credentials. The keeper repeats the checks it can make itself
   (untrusted task, right to supersede), and answers with the record.

A refusal at 5 removes the directory. With no answer the tool says so and names the id; asking again with it is safe.

At start and on every reconnect the daemon compares its directories with its machine's records:

| Directory | Record | Then |
|---|---|---|
| yes | live | Carry on: queue it, or reattach to its supervisor |
| yes | none, and the keeper answered | Kept for 10 minutes from its writing, for a request still on its way, then removed |
| no | `queued` | The directory is written again from the record, and the job queued |
| no | `starting` or `running` | `lost` |
| yes | ended | Stop what still runs, verify, report it cleared |

### A human

`ants job run` works on a pushed commit only: the spec's other source is an ant's own worktree. It must reach the daemon
of the CLI's own machine, and a machine name in a request proves nothing. So the CLI leaves the proof where only that
machine's user can write:

1. The CLI finds the daemon's state directory from the machine's config, and is refused at once with no daemon there.
   It writes the full request to `jobs/asked/<id>.json`, mode 0600.
2. It sends `POST /v1/colonies/{c}/jobs` with the request and the machine's name. ants-server authenticates the human
   and forwards it to that machine's daemon.
3. The daemon takes it only if its own `jobs/asked/<id>.json` holds the same bytes, then deletes the file and submits
   under the machine's host credentials, naming the human. A file older than 5 minutes is deleted unread.

A host can therefore name a human falsely, but only for a job on its own machine, which its operator controls anyway.
The keeper lets a job submitted this way supersede only jobs of the same human on the same machine
([an addition to the spec](#additions-to-the-spec)).

### Deadline

One deadline, counted from submission and including time queued: it is when the waiting task hears at the latest, and
the one rule the keeper can apply while a machine is away. Default `6h`, at most `7d`, both in config. That it starts at
submission is [open](#open-with-quang). A job that never started says so in its end's `reason`.

- The supervisor stops the command at the deadline by the machine's clock, and the daemon reports the end `deadline`.
- The keeper records `deadline` itself 60 s later if it has heard nothing, so that a machine at work reports the usage
  and tail, and an absent one does not hold the job open.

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
// Each sends `JobReport`s: Queued{why}, Started{runner}, Ended{..}, Cleared.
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
- **They end** (ganondorf): the daemon reports `cancelled` for each job of its machine the record shows `queued`, with
  its machine as `by` and `backend set to none` as `reason`, and the keeper accepts that from the job's own machine
  only while the job is `queued`. It then stops them like any cancelled job. forage has no cancel that spares a job
  just started, so one that starts in that moment is stopped too.

## The built-in runner

### One supervisor per running job

`ants-node job-supervisor <directory>` is a hidden command of the same binary. It lives exactly as long as its job. The
daemon starts it when a place is free, in the order the keeper recorded the jobs, and it:

1. Takes an exclusive lock on `jobs/<id>/lock` and holds it for life: a held lock means it is alive.
2. For a `commit` job, fetches that commit at depth one into `jobs/<id>/work`, with the git setup reviews' checkouts use
   (`checkouts.rs`). Failing to is `start_failed`.
3. Writes `started` and syncs it, then starts the command through the shell (`/bin/sh -c`, `cmd /C` on Windows).
4. Masks and writes the log, and samples usage where the platform does not count it.
5. On the command's exit, at the deadline, or on being told to stop: TERM to what is left, 10 s, then KILL.
6. Verifies the processes gone, writes `end.json` to a temporary file, syncs it, renames it and syncs the directory.

The daemon watches the supervisor's process with `ants_process::wait` and reads `end.json` once it exits. After a daemon
restart the lock tells which supervisors live, and the daemon watches those again. The sweep of what harnesses left
running (`leftovers.rs`), at a session's end and at the daemon's start, never touches a supervisor or what it started:
they carry the job's tag and not a harness run's.

| | Linux | macOS | Windows |
|---|---|---|---|
| Outlives the daemon | A transient user service, `ants-job-<id>`: `ants-daemon.service` kills its own cgroup at exit (`KillMode=mixed`) | A session of its own: launchd kills only the daemon's process group | A detached process |
| Holds the job's processes | The unit's cgroup | A process group, the job's tag in the environment, and the descendants walked every 2 s, as `harness/native/leftovers.rs` does | A job object that kills on close |
| Proof they are gone | The cgroup is empty | No process in the group, with the tag, or walked before is alive | The job object is empty |
| Usage | The cgroup's counters | CPU and disk sampled every 2 s, with `wait4` for the command; peak memory of the sampled tree | The job object's counters |
| `out_of_memory` | `memory.events` | Never said | Never said |

Linux without a user service manager uses the macOS way. On macOS a program that detaches between two walks, and hides
its environment as Apple's own do, can escape the check. That is the known limit of the platform, stated in
docs/jobs.md.

**When the supervisor is gone without an `end.json`:** the daemon stops whatever of the job is left, verifies it, and
reports `lost` with what it knows. If it cannot verify, it keeps the place and the worktree, retries every minute, and
`ants doctor` names the job. After a reboot nothing is left, so the job is `lost` at once. A directory with no `started`
and no lock held never ran its command, and stays queued.

### Environment and secrets

The command starts with a cleared environment: `HOME`, `USER`, `LOGNAME`, `SHELL`, `PATH`, `LANG`, `TMPDIR`, the tag
`ANTS_JOB_ID`, then `[jobs] env` and `[jobs.secrets]`. It gets nothing of the ant's or harness's `env`, and a request
cannot add variables: the command sets its own.

Every secret's value is masked before a byte reaches the disk: as it is, line by line when it has several, and
URL-encoded and in base64. The masker holds back as many bytes as the longest form less one, so a value split between
two writes is still caught. That is new: `secrets/redact.rs` masks whole texts only. Its known token patterns are
applied line by line as well. A secret shorter than 8 characters fails the config, as masking it would mangle the log.
A job that transforms a secret in another way can still print it.

The built-in runner is no sandbox. A job runs as the daemon's user and can read what the ant's own shell can, which is
why jobs from untrusted work are refused.

### Logs

`jobs/<id>/log` holds stdout and stderr as they came. Past 64 MiB the oldest half goes and offsets keep counting, as
forage's do. The log and the directory go `keep_logs` after the end, at once for a `work` checkout whose processes are
gone. Reads go to the daemon of the machine that submitted the job, for forage's jobs too, as only it holds the key.
**While that machine is away the full log cannot be read;** the record, with its tail, can. This narrows the spec and is
[open](#open-with-quang).

### Worktrees

A directory in `jobs/` whose job uses a worktree and is not cleared is one more guard under "Never touched" in
[worktrees.md](worktrees.md#never-touched-protected-from-normal-sweep-cap-and-floor). It is read from disk, so it holds
with the hub away. The per-ant cap, the disk floor and the removal of build outputs respect it as well.

## The end, and what comes after it

All of these are one append by the keeper, the first to arrive winning:

- **Ended.** The daemon reports it, with the credentials of the job's machine, until acknowledged.
- **Cancelled.** By the submitter, the owner or a lead of the task's board, or an admin, and by the job's own machine
  only if quang chooses that for [queued jobs under `none`](#open-with-quang). The end is recorded at once, and the
  daemon then stops the job. With the daemon away, it sees the ended record when it is back and stops the job then.
- **Superseded.** The new job and the old one's end are recorded together. The new one names the old in `after`, and
  is not started, on whichever machine, until the old one is cleared. If the old one already ended, nothing is
  superseded and the new job simply runs. Only the same submitter may, and a job is superseded once.
- **Deadline**, as [above](#deadline).
- **Lost.** Only the job's own daemon says so.

`Cleared` may follow with the usage and tail of a job the keeper ended. It changes neither the end nor anything a task
was told. An exit status arriving after the end is logged and dropped.

## The `job` wait

`WaitKind::Job`, its `on` the job's id. The ant must be the submitter: the task waits on its own job.

- **Fired by the keeper**, which holds both records. After any job's end it fires the waits armed on it, and on
  setting a wait it looks at the job first, so a job already ended fires at once. At its start and every 60 s it
  checks every armed `job` wait again, which covers a crash between the two appends. The ant's daemon need not be up.
- **Outcome.** `succeeded`, `failed`, `out_of_memory` and `start_failed` fire it. `cancelled`, `superseded`, `deadline`
  and `lost`, and a job no longer known, end it as `cannot_fire`, naming which and why, and the job that superseded it.
- **The report** is the wait's `output`, at most 2,000 characters in all: how it ended (past its deadline: whether
  it ever started), exit status, duration, usage,
  the command `ants job logs <id>`, then as much of the tail as fits, fenced and introduced as output, not
  instructions. The tail is cut first, from its start.
- **Deadline.** By default the job's own plus 10 minutes, so also longer than a day. It ends the wait and not the job.
- The dispatcher wakes the ant as for any wait. Existing wake ids keep a repeat from waking it twice.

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
| `source` | `repo { id, url }`, `sha`. The URL is `https` and holds no credentials; an SSH remote is refused, naming that. `public: true` when `git ls-remote` without credentials can read it; else forage needs its operator's fetch credential |
| `task`, `by` | `annotations` |
| `command` | `command: ["/bin/sh", "-c", …]` |
| `labels` | `requirements.labels`, an OS or architecture included: `os` and `arch` are not sent. forage's operator gives its machines the same label names, and a job naming none may run on any OS |
| `deadline_at` | `deadline`, which forage reads as the latest start, and `requirements.timeout`, the whole time allowed. The adapter cancels at `deadline_at`, since neither alone bounds both |
| `after` | `supersedes` when the older job is this machine's in forage; else the adapter submits once it is cleared |
| Command, whitespace normalized, as a digest where it is over 500 characters | `cost_key` |

| forage state | ants |
|---|---|
| `queued`, `placed` | `queued`, with forage's reason |
| `starting`; `running` | `starting`; `running`, with forage's machine as `runner` |
| `succeeded`, `failed`, `cancelled`, `superseded`, `lost`, `start_failed` | The same |
| `timed_out`, `expired` | `deadline` |
| `oom_killed` | `out_of_memory`. ants does not retry; the ant decides |
| `redeeming`, `declined` | Lease mode only: logged as a contract error |

- **Following.** One `GET /v1/events` stream while this machine has a live forage job, none otherwise. On start, on
  reconnect, on `reset` and every 60 s it reads `POST /v1/jobs/batch` for its live jobs, which is what decides.
- **Not reachable.** Submitting is retried by key until the deadline, the job staying `queued` with the reason. A
  timeout or a 5xx is never an answer about a job.
- **forage restored from a backup.** Seen by its generation changing on any answer. Before it posts `/v1/reconciled`,
  which lets forage place this machine's work again, the adapter settles each job by what ants knows and what forage
  now reads:

  | ants knows | forage reads | The adapter |
  |---|---|---|
  | Ended, or superseded | Not ended | Cancels it again |
  | `starting` or `running` | `queued` | Cancels it and ends it `lost`: forage forgot the start and would run it again |
  | `starting` or `running` | Unknown | Ends it `lost`, and does not submit it again |
  | `queued` | Unknown | Submits it again under its key, with its `supersedes` |
  | Anything else | Anything else | Follows it as before. The first end ants recorded stays |

  An old sandbox may still be stopping then, and forage has no job left to read it from. So a job this table ends, or
  one ended before but not yet cleared, is reported `Cleared` only once `GET /v1/version` says `reconciling: false` in
  the new generation. That matters most when its successor runs on the built-in runner, which forage does not hold
  back. forage's own job id may change by a new submit, so it is kept in the job's directory and never in the record.
  Built as ants-3xw, after forage-1qx and forage-2fm, whose hold is not on forage's main yet.
- **Contract.** A pinned copy of forage's `openapi.yaml` is in the tests, and every request and answer is checked
  against it. The adapter speaks its own protocol and the one before, and turns `426` into a doctor failure naming
  which side to upgrade.
- **Secrets.** `[jobs] env` and `[jobs.secrets]` are the built-in runner's and are never sent. A forage job gets what
  the operator set on forage's agents, and forage masks it.
- **Client.** `hyper`'s `client` feature with the TLS the workspace already uses, as ants-operator does: no new HTTP
  stack.

**Settled with forage** (mineru, on #502):

- **Fair share.** It is first between submitters, so three ants machines get three shares against anthub's one. forage
  adds a share that a group of submitters holds together, with caps of its own (forage-yrt), and no route ants calls
  changes. Until then an operator can set anthub's weight to the number of ants machines, which is exact only while
  all of them have work waiting: with one of three queueing, anthub gets 3 to 1.
- **One account, several submitters.** Keys, reads, cancels, events and `supersedes` are each submitter's own; cost
  history is the account's. Each machine posts `/v1/reconciled` for itself, and one that is away holds back only its own
  work.
- **Private repositories.** forage's design has its operator put one read-only fetch credential for the account on its
  agents, for one forge host. ants needs no second host today. forage's spec has not confirmed it, so it is
  [open](#open-with-quang).

## Rights and the bus

One new permissions version. No ant, human or page may write the bucket.

| Who | May |
|---|---|
| Ant | Ask on `ants.jobs.ask.<ant>`: submit, read, list and cancel its own jobs, and list its colony's runners |
| Host of machine M | Report on `ants.jobs.report.<M>`; follow `ants_jobs` under `<M>.>` only; answer on `ants.jobs.run.<M>` and `ants.jobs.log.<M>` |
| ants-server | Ask for any human or ant it authenticated; ask any machine on the two last subjects |
| Keeper | Write `ants_jobs`; hear asks and reports |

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
| `ants doctor` | On a machine: a secret file missing or readable by others, forage unreachable, its key refused or its protocol too old, jobs not cleared, live forage jobs whose key file is gone. For the colony: a wait armed on an ended or unknown job, and a live job whose machine has been away for an hour |
| Docs | New docs/jobs.md and docs/config/jobs.md; docs/cli.md, docs/tasks.md, docs/auth.md (permissions), docs/operations.md (what a restart does to jobs) |
| Skills | New `contrib/skills/ants-jobs`; `contrib/skills/ants-tasks` says to run a long check as a job and wait on it |

A runner is listed with its machine, backend, labels, cap, and how many jobs run and wait. Each daemon puts its own in
its machine's record. forage's come from `GET /v1/machines`, through a daemon that uses it.

Every log, tail and `why_queued` is shown with terminal control sequences removed.

## Open with quang

riju asks the first four and records the answers in a follow-up spec PR; tulin settles the last with riju
(forage-23t). The design changes only where the table says.

| Question | The design now | If quang decides otherwise |
|---|---|---|
| May a thread a webhook or schedule started submit jobs? riju recommends refusing a webhook's and allowing a schedule's, so a nightly check can be a job | As riju recommends | The check in step 1 of [submitting](#an-ant) |
| Does a deadline count from submission? | Yes | `deadline_at` is set at the start, and a second limit bounds the time queued |
| May the full log be out of reach while its machine is away? | Yes, the tail stays | Logs are also stored on the hub, with a size limit |
| What becomes of jobs queued when the backend becomes `none`? | [Either](#choosing-the-backend) | Nothing more |
| May forage's operator hold a fetch credential for private repositories? | Yes | On a forage machine they need the built-in runner, a new exception to one backend per machine |

### Additions to the spec

Two limits the spec does not have, which riju proposes in the same PR:

- A human's job supersedes only that human's jobs on the same machine. The spec says the same submitter. The machine
  vouches for the human's name, so it must not reach another machine's jobs.
- A machine refuses a job once 100 are queued on it. The spec has the others queue. It bounds what a looping ant can
  leave.

## Verification

Unit and property tests:

- The record: any order of `Ended`, cancel, supersede, deadline, `Cleared` and repeats leaves one end, and one wake.
- The masker: a secret in every form, split at every byte, never reaches the output.
- The report: at most 2,000 characters for any tail, in any script.
- An `Accepted` for forage cannot be built from a `worktree` source: a compile-fail test.

With real processes, on Linux, macOS and Windows in CI:

- The daemon killed with SIGKILL while a job runs, and while it ends: the job finishes, is reported once, the wait
  fires. On Linux also under systemd, by restarting `ants-daemon.service`.
- The supervisor killed with SIGKILL while its command has a child in a group of its own: the child is gone before the
  next job starts, and the job is `lost`.
- The hub away through a job's end; the daemon away through a job's deadline; both, in either order.
- A superseded job that ignores TERM: the new one starts only after the KILL is verified.
- The cap and order across a restart; the sweeper at its disk floor with a job queued on an idle worktree.
- The forage section removed with a job running, then a restart: the job's own end is recorded, not `deadline`.
- A human's request naming another machine, with no file, a different file and an old one: each refused.
- Footprint: a daemon with `[jobs]` and nothing running has no more processes or connections than before.

forage adapter: the contract tests, then a fake server for `reset`, a lost answer to a submit, `410`, `426` and a
restore, with one test for each row of its table and one that a job ants saw start never starts again; then one real
job on a real forage, before ants-fk5.11 closes.

Before release: an ant runs this repository's full check as a job on macmini64, parks on it past a daemon restart, and
is woken with the result.

## Build order

One release may carry 1 to 5 without 6. Nothing here waits for forage but 6.

| # | Work | Task | After |
|---|---|---|---|
| 1 | Record, keeper, permissions, the `job` wait | ants-fk5.5 | This design |
| 2 | Built-in runner: supervisor, queue, cap, environment, secrets, masking, logs, worktree guard | New, from ants-fk5.4 and ants-fk5.9 | 1 |
| 3 | MCP tools, approval, the ants-tasks and ants-jobs skills, docs/jobs.md | ants-fk5.10, split | 2 |
| 4 | HTTP routes and scopes, the CLI with a human's `run`, `ants doctor` | ants-fk5.10, split | 2 |
| 5 | `ants chat` views | ants-fk5.10, split | 4 |
| 6 | forage adapter | ants-fk5.11, then ants-3xw | 2, forage-ifp; ants-3xw also after forage-1qx and forage-2fm |
| 7 | Web views | On web's board | 4 |

ants-fk5.6 (heartbeats, drain, leases), ants-fk5.7 (cost history) and ants-fk5.8 (placement) are superseded by
ants-7fe and close without a build. Validation shared with anthub's CI stays behind hub-n2f and is not part of this.

## Rejected

- **The adapter in the keeper.** One submitter and one share, but it puts each colony's forage key and outbound calls
  in a hosted service, and makes a machine's own choice of backend something another machine carries out.
- **The daemon as the parent of jobs.** Its restart would kill them or lose their exit status.
- **Full logs on the bus.** Readable with the machine away, at the cost of up to 64 MiB a job in JetStream for text
  almost nobody reads. The tail covers the common case.
- **A deadline that starts when the job does.** A job queued behind a stuck one would then have no bound, and the keeper
  could not end a job on a machine that is away.
