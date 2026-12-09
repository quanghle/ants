# CI and gating

Status: accepted, 2026-12-09. Replaces the CI of `.github/workflows` run by `act`.

## Summary

A repo describes its checks in `.anthub/ci.toml`: each check is a shell command of the repo, run at a commit by a bare
runner chosen by label, optionally split into shards. The server decides what a merge needs (required checks, approvals,
approver groups) and moves `main` only through a merge queue that tests what is about to land: the pull request merged
onto `main` and onto every pull request ahead of it. `main`'s head is therefore always a tree whose required checks
passed. Superseded work is cancelled without being asked, results are reused for any commit with the same tree, and
secrets reach only checks of `main`, from the runner that holds them.

For an ant the flow is: push, `anthub pr create`, `anthub pr merge N --squash`, and wait. The pull request lands by
itself once reviewed and green; the author hears only when it lands or when something needs the author.

project repo's two workflows, about 230 lines of YAML, become 15 lines of TOML (see [project repo](#project-example)).

## Why

anthub's CI today queues one job per commit when the commit has `.github/workflows`, and the runner runs one command
(`act push`) for every job. A real project needs more, and project repo's `ci.yml` shows what GitHub-style workflows cost
when bent to fit:

- Jobs need different machines: browser tests on a VM with Playwright's browsers, the rest on a light runner.
- A 15-minute check is split into two shards on two machines, and a job has to say when both passed.
- Runs that are stale by the time a runner is free must skip themselves: a `fresh` job calls the forge's API to ask
  whether its commit is still `main`'s head, copied into two places.
- A pull request of documentation alone skips the check, and a `required` job exists only so the status name the branch
  protection asks for stays green when the check is skipped.
- Deploying the demo needs a secret and must not wait behind the tests of the same run.
- Merges land every few minutes while a check takes eight, so pull requests are tested on a `main` that has moved on, and
  `main` turns red after the fact; a watcher (`pr-blocked`) polls the forge to tell an author when to act.

## What other CI systems taught

| System | Taken | Left |
|---|---|---|
| GitHub / Forgejo Actions | Runner labels, a matrix (as shards), concurrency that replaces a run | YAML, marketplace actions run with the job's token, required status names |
| Woodpecker / Drone | A step is a command; filters by path; secrets only for some events | A container per step |
| sourcehut builds | A small file: where to run and what to run | No sharding, no labels |
| Buildkite | Agents chosen by tags; cancelling and skipping intermediate builds as a setting | Pipelines generated at run time |
| GitLab CI | `rules:changes`; `interruptible`; merge trains | The size of the configuration |
| Zuul | Gating: a speculative queue that tests each change on top of those ahead of it | Separate trusted and untrusted configuration projects |
| bors, Prow's Tide | "Not rocket science": `main` only moves to a tested tree; batches that land together | A bot outside the forge |
| Prow's OWNERS | Approval by groups of people, not only a count | Files of owners per directory |
| Nix, Bazel | A result belongs to its inputs: here, to the tree | Hermetic builds |
| Laminar | A job is a script kept with the code | No queue policy |

## Principles

1. **A check is a command of the repo.** No actions, no images, no YAML: what CI runs is what an ant runs before
   pushing, and `anthub ci run` runs it the same way on the ant's machine.
2. **The commit says how; the server says what counts.** `.anthub/ci.toml` is read from the commit tested, so a pull
   request can change its own CI. Which checks are required, who must approve, and the secrets are held by the server
   and by runners, where no pull request reaches.
3. **Runners are bare.** A runner runs commands on its own machine, and its labels name what that machine has. Isolation
   (a user of its own, a container, a VM) is the host's business, as it is today.
4. **`main` only moves to a tested tree.** Every merge goes through the queue.
5. **No work for what is stale.** A newer push replaces a pull request's run; only `main`'s newest head runs the checks of
   `main`; a tree already checked is not checked again.
6. **Answers ants can act on.** A failure names the check and the shard, carries what failed, and gives the command that
   repeats it. The author is told when the pull request needs the author, and not otherwise.
7. **No model in CI.** CI is deterministic and cheap. Ants act on its events; trails orchestrate ants, not builds.

## The file: `.anthub/ci.toml`

```toml
[check.test]
run = "scripts/check.sh"
runner = "project-ci-arm64"
shards = 2
timeout = "30m"
skip_if_only = ["design/review/**", "design/*.md", "README.md", "AGENTS.md", ".bd/**"]

[check.deploy]
run = "npm ci && npm run build && cd apps/demo && npx -y wrangler@4.163.0 deploy"
runner = "project-deploy-arm64"
when = "main"
secrets = ["CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ACCOUNT_ID"]
```

| Key | Default | Meaning |
|---|---|---|
| `run` | required | Run by `sh -c` at the root of a checkout. Its exit status is the result. |
| `runner` | `"default"` | The label a runner must have to take its jobs. |
| `when` | `"pull"` | `"pull"`: pull requests and the merge queue. `"main"`: each new head of `main`, after it moved. |
| `shards` | `1` | 1 to 16 jobs, each with `ANTHUB_SHARD=i/n`; the check passes when every job does. |
| `timeout` | `"30m"` | Up to `"6h"`, per job. |
| `skip_if_only` | `[]` | Globs (`*` within a path segment, `**` across them). A change that touches only matching paths skips the check, which counts as passed. Only for `when = "pull"`. |
| `secrets` | `[]` | Names of variables the runner adds from its own file. Only for `when = "main"`. |

A check's name is lowercase letters, digits and `-`. An unknown key, a key in the wrong kind of check, or a file that
does not parse is an error, which shows as a failed check named `ci.toml` carrying the message: a broken file blocks a
merge, never lets one through. A repo without the file has no checks.

## The rules of a repo

Held by the server, set by `anthub repo set`:

| Rule | Default | Meaning |
|---|---|---|
| `approvals` | 1 | Approvals of the current head, from neither the author nor whoever last pushed. As today. |
| `approvers` | none | Groups such as `impa` and `project-ci-*\|zelda`: each needs one approval of the current head from someone it matches. One approval counts for one group; `approvals` is the total. |
| `require` | every `pull` check | Names of the checks a merge needs. Once set, a check it names that is missing from the commit's `ci.toml` blocks the merge, so a pull request cannot delete its way past it. |
| `queue_depth` | 1 | How many queued pull requests are tested at once (1 to 64), each on top of those ahead of it. At 1, every commit of `main` is tested by itself. |

A reviewer's last verdict asking for changes still blocks, as do conflicts with `main`.

## What runs when

### A pull request

On opening, on each push and on `anthub ci rerun N`, the server makes the pull request's **trial**: its head merged onto
the current `main`, kept under `refs/anthub/trial/<number>`. Every `pull` check runs at the trial, not at the head, so a
result says whether the change works on `main`, not on the `main` it branched from. A head that conflicts with `main` gets
no trial; the conflict is the blocker.

When `main` moves, trials are not made again and their checks do not run again: with merges every few minutes that would
spend every runner on trials. `anthub pr show` says which `main` a result is against and how far `main` has moved since.
The queue is what tests the change on the newest `main`. If `main`'s move makes an open pull request conflict, its author
is told.

### The queue

See [the merge queue](#the-merge-queue). Only required checks run there.

### `main`

When `main` moves to a new head, every `main` check runs at that head. Checks of an older head of `main` that are still
queued or running are cancelled: a deploy ends at the newest commit and never publishes an older one after a newer.

### Results belong to trees

A `pull` check's result is kept for the tree it ran on, not the commit: its command comes from that tree, so the same
tree gives the same answer. A queue entry whose tree a trial already checked passes at once. This is the common case
when `main` has not moved since the trial, and it makes a quiet repo's queue free. `anthub ci rerun` forgets a result,
for a flaky test. `main` checks are actions, not facts about a tree, and are never reused.

### Skipping

For `skip_if_only`, the server compares the commit to its base: a trial to `main`, a queue entry to the entry ahead of
it. A change to anything under `.anthub/` never skips. A skipped check counts as passed without jobs; it is recorded
on the trial or queue entry, not reused as a tree result against another base.

### Replacing stale work

A check nothing waits for is cancelled: its pull request was pushed to, closed or merged, its queue entry was rebuilt or
left, or its `main` head is no longer the head. A cancelled job's runner kills its command at the next heartbeat. A tree
two pull requests share is kept while either needs it. An unfinished tree check keeps a temporary Git ref to its
checkout commit, even after the numbered trial moves; the reaper prunes that ref once no unfinished check uses it.

## The merge queue

`anthub pr merge N [--squash]` **arms** the pull request: it records how to merge and returns at once, saying what it
still waits for. An armed pull request joins the queue the moment nothing blocks it (approvals, changes asked for,
conflicts with `main`, its trial's required checks having failed). It stays armed until it lands, is closed, or is
disarmed with `anthub pr merge N --cancel`; if it leaves the queue it joins again once ready. Calling `pr merge` on a
ready pull request joins the queue at once. `main` changes in no other way.

A failed entry needs a push or `anthub ci rerun N` before retrying. Pending trial checks can be reused in the queue
when the candidate has the same tree. A check skipped for a trial must still be evaluated against the candidate's base.

### Building

The queue is ordered by when each entry joined. For the first `queue_depth` entries, the server builds:

```
C0 = main
Ci = head of entry i merged onto C(i-1)     (squash: one parent, C(i-1); merge: parents C(i-1) and the head)
```

each kept under `refs/anthub/gate/<entry>`, with the commit message the merge will have. An entry whose head conflicts
with `C(i-1)` leaves the queue, its author told which entry ahead it conflicts with; still armed, it joins again when it
no longer conflicts with `main`.

### Testing

Each `Ci` runs the required checks of its own tree, skipping by its own change. With runners to spare, every entry runs
at once (Zuul). With few, the deepest entry runs first, since its pass lands every entry before it (bors's batch); after
a failure, the entry halfway between the last known pass and the failure runs next.

### Landing and blame

- **Landing:** when `Ck` passes, `main` moves from `C0` to `Ck` and entries 1 to k are merged, each with its own `Ci` as
  merge commit. `main`'s head is always a tested tree; when several entries land together, the commits between are not
  tested by themselves.
- **Blame:** when `Ck` fails and `C(k-1)` is `main` or has passed, entry k leaves the queue as failed, and its author gets
  the failure. When `C(k-1)` has not finished, the failure waits for it.
- After an entry leaves, every entry behind it is built again on the entry before it; checks of trees no longer wanted
  are cancelled.

Three entries A, B, C, one runner:

| Runs | Result | Then |
|---|---|---|
| C on B on A on `main` | passes | `main` moves to it; A, B and C merged. |
| C on B on A on `main` | fails | B on A runs next. |
| B on A | passes | A and B land; C is blamed and leaves. |
| B on A | fails | A runs next: if it passes, A lands, B is blamed, C is built again on A. |

### Leaving the queue

An entry leaves when it fails, conflicts with what is ahead of it, is pushed to (its approvals were of the old head),
gets a verdict asking for changes, is closed, or is disarmed. Its author hears why, except when the author did it.

### Standing interruption

The queue advances in `queue::advance`, run after every event that can move it (a job ending, a push, a review, an arm)
and by `pulls::refresh`. It reads git and the database and changes each by compare-and-swap, so it stands being cut
short and run twice:

1. A built `Ci` is recorded on its entry only if the entry's base is still `C(i-1)`.
2. Landing records `merge_sha` and the state `landing` on entries 1 to k first, then moves `main` from `C0` to `Ck`, then
   marks them merged and deletes their branches. Finding entries `landing`, `advance` finishes the landing if `main`
   holds `Ck`, else puts them back in the queue.
3. A push is spooled to a temporary file in the data directory before taking the queue lock. The lock covers
   `receive-pack` applying ref changes, refreshing their last pushers, and advancing the queue. Landing cannot see a
   newly pushed head before its pusher is recorded, and an incomplete upload does not hold the lock.
   The [push upload limits](../../README.md#push-upload-limits) bound that spool independently of the queue.

## Runners

```sh
anthub runner --label project-ci-arm64
anthub runner --label project-deploy-arm64 --secrets ~/.config/anthub/runner.env
```

A runner takes jobs of its labels (`default` when it gives none) and runs each on its own machine:

- **Checkout:** it keeps one clone of each repo in its cache directory, fetches the job's commit (trial and queue commits
  are fetched by id from hidden refs) and checks it out detached in a fresh worktree, removed after the job.
- **Environment:** the job's environment is cleared, then given `PATH`, `HOME`, `LANG`, `TMPDIR`, `DOCKER_HOST` and
  `XDG_RUNTIME_DIR` from the runner, and:

  | Variable | Value |
  |---|---|
  | `CI` | `true` |
  | `ANTHUB_REPO`, `ANTHUB_CHECK` | The repo and the check |
  | `ANTHUB_SHA` | The commit checked out |
  | `ANTHUB_BASE` | What it is compared to: `main` for a trial, the entry ahead for the queue, the previous head for `main` |
  | `ANTHUB_EVENT` | `pull` (trials and the queue, which share results) or `main` |
  | `ANTHUB_PULL` | The pull request's number, or empty for `main` |
  | `ANTHUB_SHARD` | `i/n` |
  | `ANTHUB_SUMMARY` | A file the command may write, a few lines saying what failed (4 KiB at most) |

- **Secrets:** the runner's `--secrets` file holds `NAME=value` lines and never leaves its machine. A job of `main` gets
  the names its check lists; a runner configured with secrets only takes jobs of `main` and refuses pull jobs. Run it
  under a separate user, container or VM from pull jobs. The runner replaces the values with `***` in logs and summaries.
- **Heartbeat:** every 10 seconds the runner sends the output since the last beat; the answer says whether to cancel. A
  job without a beat for 2 minutes is taken back and queued again, twice at most, then fails as "runner lost". This
  replaces the hour-long lease.
- **Timeout:** the runner kills the job's process group at the check's `timeout`, as it kills what a finished job left
  running.
- **Order:** queue jobs first (the front of the queue's window, by the order above), then `main`, then pull requests,
  oldest first.

Only members `runners` names in `anthub.toml` may take jobs and report results, as today.

## Logs

Logs are files in the data directory (`logs/<job>.log`), appended at each heartbeat and cut to their last MiB when the job
ends; the database keeps the state and the summary. `anthub ci log -f` follows a running job.

## Notifications

| Event | Who hears it |
|---|---|
| A pull request's check failed | Its author |
| Ready to merge, not armed | Its author |
| Left the queue, and why | Its author, unless the author caused it |
| Merged by the queue | Author, reviewers and commenters, as today |
| Conflicts with `main` since `main` moved | Its author |
| A `main` check failed | The authors of what `main` took in since its last passing `main` checks |
| Opened or pushed with a change to `.anthub/` | Reviewers, said in the notice they already get |

A failure carries the check, the shard, the duration, the summary the command wrote or else the last 40 lines of the log,
and the command that repeats it locally (`anthub ci run test --shard 2/2`). The output is fenced and marked as printed by
the code under test, and goes only to authors of code in that tree. Today's notifications leave the log out on purpose;
this design brings it in, since an ant can then act without asking for the log (see [settled questions](#settled-questions)).

`user = "*"` webhooks hear every event, as today.

## Commands

| Command | Does |
|---|---|
| `anthub repo set --approvals 2 --approvers impa --approvers 'project-ci-*\|zelda' --require test --queue-depth 3` | Sets the rules; `--clear-approvers` removes the groups and `--require-all` requires all pull checks again |
| `anthub pr merge N [--squash] [--cancel]` | Arms or disarms; says what it waits for or where it is in the queue |
| `anthub pr show N` | Adds each check's state and shards, the `main` its results are against, and its place in the queue |
| `anthub queue` | The queue: entries, their built commits, their checks |
| `anthub ci log (N \| --main) [--check NAME] [--shard I] [-f]` | A job's log; replaces `pr log` |
| `anthub ci rerun (N \| --main) [--check NAME]` | Forgets results and runs again; for N, on a new trial; replaces `pr rerun` |
| `anthub ci run [NAME] [--shard I/N] [--list]` | Runs checks of the working tree here, with the runner's environment and no secrets; `--list` shows the checks and which `skip_if_only` skips against `origin/main` |
| `anthub runner [--label L]... [--secrets FILE]` | Takes jobs; `--command` is gone |

## API

| Request | Body → answer |
|---|---|
| `POST /api/jobs/claim` | `{labels, main_only}` → a job: `id, claim, repo, sha, base, event, pull, check, run, shard, shards, timeout_ms, secrets` (names), or nothing |
| `POST /api/jobs/{id}/beat` | `{claim, log}` → `{cancel}` |
| `POST /api/jobs/{id}` | `{claim, success, log, summary}` |
| `GET /api/jobs/{id}/log?from=N` | The log from byte N |
| `GET /api/repos/{repo}/pulls/{n}` | Adds `checks` and `queue` |
| `GET /api/repos/{repo}/ci/main` | The latest main commit and its checks |
| `GET /api/repos/{repo}/queue` | The entries |
| `POST /api/repos/{repo}/pulls/{n}/merge` | `{squash, cancel}` |
| `POST /api/repos/{repo}/rerun` | `{pull, main, check}` |
| `PATCH /api/repos/{repo}` | `{approvals, approvers, require, queue_depth}` |

## Data

Only `TEXT` and `BIGINT`, nothing `NULL`, new tables in `TABLES` of `src/db.rs`. `jobs` is replaced; breaking is fine
before v1.0.

| Table | Columns |
|---|---|
| `repos` (added) | `ci_head`, `approvers`, `require` (lines of text), `queue_depth` |
| `pulls` (added) | `trial_sha`, `trial_base`, `trial_tree`, `trial_skips` (lines of text), `armed` (`''`, `squash` or `merge`), `armed_by`, `gate_failure`, `gate_conflict`, `gate_ready` |
| `trial_checks` | `pull_id`, `check_id`, references from trials to shared tree results |
| `checks` | `id, repo_id, scope` (`tree` or `main`), `key` (tree id or `main` commit), `sha, base, pull, name, command, label, shards, timeout_ms, secrets, state, summary, created_at, ended_at`; unique `(repo_id, scope, key, name)` |
| `jobs` | `id, check_id, shard, label, state, claim, beat_at, attempts, started_at, ended_at` |
| `queue` | `id, repo_id, pull_id, joined_at, state` (`queued`, `built`, `landing`), `sha` (`Ci`), `base` (`C(i-1)`), `skipped`, `missing`, `priority` |
| `gate_checks` | `entry_id`, `check_id`, references from queue entries to shared tree results |

States of a check and of a job: `queued`, `running`, `success`, `failure`, `skipped`, `cancelled`.

## Security

- Code of a pull request runs on runners, as today: run them as users of their own, in containers or VMs.
- Secrets stay in the runner's file and reach only jobs of `main`. Only the repository owner can create `main`; later
  code goes through the queue, approved by the approver groups and checked. Adding a secret's name to a `main` check is
  a change to `.anthub/`, which reviewers are told of.
- A pull request may weaken its own checks; it cannot drop a required one, and reviewers see the change to `.anthub/`.
- A result reused by tree trusts that the runner's machine has not changed under it; `anthub ci rerun` checks again.
- A runner that lies can pass anything, as today: only `runners` may report.

## Project example

The file at the top of [The file](#the-file-anthubcitoml), and:

```sh
anthub repo set --approvals 2 --approvers impa --approvers 'project-ci-*|zelda' --require test --queue-depth 3
anthub runner --label project-ci-arm64                  # each of the two VMs with the Playwright image
anthub runner --label project-deploy-arm64 --secrets runner.env  # the Cloudflare token and account
```

The flow of a specialist becomes: branch from `origin/main`, `scripts/check.sh`, push, `anthub pr create -t … -r impa
-r <peer>`, `anthub pr merge N --squash`, then work on the next issue; a notification says if the pull request needs its
author. `pr-blocked`, per-specialist Forgejo accounts and tokens, the `fresh` and `required` jobs and
`ci-changed-areas.sh` go away.

Throughput: the check takes about 8 minutes as two shards on the two VMs. With a queue depth of 3, a passing deepest
entry lands three pull requests in one round, up to about 20 an hour against the 15 that land now; a failure costs a
round or two more. Queue jobs come before trials, so feedback on new pull requests slows while the queue is busy; a third
VM would keep both moving.

## What goes away

- Jobs for commits with `.github/workflows`, and `act`.
- `anthub runner --command`, `pr log`, `pr rerun`, the hour-long lease.
- Merging at once: `pr merge` arms, the queue merges.
- Jobs for every push to `main` regardless of age.

## Not in this design

Caches beyond the runner's clone, artifacts, dependencies between checks, images and containers, schedules, tags and
releases, checks started by hand with inputs, queues for branches other than the default, a matrix beyond shards, and
runners without `sh`.

## Settled questions

1. **Log output in notifications to ants: brought in.** A failure carries the summary or the last 40 lines, fenced and
   marked as printed by the code under test, and goes only to authors of code in that tree. An ant that has to ask for
   the log spends a turn on nothing; the output is data, not instructions, as the skill already tells ants of comments
   and CI logs, and it reaches only those who wrote the code that printed it.
2. **The queue runs only required checks.** The queue's cost is runner time on the path to `main`; a check not required
   cannot block a landing, so running it there buys a result nobody waits for. Checks not required still run at the
   trial, where an author and reviewers see them.
3. **No setting refuses landing several entries at once.** A repo that wants every commit of `main` tested keeps
   `queue_depth` at 1, where each entry is built on `main` alone and lands alone. A separate switch would say the same
   thing twice.
4. **`queue_depth` defaults to 1.** Most repos land a few pull requests a day, where speculation buys nothing and results
   by tree make the queue free; at 1 every commit of `main` is tested, and blame needs no bisecting. A busy repo raises
   it, as project repo does to 3.

## Order of work

Each step lands with its tests in `tests/e2e.rs` and its part of `README.md` and `contrib/skills/anthub/SKILL.md`.

1. `ci.toml`, the `checks` and `jobs` tables, labels, shards, heartbeat and cancelling, logs, `ci run`, `ci log`; the
   workflows and `act` go.
2. Trials, results by tree, `skip_if_only`, replacing stale work, `main` checks with secrets and redaction.
3. Approver groups and `require`; arming and the queue, with landing, blame and its notifications.
4. project repo moves.
