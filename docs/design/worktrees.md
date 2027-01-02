# Design: When a worktree goes

Design for [docs/spec/ants.md](../spec/ants.md#when-a-worktree-goes), with [docs/spec/tasks.md](../spec/tasks.md#attempts)
and [docs/spec/colony.md](../spec/colony.md#the-life-of-an-ant) (anthub PR #9, `ants-app`; build epic `ants-vd4`). The
configurable floor and build outputs going before worktrees follow spec PR #297 (`ants-28a`).

## Problem and invariants

Before this change, each ant runs `Pool::prune_worktrees_every` once an hour and removes a thread's worktree only after
its session expires from `ants_sessions` (30 days), removing the directory unconditionally without checking for
uncommitted changes. On a busy machine, ended task attempts accumulate hundreds of worktrees with their build outputs
(`target/`, `node_modules/`), filling the disk while still risking silent loss of dirty worktrees once sessions expire.

This design replaces session-expiry-only pruning with a daemon-wide worktree sweeper governed by five invariants:

1. **Fail closed on loss or uncertainty.** No worktree is removed unless every uncommitted-change check and commit
   reachability check succeeds unambiguously. Any read error (NATS outage, git error, failed fetch, missing or outdated
   `pr-blocked` trail, unverified squash-merge) keeps the worktree and reports it in `ants doctor`.
2. **No forge HTTP client in ants.** GitHub and Forgejo pull-request merge checks reuse the saved `pr-blocked` trail
   under the ant's tool rules; Anthub merges arrive via durable `ANTS_FORGE` events consumed by `ants signer`'s task
   keeper and recorded on the task. Without any forge, pushed commits still work and unpushed commits are kept.
3. **No new NATS permissions for ants or hosts.** Every ant already holds direct-get rights on `TASKS_BUCKET` and
   `TASK_QUEUE_BUCKET`. Keeping merged-PR facts on `Task.links` in `TASKS_BUCKET` avoids granting daemons access to
   `ANTS_FORGE`, avoids a `PERMISSIONS_VERSION` bump, and survives `ANTS_FORGE`'s 7-day retention.
4. **Small footprint and fast reads.** One sweeper loop per daemon process (no per-worktree timers, no new crates:
   reuses `libc` and `windows-sys`), one `git fetch --prune` per unique repository per sweep, O(1) point lookups of
   `TASKS_BUCKET` for worktrees on disk, and cached sizes written by the sweep so `ants doctor` runs without walking
   worktrees or touching the network.
5. **No TOCTOU races with live prompts.** Slow work (disk walks, `git fetch --prune`, NATS reads, `pr-blocked` trail
   runs) never holds `Worktrees::changing` or `Repository::changes`. Every removal re-verifies live guards and git
   cleanliness under lock immediately before deleting. The final check also looks for processes in the checkout,
   independently of the harness. One walk is made under `changing`: of a single `target/` about to be deleted, which
   the deletion then walks anyway ([Build outputs before worktrees](#build-outputs-before-worktrees)).

---

## Sweeper architecture and cadence

### Process-level coordinator

Replace per-ant `Pool::prune_worktrees_every` (`crates/ants-daemon/src/daemon.rs`, `pool.rs`) with a shared
`worktrees::sweep::Sweeper` owned by the daemon process (created in `crates/ants-operator/src/serve.rs` alongside `Restarts` and
`Providers`, with a single-ant default in `daemon::run` for `ants daemon --ant` and tests).

Each served ant that has either active worktrees (`Worktrees::find`) or worktrees left behind after disabling
`worktrees = false` (`Worktrees::left_behind`) registers a handle (`RegisteredAnt`) on start and unregisters on drop
(reload, stop, or retirement):

- `ant: UserId`, `home: PathBuf`, `worktrees: Arc<Worktrees>`, `isolate: bool`
- A link to the harness pool to check for messages in hand, live prompts and watched or running background work, and
  to release idle harnesses.
- `tasks: Option<crate::tasks::Stores>` (None on buses without `TASK_QUEUE_BUCKET`)
- `trails: Option<Arc<dyn TrailChecks>>`, `allow: Vec<String>`, `unasked: bool`, `workdir: PathBuf`,
  `env: BTreeMap<String, String>` (the same remote-check context `tasks::waits::checker` uses)
- `cap_bytes: u64` (resolved `worktree_cap`, default 100 GB)

### Cadence and single-flight execution

- **Startup delay:** `INITIAL_SWEEP_DELAY = 30s`, letting ants in a multi-ant daemon register, connect, and finish
  `Attempts::settle_held` before the first cross-ant sweep.
- **Interval:** `SWEEP_EVERY = 15m` (reduced from 1 hour so ended attempts reclaim promptly and the disk floor reacts
  before concurrent builds exhaust free space).
- **Single-flight:** One sweep runs at a time inside the sweeper task. A `sweep_once()` entry point is exposed for
  tests.

### Four-phase sweep

Each sweep executes four phases across all currently registered ants:

1. **Discover, size, and fetch (no worktree locks held).**
   - List `<home>/worktrees/<thread>` entries per ant and load `<home>/worktrees.json`.
   - Measure disk usage per worktree in `tokio::task::spawn_blocking` (reusing cached `size_bytes` when
     `size_at >= last_active_at` and `now - size_at < 1h` and the thread has no live harness; always re-measuring
     otherwise).
   - Collect unique repositories by canonical `Worktrees::common` across ants that have at least one worktree on disk
     to evaluate, and run **one `git fetch --prune --quiet --no-tags` per remote of each unique repository** (taking
     `Repository::fetching`, `FETCH_TIMEOUT = 60s`), recording `fetched_remotes: HashSet<String>` per repository.
2. **Classify and verify (no worktree locks held).**
   - For each distinct NATS connection / JetStream domain among registered ants with a task board, scan
     `TASK_QUEUE_BUCKET` **once** (`stores.queue.scan(">", ...)`). This small bucket holds only open/due/live entries
     and yields:
     - every live attempt `(ant, thread)` (`DueReason::Running | Parked | WaitFired`), and
     - every task currently waited on by another live wait (`waited_on_tasks` and `review_wait_parents`, see below).
   - Resolve each worktree's `TaskId` from `<home>/worktrees.json` (performing a one-time `TASKS_BUCKET` `lasts(">")`
     backfill only if an ant has unindexed worktrees on disk, e.g., immediately after upgrading an existing machine;
     steady-state sweeps perform strictly point lookups `stores.last(&task_id)` for task worktrees on disk).
   - For worktrees eligible for immediate removal (ended attempts, >= 7 days idle no-task threads, expired sessions) and
     worktrees needed as cap/floor eviction candidates, run the "nothing would be lost" check (cleanliness, tips, remote
     reachability, and merged-PR verification when needed), then scan for processes outside the worktree locks.
3. **Delete build outputs, reclaim, enforce caps, and enforce the machine floor (short lock per deletion), in this
   order.**
   - On each filesystem below its floor, delete the cargo `target/` of worktrees nothing in flight keeps, idlest first
     across the ants on it, until the floor holds ([Build outputs before worktrees](#build-outputs-before-worktrees)).
     This comes before every removal, the normal ones of the next step included.
   - Remove eligible clean worktrees (ended attempts, >= 7 days idle no-task threads, expired sessions), whether or not
     the floor holds.
   - Enforce each ant's per-ant `worktree_cap` (idlest clean non-protected worktrees first).
   - Enforce the machine disk floor ([`[worktree_sweep]`](#machine-disk-floor-worktree_sweep)) per filesystem/mount
     across all registered ants on that mount: on one below its floor now, the build-output step once more, then
     eviction (idlest clean non-protected worktrees first).
   - Clean up only daemon-created orphaned branches `refs/heads/ants/<ant>/<thread>` that have no worktree directory
     on disk and hold no unpushed commits once their attempt ended or session expired. A private Git ref records
     ownership before creation; the branch reflog proves creation and distinguishes a hand-recreated branch. Check the
     main and linked worktree HEADs and detached rebase/bisect claims before deletion, without waiting for unrelated
     registrations' `gitdir` files. Reftable HEADs are resolved per worktree through Git with a timeout; their
     placeholder HEAD files do not prove a branch unclaimed. An unreadable claim is kept, as is a hand-named branch
     or an existing branch checked out but never created by the daemon. An empty thread directory left between
     creation and registration is removable without touching nonempty directories. Branches made before ownership was
     recorded, or whose creation reflog entry expires (90 days by default), need removal by hand if orphaned.
   - Immediately before each removal, refresh the harness's background work. Then acquire `Worktrees::changing`,
     recheck for work in flight using the recorded background work, release any idle harness on that thread, and
     re-verify git cleanliness. Under `Repository::changes.alone()`, record the branch in `<home>/worktrees.json`
     (`removed`), repeat the process scan just before deleting, and roll back the branch record if that scan refuses.
     The earlier scan is outside the locks; a process starting between checks still protects the checkout.
4. **Persist cache.**
   - Atomically write `<home>/worktrees.json` (write sibling temp file, `fsync`/rename) for each ant, carrying cached
     sizes, kept reasons, and the latest filesystem free-space snapshot for `ants doctor`.

---

## Eligibility and live-work guards

### Never touched (protected from normal sweep, cap, and floor)

A worktree for `(ant, thread)` is **never** removed — and never evicted for the per-ant cap or machine disk floor — if
any of the following holds:

1. **Prompt or background work in flight:**
   - `thread` is in `Pool::in_hand` (an inbox message is queued or running on this thread), OR
   - `Pool::slots` holds `Slot::Starting` for `thread`, OR
   - `Pool::slots` holds `Slot::Ready(live)` with a prompt running (including a final reply after `task_done`), a
     background command watch, or a background command still running.
2. **Live attempt on the thread:**
   - `TASK_QUEUE_BUCKET` has an entry for `Assignee::Ant { ant }` with `thread == Some(thread)` and
     `reason ∈ {Running, Parked, WaitFired}`, OR
   - Point lookup `stores.last(&task_id)` shows `task.live_attempt().is_some_and(|a| a.ant == ant && a.thread == thread)`.
3. **Another live wait still waits on this thread's task:**
   - From the sweep's single `TASK_QUEUE_BUCKET` scan, any entry with `reason == DueReason::Parked` and `wait` set:
     - `WaitKind::Task` with `wait.on == Some(target_id)` protects `target_id`.
     - `WaitKind::Review` on parent `parent_id` protects child review tasks (`task.kind == TaskKind::Review` and
       `task.id.parent() == Some(parent_id)`) while the parent's review wait remains armed.
4. **Lost or stalled attempt whose task stays with the ant:**
   - `task.state ∈ {Open, Stalled, Deferred}` and `task.assignee == Some(Assignee::Ant { ant })`. The worktree stays
     for the ant's next attempt until the task closes or leaves the ant.
5. **A [job](jobs.md#worktrees) of the worktree** (planned, ants-fk5): a job submitted from it is not yet cleared,
   queued time included. Read from the daemon's job directories on disk, so it holds with the hub away.
6. **NATS read uncertainty (fail-closed):**
   - On a bus that has a task board (`tasks.is_some()`), if reading `TASK_QUEUE_BUCKET` or `stores.last(&task_id)` fails
     during the sweep, the worktree is treated as protected/unsure for that sweep and is not removed.
7. **A process working in the checkout:** a process of the daemon's own user whose current directory is in the checkout or below it, even
   after the pool stops the thread's harness, keeps it for normal removal, cap and floor eviction. The process need not
   be a child of the harness or hold cargo's lock (cargo releases it while running test binaries). The idle harness
   itself, descendants in its process group and known stdio MCP helpers and their descendants do not count; a command
   in its own process group does. The idle harness is checked before release as well as after release under the locks;
   process IDs and start times are ignored only while still the same processes. An unreadable process listing keeps
   the checkout and reports why. Linux reads `/proc`; macOS reads native `libproc` process records and current
   directories. Processes of other users are not seen and do not protect a checkout (for example, a build under
   `sudo`). Linux skips a process whose own user is denied access to its working directory (for example, a
   non-dumpable `sd-pam` or `ssh-agent`); such a process does not protect a checkout. Other listing errors still keep
   it. Windows cannot inspect working directories and therefore keeps all worktrees, including for cap, floor and
   retirement; remove them by hand after checking for live and unsaved work. Other unsupported platforms also preserve
   the checkout. The check runs under both worktree and repository locks just before deletion, as well as in an earlier
   check on each removal candidate outside the locks; a process that exits no longer protects the checkout on the next
   sweep.

### Idle harness eviction on safe removal

An ended attempt's ACP harness often remains idle in `Pool::slots` for `idle_timeout` (default 10 minutes) after its
last reply. Leaving an idle harness running with its `cwd` pointing into a deleted worktree would fail its next turn.
During classification, the pool checks which recorded background commands still run. Before taking the worktree lock
for removal, the pool reads background work again with the pool lock released. The final release check uses the
recorded background work under the pool lock. The sweeper can unlink the worktree once release succeeds. The harness
pool's usual retention limits apply, and a later sweep can reclaim an eligible worktree once its background work ends
or the pool stops its harness.

### Decision table

| Thread category | Condition | Normal sweep | `target/` below floor | Cap / Floor |
| --- | --- | --- | --- | --- |
| Any | Prompt running, `in_hand`, `Slot::Starting`, or background work watched or still running | Never touched | Kept | Never touched |
| Any | A process works in the checkout, or its process listing cannot be read | Kept & reported | The target step's own guards apply | Never touched |
| Task thread | Live attempt (`Running`, `Parked`, `WaitFired`) | Never touched | Kept | Never touched |
| Task thread | Another live wait waits on `task.id` | Never touched | Kept | Never touched |
| Task thread | Attempt lost/stalled, `task.state ∈ {Open, Stalled, Deferred}` and `assignee == ant` | Kept for next attempt | Kept | Never touched |
| Task thread | Ended attempt (`task.state ∈ {Done, Failed}` or `assignee != Some(ant)`) | Remove if nothing lost; else keep & report | Deleted, idlest first, before the normal sweep | Already handled in normal sweep |
| No-task thread | Idle `< 7d`, session alive | Keep | Deleted, idlest first | Evict idlest first if nothing lost |
| No-task thread | Idle `>= 7d`, session alive | Remove if nothing lost (keep session); else keep & report | Deleted, idlest first, before the normal sweep | Already handled in normal sweep |
| Any | Session expired (`ants_sessions` missing, 30d), not protected | Remove if nothing lost (emit `ThreadExpired`); else keep & report | Deleted, idlest first, before the normal sweep | Already handled in normal sweep |
| Any | The ant's board, queue or a task could not be read this sweep | Unsure rows kept | Kept, for every worktree of the ant | Unsure rows never touched |

A `target/` marked deleted goes only while the floor is breached and when it passes
[the build-output checks](#build-outputs-before-worktrees). Those checks guard that step alone: a removal, normal or for
the cap or floor, has its own process guard and takes the worktree with whatever `target/` it still has.

---

## The "nothing would be lost" check

A candidate worktree `W` at `<home>/worktrees/<thread>` passes the check only when **all** steps below pass.

### 1. Structural and lock checks

- If `W/.git` does not exist:
  - Check `<common>/worktrees/<name*>` for a registration pointing to `W/.git` whose `locked` file equals
    `"initializing"` (a cut-short `Worktrees::register` add). Only then is `W` safe to remove as an aborted add.
  - Otherwise `W` is an unexpected non-worktree directory: **keep** and report (`"not a registered git worktree"`).
- If the worktree's registration holds a `locked` file (set by `git worktree lock`): **keep** and report
  (`"worktree is locked"`).

### 2. Uncommitted changes and in-progress git operations

- Check `<admin>` (the gitdir named by `W/.git`) for any in-progress operation marker: `MERGE_HEAD`,
  `CHERRY_PICK_HEAD`, `REVERT_HEAD`, `BISECT_LOG`, `rebase-merge/`, `rebase-apply/`. If any exists: **keep** and report
  (e.g., `"rebase in progress"`). `REBASE_HEAD` alone is not evidence: Git can leave it behind after a rebase.
- Run:
  ```sh
  git -C <W> status --porcelain=v2 -z --untracked-files=normal --ignored=no
  ```
  - `--ignored=no` ignores `.gitignore`d build outputs (`target/`, `node_modules/`, etc.), which go with the worktree.
  - `--untracked-files=normal` catches every file git neither tracks nor ignores without descending into huge
    untracked trees.
  - `-z` avoids path-quoting ambiguity on spaces, quotes, and newlines.
  - Any non-empty stdout (modified, staged, deleted, renamed, unmerged, dirty submodule, untracked `?`) or non-zero exit
    status: **keep** and report a concise count (e.g., `"3 uncommitted changes (1 untracked)"`).
- Note: git stashes live in `<common>/refs/stash`, shared by the repository, not inside `W`, so removing `W` never drops
  stashes.

### 3. Commit tips to verify

Every commit reachable from **all** of the following tips must be accounted for:

1. **Checked-out `HEAD` of `W`:**
   - Run `git -C <W> symbolic-ref --quiet --short HEAD`.
   - If on a branch `B` (either `ants/<ant>/<thread>` or any other branch checked out in `W`): resolve `HEAD^{commit}`
     and label it `branch <B>`.
   - If detached (non-zero exit): resolve `HEAD^{commit}` and label it `detached HEAD (<short-sha>)`.
2. **Thread's own branch `refs/heads/ants/<ant>/<thread>`:**
   - If `W` switched to another branch or detached `HEAD`, still resolve `refs/heads/ants/<ant>/<thread>^{commit}` if
     that ref exists and differs from `HEAD^{commit}`.

### 4. Remote reachability (one `fetch --prune` per repo per sweep)

In Phase 1, for each unique canonical `common` dir with candidate worktrees:

- List remotes with `git -C <repo> remote`.
- For each remote `r`, run `remote_git(&repo, ["fetch", "--prune", "--quiet", "--no-tags", r], FETCH_TIMEOUT)` under
  `Repository::fetching`. Add `r` to `fetched_remotes` only if the fetch succeeded.

Why track `fetched_remotes` instead of trusting stale `refs/remotes/*`? If a fetch fails, a remote branch that was
force-deleted without merging would still appear in stale `refs/remotes/<r>/*` and falsely pass. Only remotes freshly
fetched in this sweep count:

- **Repository has at least one remote:**
  - If `fetched_remotes` is empty: every tip check fails closed (**keep** and report `"could not fetch remote"`).
  - Otherwise, for each tip `tip`, run:
    ```sh
    git -C <repo> rev-list --count <tip> --not --remotes=<r1> [--remotes=<r2> ...]
    ```
  - If the count is `0`: every commit on `tip` is on a freshly fetched remote (pushed branch, fast-forward merge, or
    merge commit). **Safe** — zero forge checks needed.
- **Repository has no remotes at all:**
  - There is no remote to push to. Run `git -C <repo> rev-list --count <tip> --not HEAD`.
  - If `0`: the worktree added zero commits beyond the main repository's `HEAD`, so deleting `W` and
    `ants/<ant>/<thread>` loses no commits. **Safe.**
  - If `> 0`: the commits exist only on `tip` and on no remote -> **keep** and report
    (`"N commits on <label> (repository has no remote)"`).

### 5. Merged pull request inclusion (no forge client in ants)

Reached **only** when `W` is clean, the repo has `fetched_remotes` non-empty, a tip has commits not reachable from
`fetched_remotes` (the common case for squash-merged or rebase-merged PRs whose remote head branch was deleted), and
the thread belongs to a task whose `task.links` holds one or more `Link::PullRequest` entries.

If the thread has no task, or the task has no `Link::PullRequest`: **keep** and report unpushed commits.

#### Proof rule

A tip `tip` is included in a merged pull request `(head_sha, merge_sha)` if and only if **all** of the following hold:

1. The forge reported the pull request state as **`merged`** (never `open` or unmerged `closed`).
2. `head_sha` is known (valid hex commit SHA of the PR's head branch at merge time) and exists in the local object store.
3. `merge_sha`, when present, is reachable from `fetched_remotes`
   (`git rev-list --count <merge_sha> --not --remotes=<r1> ... == 0`). This verifies the merged commit actually landed
   on a remote of **this** repository (protecting against a task linking a PR in a different repository).
4. `git -C <repo> merge-base --is-ancestor <tip> <head_sha>` exits `0`.
   - Every commit in `tip` is at or before the exact PR head that merged — works identically for squash merges, rebase
     merges, and after the base branch advances.
   - Any commit made **after** the PR merged (or amended/rebased locally and never pushed into the merged PR) is NOT an
     ancestor of `head_sha`, fails step 4, and is **kept and reported**.

A worktree with multiple linked PRs on its task passes if each unpushed tip satisfies the proof rule against at least
one merged `Link::PullRequest` of that task.

#### Where `(head_sha, merge_sha)` comes from

1. **Recorded on `Task.links` (`Link::PullRequest.merged`):**
   Add an optional field to `Link::PullRequest` in `crates/ants-proto/src/tasks.rs` (additive; unknown fields are
   ignored by readers):
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
   pub struct MergedPull {
       /// The PR's head commit SHA at merge time, when known.
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub head: Option<String>,
       /// The resulting merge commit SHA on the target branch, when known.
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub merge: Option<String>,
   }

   // Inside Link::PullRequest:
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub merged: Option<MergedPull>,
   ```
   Two writers populate `Link::PullRequest.merged` in `TASKS_BUCKET`:
   - **Anthub (`crates/ants-daemon/src/tasks/keeper/forge.rs`):** When `ants signer`'s task keeper consumes
     `kind: "landed"` on `ANTS_FORGE` (`ants.forge.<account>.<repo>.pull.<n>`), it updates the matching
     `Link::PullRequest` on the linked task with `MergedPull { head: event.head, merge: Some(event.merge_sha) }`.
     - *Cross-team additive contract (`hub-q8w`):* Anthub's `landed` event (`anthub` PR #49 / `ants` PR #6) currently
       carries `merge_sha` and not `head`. Because Anthub deletes a PR's head branch on merge and `ants` merges with
       `--squash`, task `hub-q8w` on board `hub` asks `team anthub` to add optional `"head": "<sha>"` (the PR head
       commit SHA that landed) to `kind: "landed"` events. Because additive fields are non-breaking, `ants` parses
       `head: Option<String>` immediately (failing closed when absent), and `hub-q8w` gates `ants-vd4`'s end-to-end
       acceptance (Task 7 below).
   - **GitHub / Forgejo PR waits (`crates/ants-daemon/src/tasks/waits/checker/pull_request.rs`):** When a `pull_request`
     wait observes `State::Merged`, it passes `MergedPull { head: seen.head, merge: seen.commit }` when updating/closing
     the task, sparing the sweeper a duplicate `pr-blocked` run.
2. **On-demand `pr-blocked` trail check (GitHub and Forgejo):**
   - If `Link::PullRequest.merged` is `None` and `PullRef::parse(&url)` matches GitHub (`/pull/N`) or Forgejo
     (`/pulls/N`):
     - Check `<home>/worktrees.json`'s `merged_prs[url]` cache first (a merged PR is immutable).
     - Otherwise, if the daemon runs trails (`trails.is_some()`), invoke saved trail `pr-blocked` through the same
       `TrailChecks` path and allow-rule / `unasked` / `task.untrusted` / `FORGEJO_TOKEN` / 60s timeout rules as
       `tasks::waits::checker::pull_request`.
     - Extend `Seen` (`pull_request.rs`) to read optional `"head"` (valid hex SHA, <= 64 chars) alongside `"state"` and
       `"commit"`, and update the `pr-blocked` script in `contrib/skills/ants-pr-watch/SKILL.md` to emit `"head"`
       (`headRefOid` on GitHub, `pull["head"]["sha"]` on Forgejo).
     - If `state == Merged`: cache `MergedPull { head, merge: commit }` in `worktrees.json`'s `merged_prs[url]`.
     - If `state == Merged` but `head` is `None` (older saved `pr-blocked` without `head`), or `pr-blocked` is not
       saved, or the daemon runs no trails, or the command fails: **fail closed** (keep and report why, e.g.,
       `"PR #42 merged, but trail pr-blocked did not report its head commit"` or `"no trail pr-blocked saved"`).
   - If `Link::PullRequest.merged` is `None` and `PullRef::parse(&url)` is `None` (e.g., an Anthub PR whose `landed`
     event never arrived, or an unknown forge): **fail closed** (keep and report unpushed commits).

### 6. Branch deletion on removal

Once a worktree `W` passes all checks:

- Remove `W` and its git worktree registration (`Worktrees::unregister`, falling back to `git worktree remove --force`
  + `git worktree prune` as today).
- Delete `refs/heads/ants/<ant>/<thread>` (`Worktrees::delete_branch`), which is guaranteed safe because every commit on
  it was verified on a fetched remote or in a merged PR, only if no other checkout claims it. Check `branch_unclaimed`
  after clearing the thread's own checkout and registration, so its former registration cannot keep an unclaimed own
  branch. The orphan sweep independently checks that the daemon created that exact branch for that thread and retains
  its checkout and tip verification; a stale registration of the orphan's own missing checkout is ignored there too.
  A surviving linked checkout still claiming the branch is kept even when offline; if removal cannot check or delete
  the branch, the checkout still goes and the branch stays. The later orphan sweep can delete that branch once no
  checkout claims it, the session has expired, the daemon created it and it holds no commit outside the repository's
  `HEAD` or the default remote's default branch; otherwise it needs removal by hand.
- `branch_unclaimed` checks the HEAD of the repository and of each registration without a global `git worktree list`
  scan, and reads the `gitdir` backlink only of a registration that claims the branch. An unrelated registration with
  an unreadable backlink therefore does not block failed-add cleanup or the removal of a registered checkout. A
  checkout whose own registration is gone is stricter: `check_orphan` -> `unclaimed` reads every backlink, as any could
  claim the directory, and an unreadable one keeps the checkout. Reftable repositories use a timed Git lookup per
  worktree whose HEAD file is only a placeholder; an unreadable HEAD keeps the branch. Only Git's detached exit status
  1 proceeds to checking the commit. An orphan's branch deletion still requires the verified tip to match in the ref
  transaction. An external Git can check out the branch between the claim check and deletion; the ref transaction does
  not lock linked worktree HEADs, so this external race cannot be fully closed here.
- Do **not** delete custom local branches `B != ants/<ant>/<thread>` checked out in `W`: only `W` and its registration
  are removed, while `B` is recorded in `worktrees.json`'s `removed` map for recreation (below).
- Because worktrees holding unpushed commits are now kept rather than deleted, `tell_kept_branches` on worktree removal
  is retired; kept worktrees are reported in `ants doctor` instead.

A failed add clears its partial checkout and registration before calling `branch_unclaimed` on an owned branch it may
delete: a retry can find that another checkout has since claimed that branch. An unclaimed daemon-owned branch left by a
failed add is still deleted only at the tip observed by the add: the resolved start commit before exclusive creation,
or the retry's existence check when no creation was observed. If creation failed and the retry finds no branch, a
subsequent creation records its new start commit, so an unchanged branch left by that retry is still deleted. If creation
fails because a branch already exists, the start commit is recorded rather than that branch's tip, so cleanup errs
towards keeping it. An external commit after the observation keeps the branch and its ownership ref: Git's ref
transaction compares the expected tip. The linked-checkout claim is separate; an external Git can still claim the branch
between that check and deletion, as described above.

---

## Idle no-task threads, per-ant cap, and machine disk floor

### Idle no-task threads (7 days)

- Constant: `NO_TASK_IDLE_AFTER = Duration::from_hours(7 * 24)`.
- Track `last_active_at: DateTime<Utc>` per thread in `<home>/worktrees.json`, updated in `Pool` when a prompt starts
  and finishes (`Lease::drop`). For worktrees on disk with no recorded timestamp (pre-upgrade or recreated state), fall
  back to `SESSIONS_BUCKET` KV message timestamp (`DirectKv::lookup_stored`), then the worktree directory's mtime.
- When a no-task thread has `now - last_active_at >= 7d` and passes live guards and the "nothing would be lost" check,
  its worktree is removed and its session in `ants_sessions` is **kept**.

### Per-ant disk cap (`worktree_cap`, default 100 GB)

- **Config key:** `worktree_cap` on `[[ant]]` and as a fixed key on `[[ant_template]]`.
  - Parsed with `crate::monitoring::storage::parse_size` (raw bytes or string with `B`/`K`/`KB`/`M`/`MB`/`G`/`GB`/`T`/`TB`,
    1024-based, consistent with `[storage] max_file_store`).
  - Default: `DEFAULT_WORKTREE_CAP = 100 << 30` (`100GB`).
  - Validation: must be `> 0` (rejects `0` to avoid ambiguity between "unlimited" and "evict everything").
  - Local machine setting only (not in `SHARED_FIELDS`, because disk capacity is per machine). Editable via
    `config/edit.rs` (`ants ant set` on local config) and emitted by `config/entry.rs` when non-default.
- **Sizing:** Recursive **iterative** walk (bounded open FDs, no symlink traversal, ignores `ErrorKind::NotFound`
  disappearing build temp files) in `spawn_blocking`. On Unix, sum `MetadataExt::blocks() * 512` (allocated disk bytes,
  matching `du -sk` and avoiding sparse-file overcount); on Windows, sum `metadata.len()`.
- **Eviction:** After Phase 3's ended-attempt and 7-day idle removals, if the ant's remaining worktree bytes exceed
  `worktree_cap`:
  - Gather remaining non-protected worktrees of that ant that pass the "nothing would be lost" check.
  - Sort by `(last_active_at, thread_id)` ascending (idle longest first).
  - Evict one by one (re-verifying under `Worktrees::changing`) until `total_bytes <= cap_bytes` or no clean evictable
    worktree remains.
  - If `total_bytes > cap_bytes` still holds (only live or unsaved worktrees remain), stop and record `over_cap = true`
    in `<home>/worktrees.json` so `ants doctor` warns.

### Machine disk floor (`[worktree_sweep]`)

- **Config:** a top-level `[worktree_sweep]` table of the config file, a machine's own setting like `[storage]` and
  `[memory_pressure]` (not on `[[ant]]`, not shared, no `ants ant set` key, no admin order: the machine's file sets it):

  ```toml
  [worktree_sweep]
  disk_floor_percent = 15   # share of the filesystem kept free, whole percent (the default)
  disk_floor = "50GB"       # bytes kept free besides, `storage::parse_size` (default: unset)
  target_idle = "1h"        # no write in a target/ for this long before it may go (the default)
  copilot_sessions = false  # opt in to reclaiming Cargo outputs in this user's Copilot session checkouts
  ```

  - `worktrees::sweep::Settings`, `#[serde(default, deny_unknown_fields)]`, settled onto each `Ant` like `[clocks]`
    and handed to the sweeper in `sweep::Ant`. Defaults: `DEFAULT_DISK_FLOOR_PERCENT = 15`, `disk_floor = None`,
    `DEFAULT_TARGET_IDLE = 1h`, `copilot_sessions = false`. Read on start and on reload, as the ant registers again.
  - **Validation** (`Settings::validate` in `config/settle.rs::check_top_level`, refusing the file):
    `disk_floor_percent` is `0..=99` (`0` leaves only `disk_floor`; with neither there is no floor; `100` would hold
    every disk below it); `disk_floor`, when set, is a size above `0`; `target_idle` is a duration above `0`. Whether
    `disk_floor` fits the disk cannot be known when the file loads: `ants doctor` warns
    ([below](#ants-doctor-checks-cratesants-operatorsrcdoctorworktreesrs)).
- **The floor:** `disk::Floor { percent, bytes }`. A filesystem is **below** it when
  `free * 100 < total * percent` (exact `u128`) **or** `free < bytes`: with both set, the stricter holds. A filesystem
  reporting no size has no floor. Ants of one daemon on one filesystem hold the strictest of their settings
  (`Settings::strictest`: the higher percent, the higher size, the longer `target_idle`, and `copilot_sessions` only
  when every registration enables it). One file's ants differ only
  during a reload: a changed `[worktree_sweep]` changes every ant's entry, so `serve::running::reconcile` restarts
  each, and each registers again with the new settings once its prompts finish (up to 5 minutes). Until then, the
  stricter of the old and new settings holds; turning Copilot sessions off stops at the first updated registration, and
  turning them on waits for every registration. Each daemon process sweeps only its own ants.
- **Measurement:** Cross-platform helper in `crates/ants-daemon/src/worktrees/disk.rs`:
  - Unix: `libc::statvfs` on `<home>/worktrees` (or `<home>` if missing), using `f_bavail * f_frsize` (available to
    unprivileged users) and `f_blocks * f_frsize`, grouped by filesystem device id (`MetadataExt::dev()`).
  - Windows: `windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW`, grouped by volume root.
- **Eviction:** Runs after all per-ant caps in Phase 3, once per unique filesystem/mount hosting registered ants. The
  [build-output step](#build-outputs-before-worktrees) runs again just before it, as the disk may have fallen below its
  floor since Phase 3 began; with the floor holding, that costs one reading of the free space:
  - While the filesystem is below its floor:
    - Pool remaining non-protected, clean worktrees across **all** registered ants on that mount.
    - Sort globally by `(last_active_at, ant, thread_id)` ascending (idlest thread across ants first).
    - Evict the idlest worktree (under its ant's `Worktrees::changing`), then re-query `statvfs` / `GetDiskFreeSpaceExW`
      so copy-on-write / shared blocks and concurrent disk changes are reflected accurately.
    - Stop as soon as the floor holds or no clean evictable worktree remains (bounded by candidate count, avoiding any
      loop if APFS snapshots or external files hold disk space).
  - If still below with no clean evictable worktrees left, stop and record the snapshot, with the floor in effect, in
    `worktrees.json` so `ants doctor` warns.

### Build outputs before worktrees

Below the floor, the sweep first deletes cargo build outputs, which hold most of a worktree's bytes (5–41 GiB each on
macmini64, 2026-12-15) and lose nothing, before it removes any worktree, one a normal removal would take included.
Source, commits, branches, the `.git` file and every other ignored file stay; only `<worktree>/target` goes.

**Which worktrees.** On a filesystem below its floor, the rows of its ants that nothing in flight keeps, by the same
classification as removal: `Young`, `Idle(_)` (what the normal removals take next, or find unsaved work in and keep) and
`Kept(_)` (kept for unsaved work, which an ignored `target/` is not part of). Never `Live`, `Owned` (a lost or stalled
task still the ant's) or `Unsure`. **Nothing of an ant whose board could not be read**: any failed read of its queue, of
a task or of the backfill this sweep (the sweep's `note_unread`) excludes every worktree of that ant, as the board is
what tells a live attempt from an ended one. Sorted `(last_active_at, ant, thread_id)` ascending across the ants on the
filesystem.

**Which directory.** Checked without any lock, then again under it; a `target/` failing any check is left alone, and an
error of any check keeps it:

1. `<worktree>/target` is a real directory: `symlink_metadata` says directory (a link is never followed), and its
   canonical parent is the worktree's canonical root. Only the root `target/` is considered, not nested workspaces'.
2. It holds cargo's `CACHEDIR.TAG`, whose first line is `Signature: 8a477f597d28d172789f06886806bc55`, so a `target/`
   some other tool made is never cargo's to delete.
3. Git ignores it and tracks nothing in it: `git check-ignore --quiet --no-index target/` succeeds and
   `git ls-files -- target` is empty.

**Not in use.** Two signals, either keeping it, both read under the worktree lock just before deleting:

- **A write within `target_idle`.** One iterative walk of `target/` in `spawn_blocking` (no symlinks followed,
  vanishing entries skipped, as the size walk), comparing each entry's mtime, directories included, with
  `now - target_idle`, and **stopping at the first newer one**. The walk runs only for a filesystem below its floor and
  only for candidates the loop reaches, so a sweep above the floor walks nothing. It also notes each `.cargo-lock` it
  passes (`target/<profile>/.cargo-lock`, `target/<triple>/<profile>/.cargo-lock`). It is made twice: without the lock,
  so a `target/` in use costs no lock at all, and again under it, as a write may land while the sweep waits for
  `changing` and a build may have come and gone in that time, leaving no lock held.
- **A build holding cargo's lock.** Cargo holds an exclusive file lock on `.cargo-lock` of the build directory for the
  whole build, whoever started it: an ant's prompt, a detached `ants-build` check, or a person's shell, none of which
  the harness pool sees. Under the worktree lock, the sweep takes `File::try_lock` (std; `flock` on Unix,
  `LockFileEx` on Windows) on every `.cargo-lock` noted, and keeps the `target/` if any is held. Each lock is released
  before deleting (Windows cannot delete a file held open).

**Deleting** (`Worktrees::delete_build_output`), mirroring `remove_verified`:

1. Outside the lock: the three directory checks and the walk; `Threads::refresh_background`.
2. Take `Worktrees::changing`. **Release the thread's idle harness** (`Threads::release`, as removal does); false,
   work having started, keeps the `target/`. Releasing matters: a `Slot::Ready` harness takes a prompt without
   `checkout_for_prompt`, so only with no harness does every new prompt wait on `changing` until the deletion ends.
   The released session resumes on the thread's next message, its worktree and `cwd` unchanged.
3. Under `changing`, re-check in this order, any failure keeping the `target/`: the three directory checks; **the walk
   for a write within `target_idle`**, whole, its list of `.cargo-lock` files replacing the first's; the try-locks on
   that list, last, so a build that started during the walk is still seen.
4. Delete in `spawn_blocking`: everything under `target/` except `CACHEDIR.TAG`, then `CACHEDIR.TAG`, then the
   directory. Cut short (a crash, an error), what is left still carries the tag, so a later sweep finishes it; cargo
   rebuilds whatever is missing. An error is logged, keeps the rest, and the loop goes on to the next candidate.
5. Release `changing`. Measure the worktree again for its row (`size_bytes`, `size_at`), note `target_reclaimed_at`
   in `worktrees.json`, log `ant`, `thread`, bytes freed, and re-read the filesystem's space; stop once the floor
   holds.

**Cost and bounds.** No new crates, NATS reads or permissions; one walk per candidate tried and a second per candidate
deleted, only below the floor; the ant's worktree lock is held for one `target/`'s walk and deletion at a time, so a
prompt of that ant needing a checkout waits that long, as for a removal. What is left is a write by something that is
neither a prompt nor cargo in the moment between the last check and the deletion: it costs a rebuild, no work. The cap
(`worktree_cap`) does not delete build outputs, as the spec gives them to the floor alone; but they go before the cap
step, so its totals count what they freed in the same sweep. Other build outputs (`node_modules/`, other languages'
caches) are out of scope.

**External Copilot sessions.** When `[worktree_sweep] copilot_sessions = true` (off by default), on a filesystem below
its floor, after eligible ants' targets and before removing any worktree, also consider
`~/.copilot/session-state/<session>/files/<checkout>/target`. Discover one checkout level only;
each directory in that path, including `session-state` and the target, must be real and not a symlink. The checkout must
be a Git root (its `.git` is not a symlink and `git rev-parse --show-toplevel` names the checkout itself); Git must
ignore `target/` and track nothing in it. The real target must carry a real, valid Cargo tag. Do not follow links in the
checkout or tag, and never delete a session root, history, any other session file, checkout or source.

Process inspection is separate from the harness pool: list the process table and working directories, failing closed
when it cannot be read. A session is in use, and every checkout in it protected, when a process of the daemon's user
works anywhere inside it or when it has an `inuse.<pid>.*` entry whose pid is alive: an open `copilot` keeps its
working directory elsewhere. Copilot leaves these entries behind when killed, so an entry whose pid is dead counts
for nothing; one that cannot be judged keeps the session's targets. The names are Copilot's own and undocumented
(seen on macmini64, 2026-12-22). Take the PID from the name of `.lock` or `.hold` without opening either file or
trying its lock. PID existence includes permission errors; only `ESRCH` is dead, so a reused PID keeps targets until it
exits. An unparsable `inuse.*` name or a session directory that cannot be listed keeps just that session's targets.
Linux skips a process whose working directory it cannot read once procfs has identified it as owned by the daemon's
user (for example, non-dumpable `ssh-agent`); an unreadable process ownership or another process-table error still keeps
all external targets.
Read the process table before candidates and again immediately before a deletion; a failed reread stops external
reclamation. The existing target walk, held Cargo lock check and tag-last deletion apply, rechecking the target and its
tag immediately before deletion. The sweep's single-flight lock serializes its own external deletions; no ant worktree
lock or harness release is involved. Re-read the filesystem after each deletion and stop at the floor. On a volume
without registered ants use no external targets: the registered ants provide the floor and its settings. When a volume
is shared by ants, use their strictest settings. No external session is walked above the floor.
The fixed path covers only `~/.copilot/session-state`, not sessions under another `COPILOT_HOME`. Enable the key only
after installing a daemon that knows it; remove it before rollback to an older daemon that refuses unknown fields.

---

## Local state cache and `ants doctor`

### `<home>/worktrees.json`

One small atomic JSON file per ant, written by the sweeper (and by retirement cleanup), read read-only by `ants doctor`
and `Worktrees::checkout`:

```json
{
  "version": 1,
  "swept_at": "2026-12-10T04:45:00Z",
  "cap_bytes": 107374182400,
  "total_bytes": 14200000000,
  "over_cap": false,
  "disk_floor": {
    "free_bytes": 62000000000,
    "total_bytes": 500000000000,
    "free_percent": 12,
    "below_floor": true,
    "floor_percent": 15,
    "floor_bytes": 53687091200
  },
  "worktrees": {
    "01a25e3c-1c42-77dc-abdb-a3255a0891ce": {
      "task": "ants-vd4.1",
      "task_checked": true,
      "branch": "ants/rauru/01a25e3c-1c42-77dc-abdb-a3255a0891ce",
      "size_bytes": 3200000000,
      "size_at": "2026-12-10T04:45:00Z",
      "last_active_at": "2026-12-09T18:00:00Z",
      "state": "kept_unsaved",
      "why": "2 modified files, 1 untracked file; 1 commit on ants/rauru/... not on a remote",
      "target_reclaimed_at": "2026-12-10T04:46:00Z"
    }
  },
  "removed": {
    "01a25d00-0000-7000-8000-000000000001": {
      "branch": "fix/custom-name",
      "detached": false,
      "removed_at": "2026-12-10T04:45:00Z"
    }
  },
  "merged_prs": {
    "https://github.com/org/repo/pull/42": {
      "head": "abc123...",
      "merge": "def456..."
    }
  }
}
```

- `worktrees[thread].state` is one of `live`, `active_task` (lost/stalled owned), `idle`, or `kept_unsaved`.
- `disk_floor.floor_percent` and `floor_bytes` are the floor the sweep held (absent from a sweep before ants-28a);
  `target_reclaimed_at` is when the sweep last deleted the worktree's `target/` for room.
- `removed` entries older than 90 days (3x `ants_sessions` TTL) are pruned each sweep; `merged_prs` entries no longer
  referenced by any task worktree on disk are pruned each sweep.
- `task` is recorded immediately when a task attempt starts (`dispatch::follow::start`) or is seen on a thread
  (`daemon/handling.rs`), setting `task_checked = true`. If any worktree on disk has `task_checked == false` (upgrade
  from an older daemon or missing state file), Phase 2 performs a single `TASKS_BUCKET` `lasts(">")` backfill to
  populate `task` and `task_checked = true` for all unindexed worktrees of that ant; subsequent sweeps never scan
  `TASKS_BUCKET`.
- Corrupt or missing `worktrees.json` logs a warning and rebuilds cleanly on the next sweep (never blocking daemon
  startup).

### `ants doctor` checks (`crates/ants-operator/src/doctor/worktrees.rs`)

Fast, read-only, zero recursive disk walks, zero git/network calls:

1. **`ant <name> worktrees`** (for every configured ant with worktrees enabled or existing `<home>/worktrees/` entries):
   - Reads `<home>/worktrees.json` and checks `std::fs::read_dir(<home>/worktrees)` (one directory listing, no
     recursion) to notice unswept directories and filter out any kept entry the user already deleted by hand.
   - Reports disk use against `worktree_cap` using `storage::show_size` (e.g., `14.2 GB of 100.0 GB cap`).
   - Status is **`Warn`** if:
     - Any `kept_unsaved` worktree remains on disk: lists each with **ant** (check name), **thread**, **task** (or
       `no task`), **what would be lost** (`why`), and **disk taken** (`show_size(size_bytes)`), with fix pointing to
       the worktree path (`inspect <path>, commit and push or discard changes; the next sweep removes it once clean`).
     - `total_bytes > cap_bytes`: notes that live or unsaved worktrees alone exceed `worktree_cap`, with fix suggesting
       freeing unsaved worktrees or raising `worktree_cap`.
   - Status is **`Ok`** when under cap and no kept unsaved worktrees remain.
2. **Retired ant homes with kept worktrees:**
   - Scans `<home>/.ants/agents/*` (as `doctor/moves.rs` already does for left-behind homes) for unlisted homes whose
     `worktrees.json` still lists existing `kept_unsaved` worktrees, emitting a `Warn` check `retired ant <name> worktrees`
     with the same fields so kept worktrees from retired ants remain visible until resolved. It separates live process
     work and unavailable process listing from unsaved Git work, as for live ants. No sweep runs in a retired home: wait
     for work to end or check the checkout by hand when the listing is unavailable, then remove manually.
3. **`worktree disk floor`** (once per unique filesystem hosting configured ants' worktrees):
   - Calls `statvfs` / `GetDiskFreeSpaceExW` live (one syscall).
   - The floor in effect is the strictest `[worktree_sweep]` of the configured ants on that filesystem, as the daemon
     holds it, read from the config file (not from `worktrees.json`, so a changed setting shows before the next sweep).
   - **`Warn`** when below the floor, showing free/total bytes, percent free, **the floor in effect** (`15%`, or `15%
     or 50.0 GB, whichever is more`), and aggregate cached worktree bytes across ants on that mount; the fix names
     the idle `target/` deletion, the worktrees kept live or unsaved, and the `[worktree_sweep]` keys.
   - **`Warn`** when `disk_floor` is at least the filesystem's total size: the floor can never hold, so every sweep
     deletes every idle `target/` and evicts every worktree with nothing to lose; the fix is to lower `disk_floor`.
   - **`Ok`** otherwise, naming the floor in effect.

---

## Recreating a removed worktree on a later message

When a message arrives for `thread` whose worktree was removed (indicated by either a `removed[thread]` record in
`<home>/worktrees.json`, or `stored.cwd` in `ants_sessions` matching `<home>/worktrees/<thread>` while
`<home>/worktrees/<thread>/.git` is missing):

1. **Determine target branch `B`:**
   - From `removed[thread]`: if `detached == false`, use `removed[thread].branch`; if `detached == true`, fall back to
     `ants/<ant>/<thread>`.
   - If `removed[thread]` is absent (e.g., manual deletion or > 90 days old): use `ants/<ant>/<thread>`.
2. **Check the remote first (when the repo has a default remote `R`):**
   - Under `Repository::fetching`, run a targeted fetch of `B`:
     ```sh
     git -C <repo> fetch --quiet --no-tags <R> refs/heads/<B>:refs/remotes/<R>/<B>
     ```
   - **If the fetch succeeds** (remote `R` still has `B`):
     - Under `Repository::changes`, create `<home>/worktrees/<thread>` on branch `B` at `refs/remotes/<R>/<B>`:
       - If local `refs/heads/<B>` does not exist: create `B` at `refs/remotes/<R>/<B>` (`--no-track`, matching
         existing `Worktrees::add`).
       - If local `refs/heads/<B>` exists (e.g., a custom branch left intact at removal) and is not checked out
         elsewhere: if `B` is an ancestor of `refs/remotes/<R>/<B>` (no local unpushed commits), reset `B` to
         `refs/remotes/<R>/<B>` and check it out; otherwise check out local `B` as-is so no local commits are lost.
       - If local `refs/heads/<B>` is checked out in another worktree: fall back to creating `ants/<ant>/<thread>` at
         `refs/remotes/<R>/<B>` and note the branch name in the `[ants]` line.
     - Record `Recreated::FromRemote { branch, remote_ref: format!("{R}/{B}") }`.
   - **If the remote does not have `B` (or there is no remote):**
     - Resolve `start` from the ant's `worktree_base` (`Worktrees::start`: `HEAD` for `Base::Head`, fetched default
       branch of the default remote for `Base::Upstream`, the default). The default remote is the current branch's
       upstream remote, else `origin`. Only `refs/remotes/<remote>/HEAD` selects the upstream start: when it is
       unknown, the fetch fails, or there is no remote, use `HEAD`, never the current branch's feature upstream.
       Concurrent requests for the same remote and Git environment reuse a fetch that finishes after their request.
     - Create `<home>/worktrees/<thread>` on branch `B` starting at `start` (if custom local `refs/heads/<B>` still
       exists with 0 commits outside `fetched_remotes` / merged, reset `B` to `start`; if it holds local unpushed
       commits, do not overwrite — check it out as-is or fall back to `ants/<ant>/<thread>` from `start`).
     - Record `Recreated::FromBase { branch, wanted, base: self.base, start_ref, commit, remote_missing: Option<String>, was_detached: bool }`, `commit` the abbreviated commit `start` was at, `wanted` the branch the remote lacked (not `branch` when `B` was checked out elsewhere).
3. **Session resumption and `[ants]` line:**
   - `Worktrees::checkout` returns `Checkout { cwd: PathBuf, recreated: Option<Recreated> }`.
   - Because `cwd` is the exact same path `<home>/worktrees/<thread>`, `Pool::directory` sees `same_dir(&stored.cwd, &cwd)`
     and `Pool::start` **resumes** the kept session in `ants_sessions` (or starts fresh if the session expired).
   - Clear `removed[thread]` in `<home>/worktrees.json` once the worktree is created, and hold `pending_notice` on the
     thread until the first prompt is actually handed to the harness (so a harness-start failure/retry never drops the
     notice).
   - Prepend one `[ants]` line to that prompt:
     - From remote:
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch> from <remote>/<branch>.
       ```
     - From `worktree_base` (when `<remote>` no longer had `<wanted>`):
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch> from worktree_base: <start_ref> at <commit> (<remote> no longer had <wanted>).
       ```
     - From `worktree_base` (when no remote exists):
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch> from worktree_base: <start_ref> at <commit>.
       ```
     - With `Base::Upstream` (the default since ants-vlr) and `start_ref` `HEAD` because the fetch failed or no remote
       default branch is known, `<start_ref> at <commit>` reads `HEAD at <commit>, the remote's default branch
       unavailable`.
     - Detached-HEAD fallback:
       ```text
       [ants] This thread's earlier worktree (detached HEAD) was removed and recreated on branch <branch> from worktree_base: <start_ref> at <commit>.
       ```
     - From local branch after a successful fetch (`Recreated::FromLocal { branch, remote: Some(remote_ref) }`,
       keeping commits the compared `<remote>/<wanted>` lacks):
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch>, which holds commits <remote>/<wanted> lacks, as it was.
       ```
     - From local branch after a failed fetch (`Recreated::FromLocal { branch, remote: Some(remote) }`, keeping
       commits every remote-tracking branch of `<remote>` lacks):
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch>, which holds commits <remote> lacks, as it was.
       ```
     - From local branch (`Recreated::FromLocal { branch, remote: None }`, when no remote exists):
       ```text
       [ants] This thread's earlier worktree was removed and recreated on branch <branch>, which holds commits worktree_base lacks, as it was.
       ```
   - If `worktrees = false` was turned off before the later message arrives, `Pool::worktrees()` is `None` and the
     existing `Rebuild::Relocated` path runs unchanged.

---

## Retirement and admin orders

All three retirement paths share one helper, `worktrees::retire::clean_home(ant, home, stores, trails)` (using the same
"nothing would be lost" verifier and `Worktrees::left_behind` repo discovery, so it works even after the ant's `[[ant]]`
table has been removed from `config.toml`). The process guard runs before removal outside the locks and again under
both locks just before deletion, with no harness excluded; an unreadable listing or a process working in the checkout
keeps it and reports why:

1. **`ants ant retire ANT` (`AdminOp::Retire`):**
   - `crates/ants-daemon/src/admin/retire.rs::apply`:
     - After `stopped` completes (line 53):
       - If `!stopped`: do **not** delete worktrees while the ant may still have local prompts winding down; report every
         existing worktree in `worktrees_kept` with reason `"ant had not finished stopping"`.
       - If `stopped`: if `<home>/worktrees/` has directories and `unlisted.creds` is present, optionally perform quick
         point lookups of `TASKS_BUCKET` (before revoking `unlisted.creds`) to refresh any newly merged
         `Link::PullRequest.merged` into `<home>/worktrees.json`, since `Permissions::for_host()` does not read
         `TASKS_BUCKET`.
     - After key revocation and credential deletion (and also on the `unlisted.key.is_none()` branch), run
       `clean_home(...)` inside `turn.aside(...)` so JetStream progress acks continue during `git fetch --prune` and
       directory deletion.
     - Add two additive fields to `AdminOutcome.result` JSON:
       ```json
       "worktrees_removed": 12,
       "worktrees_kept": [
         {
           "thread": "01a25e3c-1c42-77dc-abdb-a3255a0891ce",
           "path": "/Users/quang/.ants/agents/foo/worktrees/01a25e3c-1c42-77dc-abdb-a3255a0891ce",
           "task": "ants-vd4.1",
           "why": "2 modified files; 1 commit on ants/foo/... not on a remote",
           "size_bytes": 1420000000
         }
       ]
       ```
     - Update `<home>/worktrees.json` with the remaining kept worktrees so `ants doctor` reports them accurately.
   - `crates/ants-operator/src/admin/orders/retire.rs::retire`: format `worktrees_removed` and `worktrees_kept` via the shared
     formatter below.
2. **`ants retire ANT` (`crates/ants-operator/src/signing/retire.rs`):**
   - Runs `clean_home(...)` after the ant stops and its credentials are revoked (passing `colony` for optional
     `TASKS_BUCKET` point lookups), prints the formatted summary, and updates `home_note()` to note that clean worktrees
     were removed while memory, task database, and any kept worktrees stay.
3. **`retire_ant` MCP tool (`crates/ants-operator/src/signing/manager.rs`):**
   - Runs `clean_home(...)` after stopping and revoking (passing the manager's `js` for optional `TASKS_BUCKET` point
     lookups) and appends the formatted summary lines to the tool's response text.

Shared retirement outcome format:

```text
Removed 12 worktrees with nothing to lose.
Kept 1 worktree:
  01a25e3c-1c42-77dc-abdb-a3255a0891ce (ants-vd4.1, 1.3 GB): 2 modified files — /Users/quang/.ants/agents/foo/worktrees/01a25e3c-...
```

---

## Surfaces

| Surface | What this feature offers |
| --- | --- |
| **CLI (`ants retire`, `ants ant retire`)** | Removes clean worktrees on retirement and prints removed count plus every kept worktree (thread, task, size, reason, path). No new subcommand or flag; routine removal is automatic. |
| **`ants doctor`** | `ant <name> worktrees` (disk use vs `worktree_cap`; warns with ant, thread, task, what would be lost, and disk taken for kept unsaved/unsure worktrees, and warns when live/unsaved work alone passes the cap), `retired ant <name> worktrees` (kept worktrees in retired homes), and `worktree disk floor` (live free space vs the floor in effect, named; warns below it and when `disk_floor` is at least the disk's size). Uses cached sweep sizes; no recursive disk walk. |
| **Admin orders** | `AdminOp::Retire` removes clean worktrees and reports `worktrees_removed` and `worktrees_kept` in `AdminOutcome.result`. `worktree_cap` is a local machine key in `config/edit.rs` (not a shared setting). No order for `[worktree_sweep]`: the machine's config file sets it. |
| **Docs (`docs/config/worktrees.md`, `docs/architecture.md`, `docs/operations.md`)** | Documents `worktree_cap` (default `100GB`), when a worktree goes and when it is kept, live and lost/stalled guards, 7-day idle no-task rule, the machine floor and its `[worktree_sweep]` settings (`disk_floor_percent`, `disk_floor`, `target_idle`, validation), build outputs going before worktrees and what keeps a `target/`, recreation on the earlier branch with its `[ants]` line, retirement cleanup, and `ants doctor` reporting. |
| **`ants chat`** | Nothing: removal requires no user action; `ants doctor` and retirement outcomes surface kept worktrees. |
| **Web client (`ants-web`)** | Nothing: same reason as `ants chat`. |
| **MCP tools** | No new tool; existing `retire_ant` includes the shared retirement worktree outcome lines. |
| **`contrib/skills/`** | No new skill or user workflow for worktree cleanup. Existing `pr-blocked` script in `contrib/skills/ants-pr-watch/SKILL.md` gains additive `"head"` (`headRefOid` / `pull["head"]["sha"]`) so squash/rebase-merged GitHub and Forgejo PRs verify commit inclusion. |

---

## Proposed build task split (under `ants-vd4`)

One task per seam, sized for independent PRs with unit/integration tests:

1. **Config, disk measurement, and `<home>/worktrees.json` state store**
   - *Scope:* `worktree_cap` on `[[ant]]` and `[[ant_template]]` (default `100GB`, `> 0`, `storage::parse_size`,
     `config/entry.rs`, `config/edit.rs`); `worktrees/disk.rs` (`statvfs` via `libc`, `GetDiskFreeSpaceExW` via
     `windows-sys`, iterative no-symlink `spawn_blocking` size walker); atomic `<home>/worktrees.json` persistence
     (task index, `last_active_at`, cached sizes, kept reasons, 90d `removed` map, `merged_prs` cache, `disk_floor`);
     `Pool` `last_active_at` updates and `thread -> task_id` recording on attempt start/handling.
   - *Depends on:* none.
   - *Acceptance:* `worktree_cap` parses/validates on `[[ant]]` and `[[ant_template]]`; disk free/size helpers pass
     unit tests (including symlinks and sparse/ignored files); `worktrees.json` round-trips atomically and tracks
     `last_active_at` and `task_id`.

2. **Merged-PR metadata on `Link::PullRequest`, forge keeper, and `pr-blocked`**
   - *Scope:* Additive `MergedPull { head, merge }` on `Link::PullRequest` in `ants-proto`; populate on
     `Change::Landed` in `tasks/keeper/forge.rs` (accepting additive `head: Option<String>` + `merge_sha`) and on
     `State::Merged` in `tasks/waits/checker/pull_request.rs`; parse optional `"head"` in `pull_request::Seen`; update
     `pr-blocked` snippet in `contrib/skills/ants-pr-watch/SKILL.md`.
   - *Cross-team companion (`hub-q8w`, filed on board `hub`):* Asks `team anthub` to emit additive `"head": "<sha>"` on
     `kind: "landed"` events in `ants.forge.<account>.<repo>.pull.<n>`. Does not block building Tasks 1–6 (which parse
     `head: Option<String>` and fail closed when absent), and gates Task 7's end-to-end acceptance because Anthub
     deletes merged branches and `ants` squash-merges.
   - *Depends on:* none (parallel with Task 1; `forge.rs` wiring builds on anthub PR #6 once merged).
   - *Acceptance:* `Link::PullRequest` round-trips with and without `merged`; `Landed` and `pr-blocked` merge paths
     record `MergedPull` on the task; `Seen::read` accepts `head` and degrades cleanly when omitted.

3. **"Nothing would be lost" verifier and safe worktree removal**
   - *Scope:* `worktrees/verify.rs`: per-repo `git fetch --prune --quiet --no-tags` tracking `fetched_remotes`,
     `git status --porcelain=v2 -z --untracked-files=normal --ignored=no`, in-progress op markers, lock & cut-short-add
     checks, multi-tip check (checked-out branch, `ants/<ant>/<thread>`, detached `HEAD`, no-remote repo case),
     merged-PR proof (`merge` on `fetched_remotes` + `merge-base --is-ancestor`), on-demand `pr-blocked` trail check
     with `merged_prs` caching; safe removal recording `removed[thread]` and deleting only `ants/<ant>/<thread>`.
   - *Depends on:* Tasks 1 and 2.
   - *Acceptance:* Unit tests cover clean pushed, ignored build outputs (`target/`), dirty tracked, untracked
     non-ignored, in-progress rebase/merge, locked worktree, custom branch unpushed, detached `HEAD` unpushed,
     squash-merged PR included, commit after merge rejected, fetch failure fail-closed, and missing/outdated
     `pr-blocked` fail-closed.

4. **Daemon-wide `Sweeper` (cadence, live guards, 7d idle, cap, 15% machine floor)**
   - *Scope:* `worktrees/sweep.rs` wired into `crates/ants-operator/src/serve.rs` and `daemon::run_until` (replacing
     `Pool::prune_worktrees_every` and `tell_kept_branches`); 30s initial delay / 15m cadence; single
     `TASK_QUEUE_BUCKET` scan per sweep (live attempts + `WaitKind::Task` / `WaitKind::Review` waits); O(1)
     `TASKS_BUCKET` point lookups with one-time backfill for pre-upgrade worktrees; idle harness eviction and TOCTOU
     re-verification under `Worktrees::changing`; ended-attempt, lost/stalled-owned, 7d idle (keeping session),
     session-expiry, per-ant cap, and 15% per-mount machine floor rules; orphaned branch cleanup.
   - *Depends on:* Task 3.
   - *Acceptance:* Integration tests cover every row of the eligibility table, idle harness eviction vs busy/in-hand
     protection, cap eviction idlest-first stopping at unsaved/live, cross-ant floor eviction idlest-first stopping at
     unsaved/live, and NATS-error fail-closed behavior.

5. **Worktree recreation on earlier branch and `[ants]` prompt line**
   - *Scope:* `Worktrees::checkout` recreation flow (targeted remote branch fetch -> from remote while present else
     `worktree_base`, safe custom-branch handling, detached-HEAD fallback to `ants/<ant>/<thread>`); `Pool::directory`
     / `Pool::start` / `Pool::run_for` carrying `Recreated` and prepending the `[ants]` line on the first prompt while
     resuming the kept session (preserving pending notice across harness-start retries).
   - *Depends on:* Tasks 1 and 3.
   - *Acceptance:* Tests verify recreation from remote when branch exists, recreation from `worktree_base` (`head` and
     `upstream`) when remote deleted the branch, custom branch recreation, detached-HEAD fallback, session resumption
     in place, and exact `[ants]` line delivery (including after a simulated start retry).

6. **Retirement worktree cleanup and admin order outcome**
   - *Scope:* Shared `worktrees/retire.rs` (`clean_home` + outcome formatter) wired into `admin/retire.rs` (under
     `turn.aside`, additive `worktrees_removed` and `worktrees_kept` in `AdminOutcome.result`, optional pre-revoke
     task refresh), `crates/ants-operator/src/admin/orders/retire.rs`, `crates/ants-operator/src/signing/retire.rs` (including
     `home_note`), and `crates/ants-operator/src/signing/manager.rs`.
   - *Depends on:* Task 3.
   - *Acceptance:* Tests for `AdminOp::Retire`, `ants retire`, and `retire_ant` verify clean worktrees are removed,
     dirty/unpushed worktrees are kept and named in the outcome (and in `worktrees.json`), `!stopped` keeps worktrees
     safely, and the rest of the home stays intact.

7. **`ants doctor` checks, docs, and end-to-end acceptance**
   - *Scope:* `crates/ants-operator/src/doctor/worktrees.rs` (`ant <name> worktrees`, `retired ant <name> worktrees`,
     `worktree disk floor` using cached sizes and live `statvfs`); update `docs/config/worktrees.md`,
     `docs/architecture.md`, and `docs/operations.md`; end-to-end test covering the full `ants-vd4` acceptance criteria.
   - *Depends on:* Tasks 4, 5, 6, and `hub-q8w` (so end-to-end acceptance covers squash-merged Anthub PRs whose remote
     branches are deleted on merge).
   - *Acceptance:* `ants doctor` reports disk use vs cap, kept unsaved worktrees with all five required fields,
     over-cap and under-floor warnings without walking worktrees; docs match config and behavior; `scripts/check.sh`
     passes.

8. **Configurable floor and build outputs before worktrees (`ants-28a`, spec PR #297)**
   - *Scope:* `[worktree_sweep]` (`sweep::Settings`, validation, settling onto `Ant`, `Settings::strictest`);
     `disk::Floor`; the build-output step first in Phase 3 and again before floor eviction (`build_output` checks with
     `CACHEDIR.TAG`, an early-stopping newest-write walk noting `.cargo-lock` files, `Worktrees::delete_build_output`
     releasing the idle harness under `changing`, walking again there, try-locking `.cargo-lock`, deleting
     `CACHEDIR.TAG` last); `worktrees.json` `floor_percent`, `floor_bytes`, `target_reclaimed_at`; the
     `worktree disk floor` check naming the floor and warning on a `disk_floor` at least the disk's size; `docs/config.md`,
     `docs/config/worktrees.md`, `docs/operations.md`.
   - *Depends on:* Task 4 and spec PR #297. The implementation's branch carries no `docs/design` change: this
     document is the design.
   - *Acceptance:* Tests cover each validation bound; the floor by share, by size and by both; a `target/` deleted for
     each eligible class and kept for `Live`, `Owned`, `Unsure` and for every worktree of an ant with an unread board;
     kept when a link, nested, untagged, tracked or not ignored; kept on a write within `target_idle`; kept on a write
     landing while the deletion waits for `changing`, after the first walk passed; kept while another process holds
     `.cargo-lock`; kept when a prompt starts on a ready harness during the sweep (release refused); a deletion cut
     short finished by the next sweep; deletion stopping once the floor holds. For the order: below the floor,
     `target/`s go, until the floor holds, before a normal removal (an ended attempt's clean worktree), which happens
     either way; a filesystem falling below its floor after that step loses its idle `target/`s before floor eviction
     takes a worktree. The doctor check's floor text and its `disk_floor` warning.
